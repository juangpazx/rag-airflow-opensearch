"""Shared helpers: set up OpenSearch, index documents and search them (BM25, vector or hybrid)."""
import os
import time
from pathlib import Path

INDEX = "docs"
# Multilingual sentence-transformers model, run inside OpenSearch by ML Commons. 384 dimensions.
MODEL = "huggingface/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
MODEL_VERSION = "1.0.1"
EMBED_PIPELINE = "embed"
HYBRID_PIPELINE = "hybrid"
HYBRID_WEIGHTS = [0.3, 0.7]  # BM25, vector


def chunk_text(text, size=200, overlap=40):
    """Split text into chunks of `size` words that overlap by `overlap` words."""
    words = text.split()
    if not words:
        return []
    step = size - overlap
    return [" ".join(words[i:i + size]) for i in range(0, max(len(words) - overlap, 1), step)]


def get_client():
    from opensearchpy import OpenSearch

    host = os.getenv("OPENSEARCH_HOST", "localhost")
    return OpenSearch(hosts=[{"host": host, "port": 9200}], timeout=120)


def _req(client, method, url, body=None):
    return client.transport.perform_request(method, url, body=body)


def _wait(check, timeout, what):
    deadline = time.time() + timeout
    while time.time() < deadline:
        result = check()
        if result:
            return result
        time.sleep(5)
    raise TimeoutError(f"Timed out waiting for {what}")


def model_id(client):
    """Id of the registered embedding model, or None."""
    res = _req(client, "POST", "/_plugins/_ml/models/_search", {
        "size": 1,
        "query": {"bool": {
            "must": [{"term": {"name.keyword": MODEL}}],
            "must_not": [{"exists": {"field": "chunk_number"}}],  # skip the model's weight chunks
        }},
    })
    hits = res["hits"]["hits"]
    return hits[0]["_id"] if hits else None


def _register_task_model_id(client, task_id):
    task = _req(client, "GET", f"/_plugins/_ml/tasks/{task_id}")
    if task["state"] == "FAILED":
        raise RuntimeError(f"Model registration failed: {task.get('error')}")
    return task.get("model_id")


def setup(timeout=900):
    """Idempotent: deploy the embedding model, create both pipelines and the index."""
    client = get_client()
    _req(client, "PUT", "/_cluster/settings", {"persistent": {
        "plugins.ml_commons.only_run_on_ml_node": False,  # single-node cluster
        "plugins.ml_commons.native_memory_threshold": 99,
    }})

    mid = model_id(client)
    if not mid:
        task = _req(client, "POST", "/_plugins/_ml/models/_register", {
            "name": MODEL, "version": MODEL_VERSION, "model_format": "TORCH_SCRIPT",
        })
        mid = _wait(lambda: _register_task_model_id(client, task["task_id"]), timeout, "model registration")

    state = lambda: _req(client, "GET", f"/_plugins/_ml/models/{mid}")["model_state"]  # noqa: E731
    if state() in {"REGISTERED", "UNDEPLOYED", "DEPLOY_FAILED", "PARTIALLY_DEPLOYED"}:
        _req(client, "POST", f"/_plugins/_ml/models/{mid}/_deploy")
    _wait(lambda: state() == "DEPLOYED", timeout, "model deployment")

    # Every document indexed gets its embedding computed inside OpenSearch.
    _req(client, "PUT", f"/_ingest/pipeline/{EMBED_PIPELINE}", {"processors": [
        {"text_embedding": {"model_id": mid, "field_map": {"text": "embedding"}}},
    ]})
    # Hybrid search: normalize BM25 and vector scores to 0-1, then combine them with weights.
    _req(client, "PUT", f"/_search/pipeline/{HYBRID_PIPELINE}", {"phase_results_processors": [
        {"normalization-processor": {
            "normalization": {"technique": "min_max"},
            "combination": {"technique": "arithmetic_mean", "parameters": {"weights": HYBRID_WEIGHTS}},
        }},
    ]})
    if not client.indices.exists(index=INDEX):
        client.indices.create(index=INDEX, body={
            "settings": {"index.knn": True, "default_pipeline": EMBED_PIPELINE},
            "mappings": {"properties": {
                "text": {"type": "text"},
                "source": {"type": "keyword"},
                "embedding": {"type": "knn_vector", "dimension": 384, "method": {
                    "name": "hnsw", "engine": "lucene", "space_type": "cosinesimil",
                }},
            }},
        })
    return mid


def index_file(path):
    """Index one file. Chunk ids are stable, so running it twice does not duplicate data."""
    from opensearchpy import helpers

    path = Path(path)
    chunks = chunk_text(path.read_text(encoding="utf-8"))
    actions = [
        {"_index": INDEX, "_id": f"{path.name}-{i}", "_source": {"text": c, "source": path.name}}
        for i, c in enumerate(chunks)
    ]
    helpers.bulk(get_client(), actions, refresh=True)
    return len(actions)


def search(question, k=4, mode="hybrid"):
    """Return the k best chunks. mode: "bm25", "vector" or "hybrid"."""
    client = get_client()
    bm25 = {"match": {"text": question}}
    params = {}
    if mode == "bm25":
        query = bm25
    else:
        vector = {"neural": {"embedding": {"query_text": question, "model_id": model_id(client), "k": k}}}
        if mode == "vector":
            query = vector
        else:
            query = {"hybrid": {"queries": [bm25, vector]}}
            params = {"search_pipeline": HYBRID_PIPELINE}
    res = client.search(index=INDEX, params=params, body={
        "size": k, "query": query, "_source": {"excludes": ["embedding"]},
    })
    return [hit["_source"] for hit in res["hits"]["hits"]]
