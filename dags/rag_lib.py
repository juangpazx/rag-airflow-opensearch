"""Shared helpers: split documents, index them in OpenSearch and search them."""
import os
from pathlib import Path

INDEX = "docs"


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
    return OpenSearch(hosts=[{"host": host, "port": 9200}])


def index_file(path):
    """Index one file. Chunk ids are stable, so running it twice does not duplicate data."""
    from opensearchpy import helpers

    path = Path(path)
    client = get_client()
    if not client.indices.exists(index=INDEX):
        client.indices.create(index=INDEX, body={"mappings": {"properties": {
            "text": {"type": "text"},
            "source": {"type": "keyword"},
        }}})
    chunks = chunk_text(path.read_text(encoding="utf-8"))
    actions = [
        {"_index": INDEX, "_id": f"{path.name}-{i}", "_source": {"text": c, "source": path.name}}
        for i, c in enumerate(chunks)
    ]
    helpers.bulk(client, actions, refresh=True)
    return len(actions)


def search(question, k=4):
    """BM25 full-text search. Returns the k best chunks."""
    res = get_client().search(index=INDEX, body={"size": k, "query": {"match": {"text": question}}})
    return [hit["_source"] for hit in res["hits"]["hits"]]
