"""Airflow DAG: every day, index every document in /opt/airflow/docs into OpenSearch."""
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, task

import rag_lib

DOCS_DIR = Path("/opt/airflow/docs")


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1)},
    tags=["rag"],
)
def ingest_docs():
    @task
    def list_files():
        return [str(p) for p in sorted(DOCS_DIR.glob("*")) if p.suffix in {".txt", ".md"}]

    @task
    def index_file(path):
        return rag_lib.index_file(path)

    @task
    def report(counts):
        print(f"Indexed {sum(counts)} chunks from {len(counts)} files")

    # Dynamic task mapping: one parallel task per file.
    report(index_file.expand(path=list_files()))


ingest_docs()
