import os
from pathlib import Path

from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]

DEFAULT_ENDPOINT = "http://127.0.0.1:9000"
DEFAULT_REGION = "us-east-1"

ALLOWED_ENDPOINTS = frozenset(
    {
        "http://127.0.0.1:9000",
        "http://localhost:9000",
        "http://minio:9000",
    }
)


def resolve_storage_endpoint(configured_endpoint=None):
    """Resolve and validate a local S3-compatible endpoint."""
    load_dotenv(ROOT_DIR / ".env")

    endpoint = os.getenv(
        "MINIO_ENDPOINT_URL",
        configured_endpoint or DEFAULT_ENDPOINT,
    )

    if endpoint not in ALLOWED_ENDPOINTS:
        raise ValueError(
            f"Only approved local S3 endpoints are allowed: {endpoint}"
        )

    return endpoint


def get_duckdb_endpoint(configured_endpoint=None):
    """Return the endpoint format required by DuckDB."""
    endpoint = resolve_storage_endpoint(configured_endpoint)

    return endpoint.removeprefix("http://")


def get_duckdb_memory_limit():
    """Return the configured DuckDB memory limit."""
    load_dotenv(ROOT_DIR / ".env")

    return os.getenv("DUCKDB_MEMORY_LIMIT", "1GB")


def get_duckdb_threads():
    """Return the configured DuckDB thread count."""
    load_dotenv(ROOT_DIR / ".env")

    threads = int(os.getenv("DUCKDB_THREADS", "2"))

    if threads < 1:
        raise ValueError("DuckDB threads must be at least 1")

    return threads