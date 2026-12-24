import pytest

from src.utils import storage_config


@pytest.fixture(autouse=True)
def isolate_environment(monkeypatch):
    """Prevent local environment settings from affecting tests."""
    monkeypatch.delenv("MINIO_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("DUCKDB_MEMORY_LIMIT", raising=False)
    monkeypatch.delenv("DUCKDB_THREADS", raising=False)

    monkeypatch.setattr(
        storage_config,
        "load_dotenv",
        lambda *args, **kwargs: None,
    )


# ---------------------------------------------------------
# Storage endpoint resolution
# ---------------------------------------------------------


def test_default_storage_endpoint():
    assert (
        storage_config.resolve_storage_endpoint()
        == "http://127.0.0.1:9000"
    )


@pytest.mark.parametrize(
    "endpoint",
    [
        "http://127.0.0.1:9000",
        "http://localhost:9000",
        "http://minio:9000",
    ],
)
def test_allowed_storage_endpoints(endpoint):
    assert (
        storage_config.resolve_storage_endpoint(endpoint)
        == endpoint
    )


def test_environment_endpoint_override(monkeypatch):
    monkeypatch.setenv(
        "MINIO_ENDPOINT_URL",
        "http://minio:9000",
    )

    assert (
        storage_config.resolve_storage_endpoint()
        == "http://minio:9000"
    )


def test_environment_overrides_configured_endpoint(monkeypatch):
    monkeypatch.setenv(
        "MINIO_ENDPOINT_URL",
        "http://minio:9000",
    )

    assert (
        storage_config.resolve_storage_endpoint(
            "http://localhost:9000"
        )
        == "http://minio:9000"
    )


@pytest.mark.parametrize("endpoint", [None, ""])
def test_empty_configured_endpoint_uses_default(endpoint):
    assert (
        storage_config.resolve_storage_endpoint(endpoint)
        == storage_config.DEFAULT_ENDPOINT
    )


# ---------------------------------------------------------
# Endpoint safety
# ---------------------------------------------------------


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://s3.amazonaws.com",
        "https://s3.us-east-1.amazonaws.com",
        "https://example.com",
        "http://192.168.1.100:9000",
        "http://localhost:9001",
        "https://localhost:9000",
        "http://minio:9001",
        "http://127.0.0.1:9000/",
        "http://localhost:9000.example.com",
        "invalid-endpoint",
    ],
)
def test_reject_unapproved_endpoints(endpoint):
    with pytest.raises(
        ValueError,
        match="Only approved local S3 endpoints",
    ):
        storage_config.resolve_storage_endpoint(endpoint)


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://s3.amazonaws.com",
        "https://example.com",
        "",
    ],
)
def test_reject_invalid_environment_endpoint(
    monkeypatch,
    endpoint,
):
    monkeypatch.setenv("MINIO_ENDPOINT_URL", endpoint)

    with pytest.raises(
        ValueError,
        match="Only approved local S3 endpoints",
    ):
        storage_config.resolve_storage_endpoint(
            "http://127.0.0.1:9000"
        )


# ---------------------------------------------------------
# DuckDB endpoint formatting
# ---------------------------------------------------------


@pytest.mark.parametrize(
    ("endpoint", "expected"),
    [
        ("http://127.0.0.1:9000", "127.0.0.1:9000"),
        ("http://localhost:9000", "localhost:9000"),
        ("http://minio:9000", "minio:9000"),
    ],
)
def test_duckdb_endpoint_format(endpoint, expected):
    assert (
        storage_config.get_duckdb_endpoint(endpoint)
        == expected
    )


def test_default_duckdb_endpoint():
    assert (
        storage_config.get_duckdb_endpoint()
        == "127.0.0.1:9000"
    )


def test_duckdb_endpoint_environment_override(monkeypatch):
    monkeypatch.setenv(
        "MINIO_ENDPOINT_URL",
        "http://minio:9000",
    )

    assert (
        storage_config.get_duckdb_endpoint()
        == "minio:9000"
    )


def test_duckdb_rejects_external_endpoint():
    with pytest.raises(
        ValueError,
        match="Only approved local S3 endpoints",
    ):
        storage_config.get_duckdb_endpoint(
            "https://s3.amazonaws.com"
        )


# ---------------------------------------------------------
# DuckDB memory configuration
# ---------------------------------------------------------


def test_default_duckdb_memory_limit():
    assert storage_config.get_duckdb_memory_limit() == "1GB"


@pytest.mark.parametrize(
    "memory_limit",
    [
        "256MB",
        "512MB",
        "768MB",
        "1GB",
        "2GB",
    ],
)
def test_custom_duckdb_memory_limit(
    monkeypatch,
    memory_limit,
):
    monkeypatch.setenv(
        "DUCKDB_MEMORY_LIMIT",
        memory_limit,
    )

    assert (
        storage_config.get_duckdb_memory_limit()
        == memory_limit
    )


# ---------------------------------------------------------
# DuckDB thread configuration
# ---------------------------------------------------------


def test_default_duckdb_threads():
    assert storage_config.get_duckdb_threads() == 2


@pytest.mark.parametrize("threads", [1, 2, 4, 8])
def test_custom_duckdb_threads(monkeypatch, threads):
    monkeypatch.setenv("DUCKDB_THREADS", str(threads))

    assert storage_config.get_duckdb_threads() == threads


@pytest.mark.parametrize("threads", ["0", "-1", "-8"])
def test_reject_nonpositive_duckdb_threads(
    monkeypatch,
    threads,
):
    monkeypatch.setenv("DUCKDB_THREADS", threads)

    with pytest.raises(
        ValueError,
        match="DuckDB threads must be at least 1",
    ):
        storage_config.get_duckdb_threads()


@pytest.mark.parametrize(
    "threads",
    ["abc", "1.5", "", "None"],
)
def test_reject_noninteger_duckdb_threads(
    monkeypatch,
    threads,
):
    monkeypatch.setenv("DUCKDB_THREADS", threads)

    with pytest.raises(ValueError):
        storage_config.get_duckdb_threads()