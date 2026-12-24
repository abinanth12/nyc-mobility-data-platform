import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

from src.utils.storage_config import (
    get_duckdb_endpoint,
    get_duckdb_memory_limit,
    get_duckdb_threads,
)

ROOT_DIR = Path(__file__).resolve().parents[2]


def create_duckdb_connection():
    load_dotenv(ROOT_DIR / ".env")

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")

    if not access_key or not secret_key:
        raise ValueError("MinIO credentials are missing")

    endpoint = get_duckdb_endpoint()
    memory_limit = get_duckdb_memory_limit()
    threads = get_duckdb_threads()

    con = duckdb.connect(database=":memory:")

    try:
        con.execute("SET memory_limit = ?", [memory_limit])
        con.execute("SET threads = ?", [threads])

        con.execute("LOAD httpfs")

        con.execute(
            """
            CREATE SECRET minio_secret (
                TYPE S3,
                KEY_ID ?,
                SECRET ?,
                REGION 'us-east-1',
                ENDPOINT ?,
                URL_STYLE 'path',
                USE_SSL false,
                SCOPE (
                    's3://nyc-mobility-bronze/',
                    's3://nyc-mobility-silver/',
                    's3://nyc-mobility-gold/'
                )
            )
            """,
            [access_key, secret_key, endpoint],
        )

        return con

    except Exception:
        con.close()
        raise