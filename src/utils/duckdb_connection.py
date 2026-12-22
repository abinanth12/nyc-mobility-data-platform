import os
from pathlib import Path

import duckdb
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]


def create_duckdb_connection():
    load_dotenv(ROOT_DIR / ".env")

    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")

    if not access_key or not secret_key:
        raise ValueError("MinIO credentials are missing")

    con = duckdb.connect(database=":memory:")

    try:
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET threads = 2")

        con.execute("LOAD httpfs")

        con.execute(
            """
            CREATE SECRET minio_secret (
                TYPE S3,
                KEY_ID ?,
                SECRET ?,
                REGION 'us-east-1',
                ENDPOINT '127.0.0.1:9000',
                URL_STYLE 'path',
                USE_SSL false,
                SCOPE (
                        's3://nyc-mobility-bronze/',
                        's3://nyc-mobility-silver/',
                        's3://nyc-mobility-gold/'
                    )
            )
            """,
            [access_key, secret_key],
        )

        return con

    except Exception:
        con.close()
        raise
