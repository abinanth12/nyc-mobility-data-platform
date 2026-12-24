import logging
import os
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv

from src.utils.storage_config import (
    DEFAULT_REGION,
    resolve_storage_endpoint,
)

ROOT_DIR = Path(__file__).resolve().parents[2]

load_dotenv(ROOT_DIR / ".env")

logger = logging.getLogger(__name__)

BUCKETS = (
    "nyc-mobility-bronze",
    "nyc-mobility-silver",
    "nyc-mobility-gold",
)


def get_s3_client():
    """Create an S3 client connected to local MinIO."""
    return boto3.client(
        "s3",
        endpoint_url=resolve_storage_endpoint(),
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name=DEFAULT_REGION,
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
        ),
    )


def initialize_buckets():
    """Create required buckets if they do not already exist."""
    s3 = get_s3_client()

    try:
        existing_buckets = {
            bucket["Name"]
            for bucket in s3.list_buckets()["Buckets"]
        }

        for bucket_name in BUCKETS:
            if bucket_name in existing_buckets:
                logger.info(
                    "Bucket already exists: %s",
                    bucket_name,
                )
                continue

            s3.create_bucket(Bucket=bucket_name)
            logger.info("Created bucket: %s", bucket_name)

        logger.info(
            "Storage initialization completed successfully"
        )

    finally:
        s3.close()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
    )

    initialize_buckets()


if __name__ == "__main__":
    main()