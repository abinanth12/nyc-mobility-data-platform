import logging
import os
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

ROOT_DIR = Path(__file__).resolve().parents[2]

logger = logging.getLogger(__name__)


def get_s3_client(storage_config):
    """Create a client connected to local S3-compatible storage."""
    load_dotenv(ROOT_DIR / ".env")

    endpoint = storage_config["endpoint_url"]

    if endpoint not in (
        "http://127.0.0.1:9000",
        "http://localhost:9000",
    ):
        raise ValueError("Only local S3 endpoints are allowed")

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name=storage_config["region_name"],
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={
                "max_attempts": 3,
                "mode": "standard",
            },
        ),
    )


def build_object_key(
    source_name,
    source_config,
    filename,
    year,
    month,
):
    """Build a partitioned object key for the Bronze layer."""
    if source_config["frequency"] == "monthly":
        return f"{source_name}/year={year}/month={month:02d}/{filename}"

    return f"{source_name}/{filename}"


def object_matches(s3_client, bucket, object_key, checksum, size):
    """Check whether an identical object already exists."""
    try:
        response = s3_client.head_object(
            Bucket=bucket,
            Key=object_key,
        )

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code in ("404", "NoSuchKey", "NotFound"):
            return False

        raise

    return (
        response.get("Metadata", {}).get("sha256") == checksum
        and response["ContentLength"] == size
    )


def upload_file(
    s3_client,
    file_path,
    bucket,
    object_key,
    checksum,
):
    """Upload a file unless identical content already exists."""
    file_path = Path(file_path)
    size = file_path.stat().st_size

    if object_matches(
        s3_client,
        bucket,
        object_key,
        checksum,
        size,
    ):
        logger.info(
            "S3 object already exists: s3://%s/%s",
            bucket,
            object_key,
        )

        return "SKIPPED_EXISTING"

    content_type = {
        ".parquet": "application/vnd.apache.parquet",
        ".csv": "text/csv",
    }.get(file_path.suffix.lower(), "application/octet-stream")

    s3_client.upload_file(
        Filename=str(file_path),
        Bucket=bucket,
        Key=object_key,
        ExtraArgs={
            "Metadata": {"sha256": checksum},
            "ContentType": content_type,
        },
    )

    if not object_matches(
        s3_client,
        bucket,
        object_key,
        checksum,
        size,
    ):
        raise OSError("Uploaded object metadata verification failed")

    logger.info(
        "Uploaded successfully: s3://%s/%s",
        bucket,
        object_key,
    )

    return "UPLOADED"
