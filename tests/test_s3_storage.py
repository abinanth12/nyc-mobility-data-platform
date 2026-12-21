import hashlib

import boto3
import pytest
from moto import mock_aws

from src.utils.s3_storage import (
    build_object_key,
    object_matches,
    upload_file,
)

BUCKET = "nyc-mobility-bronze"


@pytest.fixture
def s3_client():
    with mock_aws():
        client = boto3.client(
            "s3",
            region_name="us-east-1",
        )

        client.create_bucket(Bucket=BUCKET)

        yield client


def test_monthly_object_key():
    key = build_object_key(
        "yellow_taxi",
        {"frequency": "monthly"},
        "yellow_tripdata_2024-01.parquet",
        2024,
        1,
    )

    assert key == ("yellow_taxi/year=2024/month=01/yellow_tripdata_2024-01.parquet")


def test_reference_object_key():
    key = build_object_key(
        "taxi_zones",
        {"frequency": "reference"},
        "taxi_zone_lookup.csv",
        2024,
        1,
    )

    assert key == "taxi_zones/taxi_zone_lookup.csv"


def test_missing_object(s3_client):
    assert not object_matches(
        s3_client,
        BUCKET,
        "missing.csv",
        "test-checksum",
        10,
    )


def test_upload_file(s3_client, tmp_path):
    file_path = tmp_path / "sample.csv"
    file_path.write_text("id,value\n1,100\n", encoding="utf-8")

    checksum = hashlib.sha256(file_path.read_bytes()).hexdigest()

    status = upload_file(
        s3_client,
        file_path,
        BUCKET,
        "sample.csv",
        checksum,
    )

    assert status == "UPLOADED"

    response = s3_client.get_object(
        Bucket=BUCKET,
        Key="sample.csv",
    )

    assert response["Metadata"]["sha256"] == checksum
    assert response["Body"].read() == file_path.read_bytes()


def test_duplicate_upload_is_skipped(s3_client, tmp_path):
    file_path = tmp_path / "sample.csv"
    file_path.write_text("id,value\n1,100\n", encoding="utf-8")

    checksum = hashlib.sha256(file_path.read_bytes()).hexdigest()

    first_status = upload_file(
        s3_client,
        file_path,
        BUCKET,
        "sample.csv",
        checksum,
    )

    second_status = upload_file(
        s3_client,
        file_path,
        BUCKET,
        "sample.csv",
        checksum,
    )

    assert first_status == "UPLOADED"
    assert second_status == "SKIPPED_EXISTING"

    response = s3_client.list_objects_v2(Bucket=BUCKET)

    assert response["KeyCount"] == 1


def test_modified_file_is_uploaded(s3_client, tmp_path):
    file_path = tmp_path / "sample.csv"
    file_path.write_text("id,value\n1,100\n", encoding="utf-8")

    first_checksum = hashlib.sha256(file_path.read_bytes()).hexdigest()

    upload_file(
        s3_client,
        file_path,
        BUCKET,
        "sample.csv",
        first_checksum,
    )

    file_path.write_text("id,value\n1,200\n", encoding="utf-8")

    second_checksum = hashlib.sha256(file_path.read_bytes()).hexdigest()

    status = upload_file(
        s3_client,
        file_path,
        BUCKET,
        "sample.csv",
        second_checksum,
    )

    assert status == "UPLOADED"

    response = s3_client.get_object(
        Bucket=BUCKET,
        Key="sample.csv",
    )

    assert response["Metadata"]["sha256"] == second_checksum
    assert response["Body"].read() == file_path.read_bytes()
