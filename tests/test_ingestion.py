import hashlib
import json

import pandas as pd
import pytest

from src.ingestion import ingest


@pytest.fixture
def csv_config():
    return {
        "format": "csv",
        "required_columns": ["LocationID", "Borough"],
    }


def test_calculate_checksum(tmp_path):
    file = tmp_path / "sample.txt"
    content = b"NYC mobility data platform"
    file.write_bytes(content)

    expected = hashlib.sha256(content).hexdigest()

    assert ingest.calculate_checksum(file) == expected


def test_valid_csv(tmp_path, csv_config):
    file = tmp_path / "zones.csv"

    pd.DataFrame(
        {
            "LocationID": [1, 2],
            "Borough": ["Manhattan", "Queens"],
        }
    ).to_csv(file, index=False)

    assert ingest.validate_file(file, csv_config) == 2


def test_missing_required_columns(tmp_path, csv_config):
    file = tmp_path / "invalid.csv"

    pd.DataFrame(
        {
            "LocationID": [1, 2],
        }
    ).to_csv(file, index=False)

    with pytest.raises(ValueError, match="Missing required columns"):
        ingest.validate_file(file, csv_config)


def test_empty_csv(tmp_path, csv_config):
    file = tmp_path / "empty.csv"

    file.write_text(
        "LocationID,Borough\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="no records"):
        ingest.validate_file(file, csv_config)


def test_valid_parquet(tmp_path):
    file = tmp_path / "trips.parquet"

    pd.DataFrame(
        {
            "trip_distance": [1.5, 2.7],
            "fare_amount": [10.0, 15.0],
        }
    ).to_parquet(file, index=False)

    config = {
        "format": "parquet",
        "required_columns": [
            "trip_distance",
            "fare_amount",
        ],
    }

    assert ingest.validate_file(file, config) == 2


def test_unsupported_format(tmp_path):
    file = tmp_path / "sample.txt"
    file.write_text("sample", encoding="utf-8")

    config = {
        "format": "txt",
        "required_columns": [],
    }

    with pytest.raises(ValueError, match="Unsupported"):
        ingest.validate_file(file, config)


def test_audit_logging(tmp_path):
    record = {
        "source": "yellow_taxi",
        "status": "DOWNLOADED",
        "row_count": 100,
    }

    ingest.write_audit_log(tmp_path, record)

    audit_file = tmp_path / "ingestion_audit.jsonl"

    assert audit_file.exists()

    saved_record = json.loads(audit_file.read_text(encoding="utf-8"))

    assert saved_record == record


def test_existing_file_is_skipped(tmp_path, monkeypatch):
    monkeypatch.setattr(ingest, "ROOT_DIR", tmp_path)

    raw_dir = tmp_path / "data" / "raw"
    log_dir = tmp_path / "logs"

    raw_dir.mkdir(parents=True)
    log_dir.mkdir()

    file = raw_dir / "zones.csv"

    file.write_text(
        "LocationID,Borough\n1,Queens\n",
        encoding="utf-8",
    )

    def unexpected_download(*args, **kwargs):
        pytest.fail("Existing valid file should not be downloaded")

    monkeypatch.setattr(
        ingest,
        "download_file",
        unexpected_download,
    )

    config = {
        "storage": {
            "raw_directory": "data/raw",
            "log_directory": "logs",
        },
        "ingestion": {},
    }

    source_config = {
        "frequency": "reference",
        "filename": "zones.csv",
        "url": "https://example.com/zones.csv",
        "format": "csv",
        "required_columns": ["LocationID", "Borough"],
    }

    ingest.ingest_source(
        "taxi_zones",
        source_config,
        config,
        2024,
        1,
    )

    record = json.loads((log_dir / "ingestion_audit.jsonl").read_text(encoding="utf-8"))

    assert record["status"] == "SKIPPED_EXISTING"
    assert record["row_count"] == 1
