import argparse
import hashlib
import json
import logging
import time
from datetime import UTC, datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import requests
import yaml

from src.utils.s3_storage import (
    build_object_key,
    get_s3_client,
    upload_file,
)

ROOT_DIR = Path(__file__).resolve().parents[2]
CONFIG_FILE = ROOT_DIR / "configs" / "sources.yaml"

logger = logging.getLogger(__name__)


def load_config():
    with CONFIG_FILE.open(encoding="utf-8") as file:
        return yaml.safe_load(file)


def setup_logging(log_dir):
    log_dir.mkdir(parents=True, exist_ok=True)

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(
                log_dir / "ingestion.log",
                encoding="utf-8",
            ),
        ],
    )


def calculate_checksum(file_path):
    sha256 = hashlib.sha256()

    with file_path.open("rb") as file:
        for chunk in iter(lambda: file.read(1048576), b""):
            sha256.update(chunk)

    return sha256.hexdigest()


def validate_file(file_path, source_config):
    if source_config["format"] == "parquet":
        parquet_file = pq.ParquetFile(file_path)
        columns = parquet_file.schema_arrow.names
        row_count = parquet_file.metadata.num_rows

    elif source_config["format"] == "csv":
        dataframe = pd.read_csv(file_path)
        columns = dataframe.columns.tolist()
        row_count = len(dataframe)

    else:
        raise ValueError("Unsupported file format")

    missing_columns = set(source_config["required_columns"]) - set(columns)

    if missing_columns:
        raise ValueError(f"Missing required columns: {missing_columns}")

    if row_count == 0:
        raise ValueError("Source file contains no records")

    return row_count


def download_file(url, destination, settings, source_config):
    temp_file = destination.with_suffix(destination.suffix + ".part")

    for attempt in range(1, settings["max_retries"] + 1):
        try:
            logger.info(
                "Downloading %s | Attempt %s",
                url,
                attempt,
            )

            with requests.get(
                url,
                stream=True,
                timeout=settings["timeout_seconds"],
            ) as response:
                response.raise_for_status()

                with temp_file.open("wb") as file:
                    for chunk in response.iter_content(
                        chunk_size=settings["chunk_size_bytes"]
                    ):
                        if chunk:
                            file.write(chunk)

            validate_file(temp_file, source_config)
            temp_file.replace(destination)

            logger.info(
                "Download completed: %s",
                destination.name,
            )
            return

        except (requests.RequestException, OSError, ValueError) as error:
            temp_file.unlink(missing_ok=True)

            logger.warning(
                "Attempt %s failed: %s",
                attempt,
                error,
            )

            if attempt == settings["max_retries"]:
                raise

            delay = settings["retry_delay_seconds"] * 2 ** (attempt - 1)

            time.sleep(delay)


def write_audit_log(log_dir, record):
    log_dir.mkdir(parents=True, exist_ok=True)

    audit_file = log_dir / "ingestion_audit.jsonl"

    with audit_file.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record) + "\n")


def ingest_source(
    source_name,
    source_config,
    config,
    year,
    month,
):
    raw_dir = ROOT_DIR / config["storage"]["raw_directory"]
    log_dir = ROOT_DIR / config["storage"]["log_directory"]

    raw_dir.mkdir(parents=True, exist_ok=True)

    if source_config["frequency"] == "monthly":
        filename = source_config["filename_template"].format(
            year=year,
            month=month,
        )

        url = source_config["base_url"] + filename

    else:
        filename = source_config["filename"]
        url = source_config["url"]

    destination = raw_dir / filename
    start_time = time.perf_counter()

    record = {
        "source": source_name,
        "filename": filename,
        "source_url": url,
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "storage_status": "NOT_STARTED",
    }

    try:
        if destination.exists():
            try:
                validate_file(destination, source_config)

                status = "SKIPPED_EXISTING"

                logger.info(
                    "Valid existing file: %s",
                    filename,
                )

            except (OSError, ValueError):
                logger.warning("Existing file invalid; downloading replacement")

                download_file(
                    url,
                    destination,
                    config["ingestion"],
                    source_config,
                )

                status = "DOWNLOADED"

        else:
            download_file(
                url,
                destination,
                config["ingestion"],
                source_config,
            )

            status = "DOWNLOADED"

        row_count = validate_file(
            destination,
            source_config,
        )

        checksum = calculate_checksum(destination)

        record.update(
            {
                "status": status,
                "row_count": row_count,
                "file_size_bytes": destination.stat().st_size,
                "sha256": checksum,
            }
        )

        logger.info(
            "%s | %s | Rows: %s",
            source_name,
            status,
            f"{row_count:,}",
        )

        s3_config = config["storage"].get("s3", {})

        if s3_config.get("enabled", False):
            bucket = s3_config["bronze_bucket"]

            object_key = build_object_key(
                source_name,
                source_config,
                filename,
                year,
                month,
            )

            record.update(
                {
                    "storage_status": "IN_PROGRESS",
                    "s3_bucket": bucket,
                    "s3_object_key": object_key,
                    "s3_uri": f"s3://{bucket}/{object_key}",
                }
            )

            s3_client = get_s3_client(s3_config)

            storage_status = upload_file(
                s3_client,
                destination,
                bucket,
                object_key,
                checksum,
            )

            record["storage_status"] = storage_status

            logger.info(
                "%s | Bronze storage | %s",
                source_name,
                storage_status,
            )

        else:
            record["storage_status"] = "DISABLED"

    except Exception as error:
        if record["storage_status"] == "IN_PROGRESS":
            record["storage_status"] = "FAILED"

        record.update(
            {
                "status": "FAILED",
                "error": str(error),
            }
        )

        logger.exception(
            "Ingestion failed for %s",
            source_name,
        )

        raise

    finally:
        record["duration_seconds"] = round(
            time.perf_counter() - start_time,
            3,
        )

        write_audit_log(log_dir, record)


def main():
    parser = argparse.ArgumentParser(description="NYC mobility data ingestion pipeline")

    parser.add_argument(
        "--year",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--month",
        type=int,
        choices=range(1, 13),
        required=True,
    )

    args = parser.parse_args()

    config = load_config()

    setup_logging(ROOT_DIR / config["storage"]["log_directory"])

    logger.info(
        "Starting ingestion for %s-%02d",
        args.year,
        args.month,
    )

    for source_name, source_config in config["sources"].items():
        if source_config.get("enabled", True):
            ingest_source(
                source_name,
                source_config,
                config,
                args.year,
                args.month,
            )

    logger.info("Ingestion completed successfully")


if __name__ == "__main__":
    main()
