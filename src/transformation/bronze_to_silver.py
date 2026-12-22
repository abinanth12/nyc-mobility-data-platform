import argparse
import logging
import time
from datetime import UTC, datetime
from uuid import uuid4

from src.transformation.quality_rules import build_quality_query
from src.utils.audit import write_audit_record
from src.utils.duckdb_connection import create_duckdb_connection

logger = logging.getLogger(__name__)

BRONZE_BUCKET = "nyc-mobility-bronze"
SILVER_BUCKET = "nyc-mobility-silver"
QUALITY_RULE_VERSION = 1


def transform_month(year, month):
    partition = f"year={year}/month={month:02d}"

    source_path = (
        f"s3://{BRONZE_BUCKET}/yellow_taxi/"
        f"{partition}/yellow_tripdata_{year}-{month:02d}.parquet"
    )

    silver_path = (
        f"s3://{SILVER_BUCKET}/yellow_taxi/"
        f"{partition}/trips.parquet"
    )

    quarantine_path = (
        f"s3://{SILVER_BUCKET}/quarantine/yellow_taxi/"
        f"{partition}/rejected_trips.parquet"
    )

    start_time = time.perf_counter()

    audit_record = {
        "execution_id": str(uuid4()),
        "pipeline": "bronze_to_silver",
        "source": "yellow_taxi",
        "year": year,
        "month": month,
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "source_path": source_path,
        "silver_path": silver_path,
        "quarantine_path": quarantine_path,
        "quality_rule_version": QUALITY_RULE_VERSION,
        "status": "STARTED",
        "input_records": None,
        "accepted_records": None,
        "rejected_records": None,
        "warning_records": None,
        "clean_records": None,
        "rejection_pct": None,
        "silver_output_records": None,
        "quarantine_output_records": None,
        "input_reconciliation": "NOT_CHECKED",
        "output_reconciliation": "NOT_CHECKED",
        "error": None,
    }

    con = None

    try:
        con = create_duckdb_connection()

        con.execute("SET memory_limit = '2GB'")
        con.execute("SET threads = 2")

        query, parameters = build_quality_query()

        logger.info("Processing partition: %s", partition)

        con.execute(
            f"""
            CREATE TEMP TABLE classified_trips AS
            {query}
            """,
            [source_path, *parameters],
        )

        (
            input_count,
            accepted_count,
            rejected_count,
            warning_count,
        ) = con.execute(
            """
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE NOT is_rejected),
                COUNT(*) FILTER (WHERE is_rejected),
                COUNT(*) FILTER (
                    WHERE quality_status = 'WARNING'
                )
            FROM classified_trips
            """
        ).fetchone()

        audit_record.update(
            {
                "input_records": input_count,
                "accepted_records": accepted_count,
                "rejected_records": rejected_count,
                "warning_records": warning_count,
                "clean_records": accepted_count - warning_count,
                "rejection_pct": (
                    round(
                        rejected_count * 100.0 / input_count,
                        4,
                    )
                    if input_count
                    else 0.0
                ),
            }
        )

        if input_count != accepted_count + rejected_count:
            audit_record["input_reconciliation"] = "FAILED"
            raise RuntimeError("Record reconciliation failed")

        audit_record["input_reconciliation"] = "PASSED"

        logger.info("Input records: %s", f"{input_count:,}")
        logger.info("Accepted records: %s", f"{accepted_count:,}")
        logger.info("Rejected records: %s", f"{rejected_count:,}")
        logger.info("Warning records: %s", f"{warning_count:,}")
        logger.info(
            "Clean records: %s",
            f"{accepted_count - warning_count:,}",
        )

        con.execute(
            f"""
            COPY (
                SELECT
                    VendorID AS vendor_id,
                    tpep_pickup_datetime AS pickup_datetime,
                    tpep_dropoff_datetime AS dropoff_datetime,

                    CAST(tpep_pickup_datetime AS DATE)
                        AS pickup_date,

                    EXTRACT(HOUR FROM tpep_pickup_datetime)
                        AS pickup_hour,

                    passenger_count,
                    trip_distance AS trip_distance_miles,
                    duration_minutes,
                    speed_mph,

                    RatecodeID AS rate_code_id,
                    store_and_fwd_flag,

                    PULocationID AS pickup_location_id,
                    DOLocationID AS dropoff_location_id,

                    payment_type,
                    fare_amount,
                    extra,
                    mta_tax,
                    tip_amount,
                    tolls_amount,
                    improvement_surcharge,
                    total_amount,
                    congestion_surcharge,
                    Airport_fee AS airport_fee,

                    quality_status,
                    has_warning,
                    warning_reasons,

                    CURRENT_TIMESTAMP AS processed_at

                FROM classified_trips
                WHERE NOT is_rejected

            ) TO '{silver_path}'
            (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )
            """
        )

        logger.info("Silver output: %s", silver_path)

        con.execute(
            f"""
            COPY (
                SELECT
                    *,
                    CURRENT_TIMESTAMP AS processed_at
                FROM classified_trips
                WHERE is_rejected

            ) TO '{quarantine_path}'
            (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )
            """
        )

        logger.info("Quarantine output: %s", quarantine_path)

        silver_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [silver_path],
        ).fetchone()[0]

        quarantine_count = con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [quarantine_path],
        ).fetchone()[0]

        audit_record.update(
            {
                "silver_output_records": silver_count,
                "quarantine_output_records": quarantine_count,
            }
        )

        if (
            silver_count != accepted_count
            or quarantine_count != rejected_count
        ):
            audit_record["output_reconciliation"] = "FAILED"
            raise RuntimeError("Output reconciliation failed")

        audit_record["output_reconciliation"] = "PASSED"

        logger.info("Output reconciliation: PASSED")

        audit_record["status"] = "SUCCESS"

    except Exception as error:
        audit_record["status"] = "FAILED"
        audit_record["error"] = str(error)

        logger.exception("Silver transformation failed")
        raise

    finally:
        try:
            if con is not None:
                con.close()

        except Exception as error:
            logger.exception("Failed to close DuckDB connection")

            if audit_record["status"] != "FAILED":
                audit_record["status"] = "FAILED"
                audit_record["error"] = str(error)
                raise

        finally:
            audit_record["duration_seconds"] = round(
                time.perf_counter() - start_time,
                3,
            )

            try:
                audit_path = write_audit_record(
                    "transformation_audit.jsonl",
                    audit_record,
                )

                logger.info("Audit record saved: %s", audit_path)

            except Exception:
                logger.exception("Failed to persist audit record")

                if audit_record["status"] != "FAILED":
                    raise

    logger.info(
        "Transformation completed in %.2f seconds",
        time.perf_counter() - start_time,
    )


def main():
    logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    force=True,
    )

    parser = argparse.ArgumentParser(
        description="Bronze-to-Silver transformation"
    )

    parser.add_argument("--year", type=int, required=True)

    parser.add_argument(
        "--month",
        type=int,
        choices=range(1, 13),
        required=True,
    )

    args = parser.parse_args()

    transform_month(args.year, args.month)


if __name__ == "__main__":
    main()