import argparse
import logging
import math
import time
from datetime import UTC, datetime
from uuid import uuid4

from src.utils.audit import write_audit_record
from src.utils.duckdb_connection import create_duckdb_connection

logger = logging.getLogger(__name__)

SILVER_BUCKET = "nyc-mobility-silver"
GOLD_BUCKET = "nyc-mobility-gold"

SILVER_PATH = f"s3://{SILVER_BUCKET}/yellow_taxi"
DIMENSION_PATH = f"s3://{GOLD_BUCKET}/dimensions"
FACT_PATH = f"s3://{GOLD_BUCKET}/facts/fact_trips"

UNKNOWN_KEY = -1
FINANCIAL_TOLERANCE = 0.01


def get_metrics(con, table_name):
    return con.execute(
        f"""
        SELECT
            COUNT(*),
            COALESCE(SUM(fare_amount), 0),
            COALESCE(SUM(total_amount), 0),
            COALESCE(SUM(tip_amount), 0)
        FROM {table_name}
        """
    ).fetchone()


def reconcile_metrics(expected, actual):
    if expected[0] != actual[0]:
        raise RuntimeError(
            "Fact record count reconciliation failed"
        )

    metric_names = [
        "fare_amount",
        "total_amount",
        "tip_amount",
    ]

    for name, source, target in zip(
        metric_names,
        expected[1:],
        actual[1:],
    ):
        if not math.isclose(
            source,
            target,
            rel_tol=0.0,
            abs_tol=FINANCIAL_TOLERANCE,
        ):
            raise RuntimeError(
                f"{name} reconciliation failed: "
                f"expected={source}, actual={target}"
            )


def load_dimensions(con):
    dimension_keys = {
        "dim_date": "date_key",
        "dim_location": "location_id",
        "dim_payment": "payment_type",
        "dim_vendor": "vendor_id",
    }

    for table_name, key_column in dimension_keys.items():
        source_path = (
            f"{DIMENSION_PATH}/{table_name}.parquet"
        )

        con.execute(
            f"""
            CREATE OR REPLACE TEMP TABLE
                {table_name} AS
            SELECT *
            FROM read_parquet(?)
            """,
            [source_path],
        )

        total, unique_keys = con.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(DISTINCT {key_column})
            FROM {table_name}
            """
        ).fetchone()

        if total == 0 or total != unique_keys:
            raise RuntimeError(
                f"Invalid dimension: {table_name}"
            )

        logger.info(
            "Loaded %s: %s records",
            table_name,
            f"{total:,}",
        )


def validate_foreign_keys(con):
    result = con.execute(
        """
        SELECT
            COUNT(*) FILTER (
                WHERE dt.date_key IS NULL
            ),
            COUNT(*) FILTER (
                WHERE p.location_id IS NULL
            ),
            COUNT(*) FILTER (
                WHERE d.location_id IS NULL
            ),
            COUNT(*) FILTER (
                WHERE pay.payment_type IS NULL
            ),
            COUNT(*) FILTER (
                WHERE v.vendor_id IS NULL
            )

        FROM fact_trips f

        LEFT JOIN dim_date dt
            ON f.date_key = dt.date_key

        LEFT JOIN dim_location p
            ON f.pickup_location_id = p.location_id

        LEFT JOIN dim_location d
            ON f.dropoff_location_id = d.location_id

        LEFT JOIN dim_payment pay
            ON f.payment_type = pay.payment_type

        LEFT JOIN dim_vendor v
            ON f.vendor_id = v.vendor_id
        """
    ).fetchone()

    violations = dict(
        zip(
            [
                "date_key",
                "pickup_location_id",
                "dropoff_location_id",
                "payment_type",
                "vendor_id",
            ],
            result,
        )
    )

    if any(violations.values()):
        raise RuntimeError(
            f"Foreign key validation failed: {violations}"
        )

    logger.info("Foreign key validation: PASSED")

    return violations


def build_fact_month(year, month):
    partition = f"year={year}/month={month:02d}"

    source_path = (
    f"{SILVER_PATH}/{partition}/trips.parquet"
    )

    output_path = (
        f"{FACT_PATH}/{partition}/trips.parquet"
    )

    start_time = time.perf_counter()

    audit_record = {
        "execution_id": str(uuid4()),
        "pipeline": "build_fact_trips",
        "source": "yellow_taxi",
        "year": year,
        "month": month,
        "timestamp_utc": datetime.now(UTC).isoformat(),
        "source_path": source_path,
        "output_path": output_path,
        "status": "STARTED",
        "input_records": None,
        "output_records": None,
        "total_fare": None,
        "total_amount": None,
        "total_tips": None,
        "foreign_key_violations": None,
        "foreign_key_validation": "NOT_CHECKED",
        "input_reconciliation": "NOT_CHECKED",
        "output_reconciliation": "NOT_CHECKED",
        "error": None,
    }

    con = None

    try:
        con = create_duckdb_connection()

        con.execute("SET memory_limit = '2GB'")
        con.execute("SET threads = 2")

        logger.info(
            "Building fact_trips: %s",
            partition,
        )

        load_dimensions(con)

        con.execute(
            """
            CREATE OR REPLACE TEMP VIEW silver_trips AS
            SELECT *
            FROM read_parquet(
                $source_path,
                hive_partitioning=false
            )
            """.replace(
                "$source_path",
                "'" + source_path.replace("'", "''") + "'",
            )
        )

        source_metrics = get_metrics(
            con,
            "silver_trips",
        )

        audit_record["input_records"] = source_metrics[0]

        logger.info(
            "Silver input records: %s",
            f"{source_metrics[0]:,}",
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE fact_trips AS

            SELECT
                CAST(
                    strftime(pickup_date, '%Y%m%d')
                    AS INTEGER
                ) AS date_key,

                pickup_datetime,
                dropoff_datetime,
                pickup_hour,

                pickup_location_id,
                dropoff_location_id,

                COALESCE(
                    payment_type, ?
                ) AS payment_type,

                COALESCE(
                    vendor_id, ?
                ) AS vendor_id,

                rate_code_id,
                store_and_fwd_flag,

                passenger_count,
                trip_distance_miles,
                duration_minutes,
                speed_mph,

                fare_amount,
                extra,
                mta_tax,
                tip_amount,
                tolls_amount,
                improvement_surcharge,
                total_amount,
                congestion_surcharge,
                airport_fee,

                quality_status,
                has_warning,
                warning_reasons,

                processed_at AS silver_processed_at,

                CURRENT_TIMESTAMP AS gold_processed_at

            FROM silver_trips
            """,
            [UNKNOWN_KEY, UNKNOWN_KEY],
        )

        fact_metrics = get_metrics(
            con,
            "fact_trips",
        )

        audit_record["input_reconciliation"] = "FAILED"

        reconcile_metrics(
            source_metrics,
            fact_metrics,
        )

        audit_record["input_reconciliation"] = "PASSED"

        logger.info(
            "Input reconciliation: PASSED"
        )

        audit_record["foreign_key_validation"] = "FAILED"

        violations = validate_foreign_keys(con)

        audit_record["foreign_key_violations"] = violations
        audit_record["foreign_key_validation"] = "PASSED"

        con.execute(
            f"""
            COPY fact_trips
            TO '{output_path}'
            (
                FORMAT PARQUET,
                COMPRESSION ZSTD
            )
            """
        )

        con.execute(
            """
            CREATE OR REPLACE TEMP TABLE
                persisted_fact_metrics AS

            SELECT
                COUNT(*) AS trip_count,
                COALESCE(SUM(fare_amount), 0) AS fare,
                COALESCE(SUM(total_amount), 0) AS amount,
                COALESCE(SUM(tip_amount), 0) AS tips

            FROM read_parquet(?)
            """,
            [output_path],
        )

        output_metrics = con.execute(
            """
            SELECT *
            FROM persisted_fact_metrics
            """
        ).fetchone()

        audit_record.update(
            {
                "output_records": output_metrics[0],
                "total_fare": round(output_metrics[1], 2),
                "total_amount": round(output_metrics[2], 2),
                "total_tips": round(output_metrics[3], 2),
            }
        )

        audit_record["output_reconciliation"] = "FAILED"

        reconcile_metrics(
            source_metrics,
            output_metrics,
        )

        audit_record["output_reconciliation"] = "PASSED"
        audit_record["status"] = "SUCCESS"

        logger.info("Output reconciliation: PASSED")

        logger.info(
            "Gold output records: %s",
            f"{output_metrics[0]:,}",
        )

        logger.info(
            "Total fare: $%s",
            f"{output_metrics[1]:,.2f}",
        )

        logger.info(
            "Total amount: $%s",
            f"{output_metrics[2]:,.2f}",
        )

        logger.info(
            "Total tips: $%s",
            f"{output_metrics[3]:,.2f}",
        )

        logger.info("Output: %s", output_path)

    except Exception as error:
        audit_record["status"] = "FAILED"
        audit_record["error"] = str(error)

        logger.exception("Fact table build failed")
        raise

    finally:
        try:
            if con is not None:
                con.close()

        except Exception as error:
            logger.exception("Connection cleanup failed")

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
                    "gold_audit.jsonl",
                    audit_record,
                )

                logger.info(
                    "Audit record saved: %s",
                    audit_path,
                )

            except Exception:
                logger.exception(
                    "Failed to persist Gold audit record"
                )

                if audit_record["status"] != "FAILED":
                    raise

    logger.info(
        "Fact build completed in %.2f seconds",
        time.perf_counter() - start_time,
    )


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        force=True,
    )

    parser = argparse.ArgumentParser(
        description="Build Gold trip fact table"
    )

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

    build_fact_month(args.year, args.month)


if __name__ == "__main__":
    main()