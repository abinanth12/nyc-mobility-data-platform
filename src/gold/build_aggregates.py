
import argparse
import logging
import math
import time
import uuid
from datetime import UTC, datetime

from src.utils.audit import write_audit_record
from src.utils.duckdb_connection import create_duckdb_connection

logger = logging.getLogger(__name__)

GOLD_BUCKET = "nyc-mobility-gold"

FACT_PATH = f"s3://{GOLD_BUCKET}/facts/fact_trips"
AGGREGATE_PATH = f"s3://{GOLD_BUCKET}/aggregates"

AGGREGATE_MODELS = {
    "agg_daily_kpis": (
        "date_key",
    ),
    "agg_hourly_demand": (
        "date_key",
        "pickup_hour",
    ),
    "agg_zone_performance": (
        "date_key",
        "pickup_location_id",
    ),
    "agg_route_performance": (
        "date_key",
        "pickup_location_id",
        "dropoff_location_id",
    ),
    "agg_payment_analysis": (
        "date_key",
        "payment_type",
    ),
}

METRIC_COLUMNS = {
    "fare": "fare_amount",
    "amount": "total_amount",
    "tips": "tip_amount",
    "distance_miles": "trip_distance_miles",
    "duration_minutes": "duration_minutes",
    "speed_mph": "speed_mph",
}


def validate_partition(year, month):
    if not 1900 <= year <= 9999:
        raise ValueError("Invalid year")

    if not 1 <= month <= 12:
        raise ValueError("Month must be between 1 and 12")


def get_source_path(year, month):
    return (
        f"{FACT_PATH}/year={year}/"
        f"month={month:02d}/trips.parquet"
    )


def get_output_path(model_name, year, month):
    return (
        f"{AGGREGATE_PATH}/{model_name}/"
        f"year={year}/month={month:02d}/"
        "data.parquet"
    )


def load_fact_partition(con, year, month):
    source_path = get_source_path(year, month)

    con.execute(
        """
        CREATE OR REPLACE TEMP VIEW source_facts AS
        SELECT
            date_key,
            pickup_hour,
            pickup_location_id,
            dropoff_location_id,
            payment_type,
            fare_amount,
            total_amount,
            tip_amount,
            trip_distance_miles,
            duration_minutes,
            speed_mph,
            has_warning
        FROM read_parquet(
            $source_path,
            hive_partitioning=false
        )
        """.replace(
            "$source_path",
            "'" + source_path.replace("'", "''") + "'",
        )
    )

    total, invalid_dates = con.execute(
        """
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE date_key IS NULL
                   OR date_key // 100 <> ?
            )
        FROM source_facts
        """,
        [year * 100 + month],
    ).fetchone()

    if total == 0:
        raise RuntimeError("Fact partition is empty")

    if invalid_dates:
        raise RuntimeError(
            "Fact partition contains invalid date keys"
        )

    logger.info(
        "Loaded fact partition: %s trips",
        f"{total:,}",
    )

    return total


def get_reconciliation_columns():
    columns = [
        "trip_count",
        "warning_trip_count",
    ]

    for metric in METRIC_COLUMNS:
        columns.extend(
            [
                f"total_{metric}",
                f"{metric}_count",
            ]
        )

    return columns


def get_source_metrics(con):
    expressions = [
        "COUNT(*)",
        "COUNT(*) FILTER (WHERE has_warning)",
    ]

    for column in METRIC_COLUMNS.values():
        expressions.extend(
            [
                f"SUM({column})",
                f"COUNT({column})",
            ]
        )

    result = con.execute(
        f"""
        SELECT {", ".join(expressions)}
        FROM source_facts
        """
    ).fetchone()

    return dict(
        zip(
            get_reconciliation_columns(),
            result,
            strict=True,
        )
    )


def create_aggregate(con, model_name):
    keys = AGGREGATE_MODELS[model_name]
    grouping = ", ".join(keys)

    expressions = [
        "COUNT(*) AS trip_count",
        """
        COUNT(*) FILTER (
            WHERE has_warning
        ) AS warning_trip_count
        """,
        """
        100.0 * COUNT(*) FILTER (
            WHERE has_warning
        ) / COUNT(*) AS warning_rate_pct
        """,
    ]

    for metric, column in METRIC_COLUMNS.items():
        average_name = (
            "avg_trip_amount"
            if metric == "amount"
            else f"avg_{metric}"
        )

        expressions.extend(
            [
                f"SUM({column}) AS total_{metric}",
                f"COUNT({column}) AS {metric}_count",
                f"AVG({column}) AS {average_name}",
            ]
        )

    con.execute(
        f"""
        CREATE OR REPLACE TEMP TABLE {model_name} AS

        SELECT
            {grouping},
            {", ".join(expressions)}

        FROM source_facts

        GROUP BY {grouping}
        """
    )


def validate_grain(con, relation, model_name):
    keys = AGGREGATE_MODELS[model_name]
    grouping = ", ".join(keys)

    null_condition = " OR ".join(
        f"{key} IS NULL" for key in keys
    )

    total, missing_keys = con.execute(
        f"""
        SELECT
            COUNT(*),
            COUNT(*) FILTER (
                WHERE {null_condition}
            )
        FROM {relation}
        """
    ).fetchone()

    if total == 0:
        raise RuntimeError(
            f"{model_name} is empty"
        )

    if missing_keys:
        raise RuntimeError(
            f"{model_name} contains missing grain keys"
        )

    duplicate_groups = con.execute(
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT {grouping}
            FROM {relation}
            GROUP BY {grouping}
            HAVING COUNT(*) > 1
        )
        """
    ).fetchone()[0]

    if duplicate_groups:
        raise RuntimeError(
            f"{model_name} contains duplicate grain keys"
        )

    expected_groups = con.execute(
        f"""
        SELECT COUNT(*)
        FROM (
            SELECT {grouping}
            FROM source_facts
            GROUP BY {grouping}
        )
        """
    ).fetchone()[0]

    if total != expected_groups:
        raise RuntimeError(
            f"{model_name} group count mismatch: "
            f"expected {expected_groups}, got {total}"
        )

    return total


def metrics_match(expected, actual, metric):
    if expected is None or actual is None:
        return expected is None and actual is None

    if metric.endswith("_count"):
        return expected == actual

    return math.isclose(
        expected,
        actual,
        rel_tol=0,
        abs_tol=0.01,
    )


def reconcile_aggregate(
    con,
    relation,
    source_metrics,
    model_name,
):
    columns = get_reconciliation_columns()

    expressions = ", ".join(
        f"SUM({column})"
        for column in columns
    )

    result = con.execute(
        f"""
        SELECT {expressions}
        FROM {relation}
        """
    ).fetchone()

    actual_metrics = dict(
        zip(columns, result, strict=True)
    )

    for metric, expected in source_metrics.items():
        actual = actual_metrics[metric]

        if not metrics_match(
            expected,
            actual,
            metric,
        ):
            raise RuntimeError(
                f"{model_name} reconciliation failed "
                f"for {metric}: "
                f"expected {expected}, got {actual}"
            )

    logger.info(
        "%s reconciliation: PASSED",
        model_name,
    )


def write_aggregate(
    con,
    model_name,
    year,
    month,
    source_metrics,
):
    expected_rows = validate_grain(
        con,
        model_name,
        model_name,
    )

    reconcile_aggregate(
        con,
        model_name,
        source_metrics,
        model_name,
    )

    output_path = get_output_path(
        model_name,
        year,
        month,
    )

    grouping = ", ".join(
        AGGREGATE_MODELS[model_name]
    )

    con.execute(
        f"""
        COPY (
            SELECT *
            FROM {model_name}
            ORDER BY {grouping}
        ) TO '{output_path}'
        (
            FORMAT PARQUET,
            COMPRESSION ZSTD
        )
        """
    )

    output_relation = (
        f"read_parquet('{output_path}', "
        "hive_partitioning=false)"
    )

    actual_rows = validate_grain(
        con,
        output_relation,
        model_name,
    )

    if actual_rows != expected_rows:
        raise RuntimeError(
            f"{model_name} output count mismatch"
        )

    reconcile_aggregate(
        con,
        output_relation,
        source_metrics,
        model_name,
    )

    logger.info(
        "%s output: %s records",
        model_name,
        f"{actual_rows:,}",
    )

    logger.info(
        "Output: %s",
        output_path,
    )

    return {
        "model_name": model_name,
        "output_path": output_path,
        "output_records": actual_rows,
        "reconciled_trips": source_metrics["trip_count"],
        "grain_validation": "PASSED",
        "reconciliation": "PASSED",
    }


def build_aggregate_month(year, month):
    validate_partition(year, month)

    start_time = time.perf_counter()

    audit_record = {
        "execution_id": str(uuid.uuid4()),
        "pipeline": "gold_aggregates",
        "source": "yellow_taxi",
        "year": year,
        "month": month,
        "timestamp": datetime.now(
            UTC
        ).isoformat(),
        "source_path": get_source_path(year, month),
        "status": "STARTED",
        "input_records": 0,
        "models": [],
        "error": None,
    }

    con = None

    try:
        logger.info(
            "Building aggregates: year=%s/month=%02d",
            year,
            month,
        )

        con = create_duckdb_connection()

        audit_record["input_records"] = (
            load_fact_partition(
                con,
                year,
                month,
            )
        )

        source_metrics = get_source_metrics(con)

        audit_record["source_metrics"] = (
            source_metrics
        )

        for model_name in AGGREGATE_MODELS:
            logger.info(
                "Building %s",
                model_name,
            )

            create_aggregate(
                con,
                model_name,
            )

            result = write_aggregate(
                con,
                model_name,
                year,
                month,
                source_metrics,
            )

            audit_record["models"].append(result)

            con.execute(
                f"DROP TABLE {model_name}"
            )

        audit_record["status"] = "SUCCESS"

        logger.info(
            "All five aggregate models built successfully"
        )

    except Exception as error:
        audit_record["status"] = "FAILED"
        audit_record["error"] = str(error)

        logger.exception(
            "Aggregate build failed"
        )

        raise

    finally:
        audit_record["duration_seconds"] = round(
            time.perf_counter() - start_time,
            2,
        )

        try:
            write_audit_record(
                "gold_audit.jsonl",
                audit_record,
            )

        except Exception:
            logger.exception(
                "Failed to persist aggregate audit record"
            )

            if audit_record["status"] == "SUCCESS":
                raise

        finally:
            if con is not None:
                con.close()

        logger.info(
            "Aggregate build finished in %.2f seconds",
            audit_record["duration_seconds"],
        )

    return audit_record


def main():
    logging.basicConfig(
        level=logging.INFO,
        format=(
            "%(asctime)s | %(levelname)s | %(message)s"
        ),
        force=True,
    )

    parser = argparse.ArgumentParser(
        description="Build Gold analytical aggregates"
    )

    parser.add_argument(
        "--year",
        type=int,
        required=True,
    )

    parser.add_argument(
        "--month",
        type=int,
        required=True,
    )

    args = parser.parse_args()

    build_aggregate_month(
        args.year,
        args.month,
    )


if __name__ == "__main__":
    main()
