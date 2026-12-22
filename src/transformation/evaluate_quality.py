
from pathlib import Path

import yaml

from src.utils.duckdb_connection import create_duckdb_connection

ROOT_DIR = Path(__file__).resolve().parents[2]

BRONZE_PATH = (
    "s3://nyc-mobility-bronze/yellow_taxi/**/*.parquet"
)


def load_quality_rules():
    config_path = ROOT_DIR / "configs" / "quality_rules.yaml"

    with config_path.open(encoding="utf-8") as file:
        return yaml.safe_load(file)["yellow_taxi"]


def main():
    rules = load_quality_rules()

    rejection = rules["rejection_thresholds"]
    warning = rules["warning_thresholds"]

    con = create_duckdb_connection()

    try:
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET threads = 2")

        query = """
            WITH trips AS (
                SELECT
                    *,
                    date_diff(
                        'microsecond',
                        tpep_pickup_datetime,
                        tpep_dropoff_datetime
                    ) / 60000000.0 AS duration_minutes
                FROM read_parquet(
                    ?,
                    hive_partitioning = true,
                    union_by_name = true
                )
            ),

            metrics AS (
                SELECT
                    *,
                    CASE
                        WHEN duration_minutes > 0
                        THEN trip_distance * 60.0
                             / duration_minutes
                    END AS speed_mph
                FROM trips
            ),

            quality_flags AS (
                SELECT
                    *,

                    (
                        tpep_pickup_datetime IS NULL
                        OR tpep_dropoff_datetime IS NULL
                        OR duration_minutes <= 0
                        OR duration_minutes > ?
                        OR trip_distance IS NULL
                        OR trip_distance < 0
                        OR trip_distance > ?
                        OR speed_mph > ?
                        OR PULocationID IS NULL
                        OR DOLocationID IS NULL
                        OR EXTRACT(
                            YEAR FROM tpep_pickup_datetime
                        ) != CAST(year AS INTEGER)
                        OR EXTRACT(
                            MONTH FROM tpep_pickup_datetime
                        ) != CAST(month AS INTEGER)
                    ) AS is_rejected,

                    (
                        trip_distance = 0
                        OR fare_amount IS NULL
                        OR total_amount IS NULL
                        OR fare_amount < 0
                        OR total_amount < 0
                        OR fare_amount > ?
                        OR total_amount > ?
                        OR passenger_count IS NULL
                        OR passenger_count <= 0
                        OR passenger_count > ?
                    ) AS has_warning

                FROM metrics
            )

            SELECT
                year,
                month,
                COUNT(*) AS input_records,

                COUNT(*) FILTER (
                    WHERE is_rejected IS TRUE
                ) AS rejected_records,

                COUNT(*) FILTER (
                    WHERE is_rejected IS NOT TRUE
                ) AS accepted_records,

                COUNT(*) FILTER (
                    WHERE is_rejected IS NOT TRUE
                    AND has_warning IS TRUE
                ) AS accepted_with_warnings,

                COUNT(*) FILTER (
                    WHERE is_rejected IS NOT TRUE
                    AND has_warning IS NOT TRUE
                ) AS clean_records,

                ROUND(
                    100.0 * COUNT(*) FILTER (
                        WHERE is_rejected IS TRUE
                    ) / COUNT(*),
                    4
                ) AS rejection_pct

            FROM quality_flags
            GROUP BY year, month
            ORDER BY year, month
        """

        result = con.execute(
            query,
            [
                BRONZE_PATH,
                rejection["max_duration_minutes"],
                rejection["max_distance_miles"],
                rejection["max_speed_mph"],
                warning["max_fare_amount"],
                warning["max_total_amount"],
                warning["max_passenger_count"],
            ],
        ).df()

        print("\nSILVER QUALITY RULE EVALUATION\n")
        print(result.to_string(index=False))

        assert (
            result["input_records"]
            == result["accepted_records"]
            + result["rejected_records"]
        ).all(), "Record reconciliation failed"

        assert (
            result["accepted_records"]
            == result["clean_records"]
            + result["accepted_with_warnings"]
        ).all(), "Accepted record reconciliation failed"

        print("\nRecord reconciliation: PASSED")

    finally:
        con.close()


if __name__ == "__main__":
    main()
