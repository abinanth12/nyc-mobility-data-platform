
from pathlib import Path

import yaml

ROOT_DIR = Path(__file__).resolve().parents[2]


def load_quality_rules():
    config_path = ROOT_DIR / "configs" / "quality_rules.yaml"

    with config_path.open(encoding="utf-8") as file:
        return yaml.safe_load(file)["yellow_taxi"]


def build_quality_query():
    rules = load_quality_rules()

    rejection = rules["rejection_thresholds"]
    warning = rules["warning_thresholds"]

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
                    THEN trip_distance * 60.0 / duration_minutes
                END AS speed_mph

            FROM trips
        ),

        flagged AS (
            SELECT
                *,

                list_filter(
                    [
                        CASE WHEN tpep_pickup_datetime IS NULL
                            OR tpep_dropoff_datetime IS NULL
                            THEN 'MISSING_TIMESTAMP' END,

                        CASE WHEN duration_minutes <= 0
                            THEN 'INVALID_DURATION' END,

                        CASE WHEN duration_minutes > ?
                            THEN 'EXCESSIVE_DURATION' END,

                        CASE WHEN trip_distance IS NULL
                            THEN 'MISSING_DISTANCE' END,

                        CASE WHEN trip_distance < 0
                            THEN 'NEGATIVE_DISTANCE' END,

                        CASE WHEN trip_distance > ?
                            THEN 'EXCESSIVE_DISTANCE' END,

                        CASE WHEN speed_mph > ?
                            THEN 'EXCESSIVE_SPEED' END,

                        CASE WHEN PULocationID IS NULL
                            OR DOLocationID IS NULL
                            THEN 'MISSING_LOCATION' END,

                        CASE WHEN
                            EXTRACT(YEAR FROM tpep_pickup_datetime)
                                != CAST(year AS INTEGER)
                            OR
                            EXTRACT(MONTH FROM tpep_pickup_datetime)
                                != CAST(month AS INTEGER)
                            THEN 'OUTSIDE_SOURCE_MONTH' END
                    ],
                    lambda x: x IS NOT NULL
                ) AS rejection_reasons,

                list_filter(
                    [
                        CASE WHEN trip_distance = 0
                            THEN 'ZERO_DISTANCE' END,

                        CASE WHEN fare_amount IS NULL
                            THEN 'MISSING_FARE' END,

                        CASE WHEN total_amount IS NULL
                            THEN 'MISSING_TOTAL' END,

                        CASE WHEN fare_amount < 0
                            THEN 'NEGATIVE_FARE' END,

                        CASE WHEN total_amount < 0
                            THEN 'NEGATIVE_TOTAL' END,

                        CASE WHEN fare_amount > ?
                            THEN 'HIGH_FARE' END,

                        CASE WHEN total_amount > ?
                            THEN 'HIGH_TOTAL' END,

                        CASE WHEN passenger_count IS NULL
                            THEN 'MISSING_PASSENGER_COUNT' END,

                        CASE WHEN passenger_count <= 0
                            THEN 'INVALID_PASSENGER_COUNT' END,

                        CASE WHEN passenger_count > ?
                            THEN 'HIGH_PASSENGER_COUNT' END
                    ],
                    lambda x: x IS NOT NULL
                ) AS warning_reasons

            FROM metrics
        )

        SELECT
            *,
            length(rejection_reasons) > 0 AS is_rejected,
            length(warning_reasons) > 0 AS has_warning,

            CASE
                WHEN length(rejection_reasons) > 0
                    THEN 'REJECTED'
                WHEN length(warning_reasons) > 0
                    THEN 'WARNING'
                ELSE 'CLEAN'
            END AS quality_status

        FROM flagged
    """

    parameters = [
        rejection["max_duration_minutes"],
        rejection["max_distance_miles"],
        rejection["max_speed_mph"],
        warning["max_fare_amount"],
        warning["max_total_amount"],
        warning["max_passenger_count"],
    ]

    return query, parameters

