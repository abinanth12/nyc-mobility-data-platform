
from src.utils.duckdb_connection import create_duckdb_connection

BRONZE_PATH = (
    "s3://nyc-mobility-bronze/yellow_taxi/**/*.parquet"
)


def main():
    con = create_duckdb_connection()

    try:
        con.execute("SET memory_limit = '1GB'")
        con.execute("SET threads = 2")

        query = """
            WITH trips AS (
                SELECT
                    trip_distance,
                    fare_amount,
                    total_amount,
                    passenger_count,
                    date_diff(
                        'second',
                        tpep_pickup_datetime,
                        tpep_dropoff_datetime
                    ) / 60.0 AS duration_minutes
                FROM read_parquet(?)
            ),

            metrics AS (
                SELECT
                    *,
                    CASE
                        WHEN duration_minutes > 0
                        AND trip_distance >= 0
                        THEN trip_distance * 60.0
                             / duration_minutes
                    END AS speed_mph
                FROM trips
            )

            SELECT
                metric,
                ROUND(MIN(metric_value), 2) AS minimum,
                ROUND(
                    approx_quantile(metric_value, 0.50), 2
                ) AS median,
                ROUND(
                    approx_quantile(metric_value, 0.95), 2
                ) AS p95,
                ROUND(
                    approx_quantile(metric_value, 0.99), 2
                ) AS p99,
                ROUND(MAX(metric_value), 2) AS maximum
            FROM metrics
            UNPIVOT (
                metric_value FOR metric IN (
                    trip_distance,
                    fare_amount,
                    total_amount,
                    passenger_count,
                    duration_minutes,
                    speed_mph
                )
            )
            GROUP BY metric
            ORDER BY metric
        """

        result = con.execute(query, [BRONZE_PATH]).df()

        print("\nBRONZE DISTRIBUTION PROFILE\n")
        print(result.to_string(index=False))

    finally:
        con.close()


if __name__ == "__main__":
    main()
