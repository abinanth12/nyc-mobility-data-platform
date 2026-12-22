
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
            SELECT
                year,
                month,
                COUNT(*) AS total_records,

                COUNT(*) FILTER (
                    WHERE tpep_pickup_datetime IS NULL
                    OR tpep_dropoff_datetime IS NULL
                ) AS missing_timestamps,

                COUNT(*) FILTER (
                    WHERE tpep_dropoff_datetime
                    <= tpep_pickup_datetime
                ) AS invalid_duration,

                COUNT(*) FILTER (
                    WHERE EXTRACT(YEAR FROM tpep_pickup_datetime) != year
                    OR EXTRACT(MONTH FROM tpep_pickup_datetime)
                        != CAST(month AS INTEGER)
                ) AS outside_source_month,

                COUNT(*) FILTER (
                    WHERE trip_distance IS NULL
                ) AS missing_distance,

                COUNT(*) FILTER (
                    WHERE trip_distance < 0
                ) AS negative_distance,

                COUNT(*) FILTER (
                    WHERE trip_distance = 0
                ) AS zero_distance,

                COUNT(*) FILTER (
                    WHERE fare_amount < 0
                ) AS negative_fare,

                COUNT(*) FILTER (
                    WHERE total_amount < 0
                ) AS negative_total,

                COUNT(*) FILTER (
                    WHERE passenger_count IS NULL
                ) AS missing_passenger_count,

                COUNT(*) FILTER (
                    WHERE passenger_count = 0
                ) AS zero_passengers,

                COUNT(*) FILTER (
                    WHERE PULocationID IS NULL
                    OR DOLocationID IS NULL
                ) AS missing_location

            FROM read_parquet(
                ?,
                hive_partitioning = true
            )
            GROUP BY year, month
            ORDER BY year, month
        """

        result = con.execute(query, [BRONZE_PATH]).df()

        print("\nBRONZE DATA QUALITY PROFILE\n")
        print(result.to_string(index=False))

    finally:
        con.close()


if __name__ == "__main__":
    main()
