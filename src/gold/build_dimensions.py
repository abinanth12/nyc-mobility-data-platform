import logging
import time

from src.utils.duckdb_connection import create_duckdb_connection

logger = logging.getLogger(__name__)

BRONZE_BUCKET = "nyc-mobility-bronze"
SILVER_BUCKET = "nyc-mobility-silver"
GOLD_BUCKET = "nyc-mobility-gold"

ZONE_SOURCE = (
    f"s3://{BRONZE_BUCKET}/taxi_zones/taxi_zone_lookup.csv"
)

SILVER_SOURCE = (
    f"s3://{SILVER_BUCKET}/yellow_taxi/**/*.parquet"
)

DIMENSION_PATH = f"s3://{GOLD_BUCKET}/dimensions"

UNKNOWN_KEY = -1


def validate_dimension(con, table_name, key_column):
    total, unique_keys, missing_keys = con.execute(
        f"""
        SELECT
            COUNT(*),
            COUNT(DISTINCT {key_column}),
            COUNT(*) FILTER (
                WHERE {key_column} IS NULL
            )
        FROM {table_name}
        """
    ).fetchone()

    if total == 0:
        raise RuntimeError(f"{table_name} is empty")

    if missing_keys > 0:
        raise RuntimeError(
            f"{table_name} contains missing keys"
        )

    if total != unique_keys:
        raise RuntimeError(
            f"{table_name} contains duplicate keys"
        )

    logger.info(
        "%s validation PASSED: %s records",
        table_name,
        f"{total:,}",
    )

    return total


def write_dimension(con, table_name, key_column):
    expected_count = validate_dimension(
        con,
        table_name,
        key_column,
    )

    output_path = (
        f"{DIMENSION_PATH}/{table_name}.parquet"
    )

    con.execute(
        f"""
        COPY (
            SELECT *
            FROM {table_name}
            ORDER BY {key_column}
        ) TO '{output_path}'
        (
            FORMAT PARQUET,
            COMPRESSION ZSTD
        )
        """
    )

    actual_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [output_path],
    ).fetchone()[0]

    if actual_count != expected_count:
        raise RuntimeError(
            f"{table_name} output reconciliation failed"
        )

    logger.info(
        "%s output reconciliation: PASSED",
        table_name,
    )

    logger.info("Output: %s", output_path)


def build_dim_location(con):
    logger.info("Building dim_location")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE dim_location AS

        SELECT
            CAST(LocationID AS INTEGER) AS location_id,
            TRIM(Borough) AS borough,
            TRIM(Zone) AS zone_name,
            TRIM(service_zone) AS service_zone

        FROM read_csv_auto(?)
        """,
        [ZONE_SOURCE],
    )

    write_dimension(
        con,
        "dim_location",
        "location_id",
    )


def build_dim_date(con):
    logger.info("Building dim_date")

    start_date, end_date = con.execute(
        """
        SELECT
            MIN(pickup_date),
            MAX(pickup_date)
        FROM read_parquet(?)
        """,
        [SILVER_SOURCE],
    ).fetchone()

    if start_date is None or end_date is None:
        raise RuntimeError(
            "Cannot determine Silver date range"
        )

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE dim_date AS

        WITH calendar AS (
            SELECT
                CAST(date_value AS DATE) AS full_date
            FROM generate_series(
                CAST(? AS DATE),
                CAST(? AS DATE),
                INTERVAL 1 DAY
            ) AS dates(date_value)
        )

        SELECT
            CAST(
                strftime(full_date, '%Y%m%d')
                AS INTEGER
            ) AS date_key,

            full_date,

            CAST(
                EXTRACT(YEAR FROM full_date)
                AS INTEGER
            ) AS year,

            CAST(
                EXTRACT(QUARTER FROM full_date)
                AS INTEGER
            ) AS quarter,

            CAST(
                EXTRACT(MONTH FROM full_date)
                AS INTEGER
            ) AS month,

            strftime(full_date, '%B') AS month_name,

            CAST(
                EXTRACT(DAY FROM full_date)
                AS INTEGER
            ) AS day_of_month,

            CAST(
                EXTRACT(ISODOW FROM full_date)
                AS INTEGER
            ) AS day_of_week,

            strftime(full_date, '%A') AS day_name,

            CAST(
                EXTRACT(WEEK FROM full_date)
                AS INTEGER
            ) AS week_of_year,

            EXTRACT(ISODOW FROM full_date)
                IN (6, 7) AS is_weekend

        FROM calendar
        """,
        [start_date, end_date],
    )

    write_dimension(
        con,
        "dim_date",
        "date_key",
    )


def build_dim_payment(con):
    logger.info("Building dim_payment")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE dim_payment AS

        WITH known_payments AS (
            SELECT *
            FROM (
                VALUES
                    (-1, 'Missing payment type'),
                    (0, 'Flex fare trip'),
                    (1, 'Credit card'),
                    (2, 'Cash'),
                    (3, 'No charge'),
                    (4, 'Dispute'),
                    (5, 'Unknown'),
                    (6, 'Voided trip')
            ) AS payments(
                payment_type,
                payment_description
            )
        ),

        observed_payments AS (
            SELECT DISTINCT
                CAST(
                    COALESCE(payment_type, ?)
                    AS BIGINT
                ) AS payment_type

            FROM read_parquet(?)
        ),

        all_payment_codes AS (
            SELECT payment_type
            FROM known_payments

            UNION

            SELECT payment_type
            FROM observed_payments
        )

        SELECT
            CAST(
                a.payment_type AS BIGINT
            ) AS payment_type,

            COALESCE(
                k.payment_description,
                'Unrecognized payment code '
                    || CAST(a.payment_type AS VARCHAR)
            ) AS payment_description,

            k.payment_type IS NOT NULL
                AND a.payment_type <> -1
                AS is_known_code

        FROM all_payment_codes a

        LEFT JOIN known_payments k
            ON a.payment_type = k.payment_type
        """,
        [UNKNOWN_KEY, SILVER_SOURCE],
    )

    write_dimension(
        con,
        "dim_payment",
        "payment_type",
    )


def build_dim_vendor(con):
    logger.info("Building dim_vendor")

    con.execute(
        """
        CREATE OR REPLACE TEMP TABLE dim_vendor AS

        WITH known_vendors AS (
            SELECT *
            FROM (
                VALUES
                    (-1, 'Missing vendor'),
                    (1, 'Creative Mobile Technologies'),
                    (2, 'Curb Mobility'),
                    (6, 'Myle Technologies'),
                    (7, 'Helix')
            ) AS vendors(
                vendor_id,
                vendor_name
            )
        ),

        observed_vendors AS (
            SELECT DISTINCT
                CAST(
                    COALESCE(vendor_id, ?)
                    AS INTEGER
                ) AS vendor_id

            FROM read_parquet(?)
        ),

        all_vendor_codes AS (
            SELECT vendor_id
            FROM known_vendors

            UNION

            SELECT vendor_id
            FROM observed_vendors
        )

        SELECT
            CAST(
                a.vendor_id AS INTEGER
            ) AS vendor_id,

            COALESCE(
                k.vendor_name,
                'Unrecognized vendor code '
                    || CAST(a.vendor_id AS VARCHAR)
            ) AS vendor_name,

            k.vendor_id IS NOT NULL
                AND a.vendor_id <> -1
                AS is_known_code

        FROM all_vendor_codes a

        LEFT JOIN known_vendors k
            ON a.vendor_id = k.vendor_id
        """,
        [UNKNOWN_KEY, SILVER_SOURCE],
    )

    write_dimension(
        con,
        "dim_vendor",
        "vendor_id",
    )


def build_dimensions():
    start_time = time.perf_counter()

    con = create_duckdb_connection()

    try:
        build_dim_location(con)
        build_dim_date(con)
        build_dim_payment(con)
        build_dim_vendor(con)

        logger.info(
            "All four dimensions built successfully"
        )

        logger.info(
            "Dimension build completed in %.2f seconds",
            time.perf_counter() - start_time,
        )

    except Exception:
        logger.exception("Dimension build failed")
        raise

    finally:
        con.close()


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        force=True,
    )

    build_dimensions()


if __name__ == "__main__":
    main()