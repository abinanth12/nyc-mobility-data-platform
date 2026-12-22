import duckdb
import pytest

from src.gold import build_fact_trips as facts


@pytest.fixture
def con():
    connection = duckdb.connect(":memory:")

    yield connection

    connection.close()


def write_parquet(con, query, path):
    path.parent.mkdir(parents=True, exist_ok=True)

    con.execute(
        f"""
        COPY ({query})
        TO '{path.as_posix()}'
        (FORMAT PARQUET)
        """
    )


@pytest.fixture
def fact_environment(con, tmp_path, monkeypatch):
    silver_path = tmp_path / "silver"
    dimension_path = tmp_path / "dimensions"
    fact_path = tmp_path / "facts"

    audit_records = []

    monkeypatch.setattr(
        facts, "SILVER_PATH", silver_path.as_posix()
    )

    monkeypatch.setattr(
        facts, "DIMENSION_PATH", dimension_path.as_posix()
    )

    monkeypatch.setattr(
        facts, "FACT_PATH", fact_path.as_posix()
    )

    monkeypatch.setattr(
        facts,
        "create_duckdb_connection",
        lambda: duckdb.connect(":memory:"),
    )

    def capture_audit(filename, record):
        audit_records.append(record.copy())
        return tmp_path / filename

    monkeypatch.setattr(
        facts, "write_audit_record", capture_audit
    )

    dimension_queries = {
        "dim_date": """
            SELECT *
            FROM (VALUES
                (20240115),
                (20240116),
                (20240215)
            ) AS t(date_key)
        """,
        "dim_location": """
            SELECT *
            FROM (VALUES (1), (2), (3))
            AS t(location_id)
        """,
        "dim_payment": """
            SELECT *
            FROM (VALUES (-1), (1), (2))
            AS t(payment_type)
        """,
        "dim_vendor": """
            SELECT *
            FROM (VALUES (-1), (1), (2))
            AS t(vendor_id)
        """,
    }

    for name, query in dimension_queries.items():
        write_parquet(
            con,
            query,
            dimension_path / f"{name}.parquet",
        )

    con.execute(
        """
        CREATE TABLE sample_trips AS

        SELECT
            CAST(trip_date AS DATE) AS pickup_date,
            CAST(trip_date AS TIMESTAMP)
                + INTERVAL 10 HOUR AS pickup_datetime,
            CAST(trip_date AS TIMESTAMP)
                + INTERVAL 10 HOUR
                + INTERVAL 15 MINUTE AS dropoff_datetime,

            10 AS pickup_hour,
            1 AS pickup_location_id,
            2 AS dropoff_location_id,

            CAST(payment AS BIGINT) AS payment_type,
            CAST(vendor AS INTEGER) AS vendor_id,

            1 AS rate_code_id,
            'N' AS store_and_fwd_flag,
            2 AS passenger_count,
            5.0::DOUBLE AS trip_distance_miles,
            15.0::DOUBLE AS duration_minutes,
            20.0::DOUBLE AS speed_mph,

            fare::DOUBLE AS fare_amount,
            0.0::DOUBLE AS extra,
            0.5::DOUBLE AS mta_tax,
            tip::DOUBLE AS tip_amount,
            0.0::DOUBLE AS tolls_amount,
            1.0::DOUBLE AS improvement_surcharge,
            amount::DOUBLE AS total_amount,
            2.5::DOUBLE AS congestion_surcharge,
            0.0::DOUBLE AS airport_fee,

            CASE
                WHEN warning THEN 'WARNING'
                ELSE 'CLEAN'
            END AS quality_status,

            warning AS has_warning,

            CASE
                WHEN warning THEN ['missing_payment']
                ELSE []::VARCHAR[]
            END AS warning_reasons,

            TIMESTAMPTZ '2024-03-01 00:00:00+00'
                AS processed_at

        FROM (
            VALUES
                ('2024-01-15', 1, 1, 20, 4, 28, false),
                ('2024-01-16', NULL, NULL, 30, 0, 34, true),
                ('2024-02-15', 2, 2, 40, 0, 44, false)
        ) AS t(
            trip_date,
            payment,
            vendor,
            fare,
            tip,
            amount,
            warning
        )
        """
    )

    for month in (1, 2):
        partition = f"year=2024/month={month:02d}"

        write_parquet(
            con,
            f"""
            SELECT *
            FROM sample_trips
            WHERE EXTRACT(MONTH FROM pickup_date) = {month}
            """,
            silver_path / partition / "trips.parquet",
        )

        (fact_path / partition).mkdir(
            parents=True,
            exist_ok=True,
        )

    return {
        "silver_path": silver_path,
        "dimension_path": dimension_path,
        "fact_path": fact_path,
        "audit_records": audit_records,
    }


def get_fact_path(environment, month):
    return (
        environment["fact_path"]
        / "year=2024"
        / f"month={month:02d}"
        / "trips.parquet"
    )


def test_reconcile_metrics_success():
    facts.reconcile_metrics(
        (2, 50.0, 62.0, 4.0),
        (2, 50.0, 62.0, 4.0),
    )


def test_reconcile_metrics_within_tolerance():
    facts.reconcile_metrics(
        (2, 50.0, 62.0, 4.0),
        (2, 50.005, 62.005, 4.005),
    )


def test_record_count_reconciliation_failure():
    with pytest.raises(
        RuntimeError,
        match="record count reconciliation failed",
    ):
        facts.reconcile_metrics(
            (2, 50.0, 62.0, 4.0),
            (3, 50.0, 62.0, 4.0),
        )


@pytest.mark.parametrize(
    "actual, metric",
    [
        ((2, 51.0, 62.0, 4.0), "fare_amount"),
        ((2, 50.0, 63.0, 4.0), "total_amount"),
        ((2, 50.0, 62.0, 5.0), "tip_amount"),
    ],
)
def test_financial_reconciliation_failure(actual, metric):
    with pytest.raises(
        RuntimeError,
        match=f"{metric} reconciliation failed",
    ):
        facts.reconcile_metrics(
            (2, 50.0, 62.0, 4.0),
            actual,
        )


def test_fact_parquet_output(fact_environment):
    facts.build_fact_month(2024, 1)

    assert get_fact_path(fact_environment, 1).exists()


@pytest.mark.parametrize(
    "month, expected_count",
    [(1, 2), (2, 1)],
)
def test_fact_record_count(
    con, fact_environment, month, expected_count
):
    facts.build_fact_month(2024, month)

    result = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [get_fact_path(fact_environment, month).as_posix()],
    ).fetchone()[0]

    assert result == expected_count


def test_fact_financial_totals(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT
            SUM(fare_amount),
            SUM(total_amount),
            SUM(tip_amount)
        FROM read_parquet(?)
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == pytest.approx((50.0, 62.0, 4.0))


def test_fact_date_keys(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT date_key
        FROM read_parquet(?)
        ORDER BY date_key
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchall()

    assert result == [(20240115,), (20240116,)]


def test_missing_payment_and_vendor(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT payment_type, vendor_id
        FROM read_parquet(?)
        WHERE date_key = 20240116
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == (-1, -1)


def test_known_payment_and_vendor(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT payment_type, vendor_id
        FROM read_parquet(?)
        WHERE date_key = 20240115
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == (1, 1)


def test_trip_measure_preservation(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT
            passenger_count,
            trip_distance_miles,
            duration_minutes,
            speed_mph,
            pickup_location_id,
            dropoff_location_id
        FROM read_parquet(?)
        WHERE date_key = 20240115
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == (2, 5.0, 15.0, 20.0, 1, 2)


def test_quality_flag_preservation(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT
            quality_status,
            has_warning,
            warning_reasons
        FROM read_parquet(?)
        WHERE date_key = 20240116
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == (
        "WARNING",
        True,
        ["missing_payment"],
    )


def test_processing_timestamps(con, fact_environment):
    facts.build_fact_month(2024, 1)

    result = con.execute(
        """
        SELECT
            COUNT(*) FILTER (
                WHERE silver_processed_at IS NULL
            ),
            COUNT(*) FILTER (
                WHERE gold_processed_at IS NULL
            )
        FROM read_parquet(?)
        """,
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()

    assert result == (0, 0)


def test_successful_fact_audit(fact_environment):
    facts.build_fact_month(2024, 1)

    records = fact_environment["audit_records"]

    assert len(records) == 1

    record = records[0]

    assert record["status"] == "SUCCESS"
    assert record["pipeline"] == "build_fact_trips"
    assert record["year"] == 2024
    assert record["month"] == 1
    assert record["input_records"] == 2
    assert record["output_records"] == 2
    assert record["total_fare"] == 50.0
    assert record["total_amount"] == 62.0
    assert record["total_tips"] == 4.0
    assert record["input_reconciliation"] == "PASSED"
    assert record["output_reconciliation"] == "PASSED"
    assert record["foreign_key_validation"] == "PASSED"
    assert record["error"] is None
    assert record["duration_seconds"] >= 0


def test_foreign_key_validation_success(fact_environment):
    facts.build_fact_month(2024, 1)

    record = fact_environment["audit_records"][0]

    assert record["foreign_key_violations"] == {
        "date_key": 0,
        "pickup_location_id": 0,
        "dropoff_location_id": 0,
        "payment_type": 0,
        "vendor_id": 0,
    }


def test_foreign_key_validation_failure(
    con, fact_environment
):
    write_parquet(
        con,
        "SELECT 99 AS location_id",
        fact_environment["dimension_path"]
        / "dim_location.parquet",
    )

    with pytest.raises(
        RuntimeError,
        match="Foreign key validation failed",
    ):
        facts.build_fact_month(2024, 1)

    record = fact_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["foreign_key_validation"] == "FAILED"
    assert record["error"]
    assert not get_fact_path(fact_environment, 1).exists()


@pytest.mark.parametrize(
    "query",
    [
        "SELECT 1 AS location_id WHERE false",
        "SELECT * FROM (VALUES (1), (1)) AS t(location_id)",
        "SELECT NULL::INTEGER AS location_id",
    ],
)
def test_invalid_dimension(con, fact_environment, query):
    write_parquet(
        con,
        query,
        fact_environment["dimension_path"]
        / "dim_location.parquet",
    )

    with pytest.raises(
        RuntimeError,
        match="Invalid dimension: dim_location",
    ):
        facts.build_fact_month(2024, 1)

    record = fact_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["error"]


def test_missing_silver_source(fact_environment):
    with pytest.raises(duckdb.IOException):
        facts.build_fact_month(2024, 3)

    record = fact_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["error"]
    assert not get_fact_path(fact_environment, 3).exists()


def test_fact_reprocessing(con, fact_environment):
    facts.build_fact_month(2024, 1)

    output_path = get_fact_path(
        fact_environment, 1
    ).as_posix()

    query = """
        SELECT * EXCLUDE (gold_processed_at)
        FROM read_parquet(?)
        ORDER BY date_key
    """

    first_result = con.execute(
        query, [output_path]
    ).fetchall()

    facts.build_fact_month(2024, 1)

    second_result = con.execute(
        query, [output_path]
    ).fetchall()

    assert first_result == second_result
    assert len(second_result) == 2

    records = fact_environment["audit_records"]

    assert len(records) == 2

    assert (
        records[0]["execution_id"]
        != records[1]["execution_id"]
    )


def test_partition_isolation(con, fact_environment):
    facts.build_fact_month(2024, 1)
    facts.build_fact_month(2024, 2)

    february_path = get_fact_path(fact_environment, 2)

    before = february_path.read_bytes()

    facts.build_fact_month(2024, 1)

    after = february_path.read_bytes()

    assert before == after

    january_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [get_fact_path(fact_environment, 1).as_posix()],
    ).fetchone()[0]

    february_count = con.execute(
        "SELECT COUNT(*) FROM read_parquet(?)",
        [february_path.as_posix()],
    ).fetchone()[0]

    assert january_count == 2
    assert february_count == 1