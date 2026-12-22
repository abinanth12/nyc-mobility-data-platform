
import duckdb
import pytest

from src.gold import build_aggregates as aggregates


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
def aggregate_environment(con, tmp_path, monkeypatch):
    fact_path = tmp_path / "facts"
    aggregate_path = tmp_path / "aggregates"

    audit_records = []

    monkeypatch.setattr(
        aggregates, "FACT_PATH", fact_path.as_posix()
    )

    monkeypatch.setattr(
        aggregates,
        "AGGREGATE_PATH",
        aggregate_path.as_posix(),
    )

    monkeypatch.setattr(
        aggregates,
        "create_duckdb_connection",
        lambda: duckdb.connect(":memory:"),
    )

    def capture_audit(filename, record):
        audit_records.append(record.copy())
        return tmp_path / filename

    monkeypatch.setattr(
        aggregates,
        "write_audit_record",
        capture_audit,
    )

    con.execute(
        """
        CREATE TABLE sample_facts AS

        SELECT
            date_key::INTEGER AS date_key,
            pickup_hour::BIGINT AS pickup_hour,
            pickup_location_id::INTEGER
                AS pickup_location_id,
            dropoff_location_id::INTEGER
                AS dropoff_location_id,
            payment_type::BIGINT AS payment_type,
            fare_amount::DOUBLE AS fare_amount,
            total_amount::DOUBLE AS total_amount,
            tip_amount::DOUBLE AS tip_amount,
            trip_distance_miles::DOUBLE
                AS trip_distance_miles,
            duration_minutes::DOUBLE
                AS duration_minutes,
            speed_mph::DOUBLE AS speed_mph,
            has_warning::BOOLEAN AS has_warning

        FROM (
            VALUES
                (
                    20240115, 10, 1, 2, 1,
                    20, 28, 4, 5, 15, 20, false
                ),
                (
                    20240115, 10, 1, 2, 1,
                    30, 40, 6, 10, 30, 20, true
                ),
                (
                    20240115, 11, 1, 3, 2,
                    10, 14, 0, 2, 10, 12, false
                ),
                (
                    20240116, 10, 2, 3, 2,
                    40, 44, 0, 8, 20, 24, false
                ),
                (
                    20240116, 12, 2, 1, -1,
                    NULL, NULL, NULL,
                    NULL, NULL, NULL, true
                ),
                (
                    20240215, 10, 1, 2, 1,
                    50, 64, 10, 10, 25, 24, false
                ),
                (
                    20240215, 11, 2, 3, 2,
                    20, 24, 0, 4, 15, 16, false
                )
        ) AS t(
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
        )
        """
    )

    for month in (1, 2):
        partition = f"year=2024/month={month:02d}"

        write_parquet(
            con,
            f"""
            SELECT *
            FROM sample_facts
            WHERE date_key // 100 = {202400 + month}
            """,
            fact_path / partition / "trips.parquet",
        )

        for model in aggregates.AGGREGATE_MODELS:
            (
                aggregate_path / model / partition
            ).mkdir(
                parents=True,
                exist_ok=True,
            )

    return {
        "fact_path": fact_path,
        "aggregate_path": aggregate_path,
        "audit_records": audit_records,
    }


def get_output_path(environment, model, month):
    return (
        environment["aggregate_path"]
        / model
        / "year=2024"
        / f"month={month:02d}"
        / "data.parquet"
    )


@pytest.fixture
def loaded_facts(con, aggregate_environment):
    aggregates.load_fact_partition(con, 2024, 1)

    return con


@pytest.mark.parametrize(
    "year, month",
    [(1900, 1), (2024, 2), (9999, 12)],
)
def test_valid_partition(year, month):
    aggregates.validate_partition(year, month)


@pytest.mark.parametrize("year", [1899, 10000])
def test_invalid_year(year):
    with pytest.raises(ValueError, match="Invalid year"):
        aggregates.validate_partition(year, 1)


@pytest.mark.parametrize("month", [0, 13])
def test_invalid_month(month):
    with pytest.raises(
        ValueError,
        match="Month must be between 1 and 12",
    ):
        aggregates.validate_partition(2024, month)


def test_source_path():
    assert aggregates.get_source_path(2024, 1) == (
        "s3://nyc-mobility-gold/facts/fact_trips/"
        "year=2024/month=01/trips.parquet"
    )


def test_output_path():
    assert aggregates.get_output_path(
        "agg_daily_kpis", 2024, 2
    ) == (
        "s3://nyc-mobility-gold/aggregates/"
        "agg_daily_kpis/year=2024/month=02/data.parquet"
    )


def test_load_fact_partition(con, aggregate_environment):
    assert aggregates.load_fact_partition(
        con, 2024, 1
    ) == 5


def test_source_metrics(loaded_facts):
    metrics = aggregates.get_source_metrics(loaded_facts)

    assert metrics["trip_count"] == 5
    assert metrics["warning_trip_count"] == 2

    assert metrics["total_fare"] == 100.0
    assert metrics["fare_count"] == 4

    assert metrics["total_amount"] == 126.0
    assert metrics["amount_count"] == 4

    assert metrics["total_tips"] == 10.0
    assert metrics["tips_count"] == 4

    assert metrics["total_distance_miles"] == 25.0
    assert metrics["distance_miles_count"] == 4

    assert metrics["total_duration_minutes"] == 75.0
    assert metrics["duration_minutes_count"] == 4

    assert metrics["total_speed_mph"] == 76.0
    assert metrics["speed_mph_count"] == 4


@pytest.mark.parametrize(
    "model, expected_count",
    [
        ("agg_daily_kpis", 2),
        ("agg_hourly_demand", 4),
        ("agg_zone_performance", 2),
        ("agg_route_performance", 4),
        ("agg_payment_analysis", 4),
    ],
)
def test_aggregate_grain(
    loaded_facts, model, expected_count
):
    aggregates.create_aggregate(loaded_facts, model)

    assert aggregates.validate_grain(
        loaded_facts, model, model
    ) == expected_count


def test_daily_kpi_metrics(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_daily_kpis"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            warning_trip_count,
            warning_rate_pct,
            total_fare,
            avg_fare,
            total_amount,
            avg_trip_amount,
            total_tips,
            avg_tips,
            avg_distance_miles,
            avg_duration_minutes,
            avg_speed_mph
        FROM agg_daily_kpis
        WHERE date_key = 20240115
        """
    ).fetchone()

    assert result == pytest.approx(
        (
            3,
            1,
            100 / 3,
            60,
            20,
            82,
            82 / 3,
            10,
            10 / 3,
            17 / 3,
            55 / 3,
            52 / 3,
        )
    )


def test_null_metric_handling(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_daily_kpis"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            warning_trip_count,
            warning_rate_pct,
            total_fare,
            fare_count,
            avg_fare,
            amount_count,
            avg_trip_amount,
            tips_count,
            avg_tips
        FROM agg_daily_kpis
        WHERE date_key = 20240116
        """
    ).fetchone()

    assert result == pytest.approx(
        (2, 1, 50, 40, 1, 40, 1, 44, 1, 0)
    )


def test_all_null_metric_group(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_hourly_demand"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            total_fare,
            fare_count,
            avg_fare
        FROM agg_hourly_demand
        WHERE date_key = 20240116
          AND pickup_hour = 12
        """
    ).fetchone()

    assert result == (1, None, 0, None)


def test_hourly_demand(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_hourly_demand"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            total_fare,
            warning_trip_count
        FROM agg_hourly_demand
        WHERE date_key = 20240115
          AND pickup_hour = 10
        """
    ).fetchone()

    assert result == (2, 50.0, 1)


def test_zone_performance(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_zone_performance"
    )

    result = loaded_facts.execute(
        """
        SELECT trip_count, total_fare
        FROM agg_zone_performance
        WHERE date_key = 20240115
          AND pickup_location_id = 1
        """
    ).fetchone()

    assert result == (3, 60.0)


def test_route_performance(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_route_performance"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            total_fare,
            avg_duration_minutes
        FROM agg_route_performance
        WHERE date_key = 20240115
          AND pickup_location_id = 1
          AND dropoff_location_id = 2
        """
    ).fetchone()

    assert result == (2, 50.0, 22.5)


def test_payment_analysis(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_payment_analysis"
    )

    result = loaded_facts.execute(
        """
        SELECT
            trip_count,
            total_tips,
            avg_tips
        FROM agg_payment_analysis
        WHERE date_key = 20240115
          AND payment_type = 1
        """
    ).fetchone()

    assert result == (2, 10.0, 5.0)


def test_unknown_payment_type(loaded_facts):
    aggregates.create_aggregate(
        loaded_facts, "agg_payment_analysis"
    )

    result = loaded_facts.execute(
        """
        SELECT trip_count, warning_trip_count
        FROM agg_payment_analysis
        WHERE payment_type = -1
        """
    ).fetchone()

    assert result == (1, 1)


@pytest.mark.parametrize(
    "expected, actual, metric, result",
    [
        (5, 5, "trip_count", True),
        (5, 6, "trip_count", False),
        (5, 5.005, "trip_count", False),
        (100.0, 100.005, "total_fare", True),
        (100.0, 100.02, "total_fare", False),
        (None, None, "total_fare", True),
        (None, 0.0, "total_fare", False),
        (0.0, None, "total_fare", False),
    ],
)
def test_metrics_match(
    expected, actual, metric, result
):
    assert aggregates.metrics_match(
        expected, actual, metric
    ) is result


@pytest.mark.parametrize(
    "model",
    list(aggregates.AGGREGATE_MODELS),
)
def test_aggregate_reconciliation(loaded_facts, model):
    source_metrics = aggregates.get_source_metrics(
        loaded_facts
    )

    aggregates.create_aggregate(loaded_facts, model)

    aggregates.reconcile_aggregate(
        loaded_facts,
        model,
        source_metrics,
        model,
    )


@pytest.mark.parametrize(
    "metric",
    [
        "trip_count",
        "warning_trip_count",
        "total_fare",
        "total_amount",
        "total_tips",
        "fare_count",
        "total_distance_miles",
        "total_duration_minutes",
        "total_speed_mph",
    ],
)
def test_reconciliation_failure(loaded_facts, metric):
    model = "agg_daily_kpis"

    source_metrics = aggregates.get_source_metrics(
        loaded_facts
    )

    aggregates.create_aggregate(loaded_facts, model)

    loaded_facts.execute(
        f"""
        UPDATE {model}
        SET {metric} = {metric} + 1
        WHERE date_key = 20240115
        """
    )

    with pytest.raises(
        RuntimeError,
        match=f"reconciliation failed for {metric}",
    ):
        aggregates.reconcile_aggregate(
            loaded_facts,
            model,
            source_metrics,
            model,
        )


def test_duplicate_grain_failure(loaded_facts):
    model = "agg_daily_kpis"

    aggregates.create_aggregate(loaded_facts, model)

    loaded_facts.execute(
        f"""
        INSERT INTO {model}
        SELECT *
        FROM {model}
        LIMIT 1
        """
    )

    with pytest.raises(
        RuntimeError,
        match="duplicate grain keys",
    ):
        aggregates.validate_grain(
            loaded_facts, model, model
        )


def test_missing_grain_failure(loaded_facts):
    model = "agg_daily_kpis"

    aggregates.create_aggregate(loaded_facts, model)

    loaded_facts.execute(
        f"UPDATE {model} SET date_key = NULL"
    )

    with pytest.raises(
        RuntimeError,
        match="missing grain keys",
    ):
        aggregates.validate_grain(
            loaded_facts, model, model
        )


def test_empty_aggregate_failure(loaded_facts):
    model = "agg_daily_kpis"

    aggregates.create_aggregate(loaded_facts, model)

    loaded_facts.execute(f"DELETE FROM {model}")

    with pytest.raises(
        RuntimeError,
        match="is empty",
    ):
        aggregates.validate_grain(
            loaded_facts, model, model
        )


def test_group_count_mismatch(loaded_facts):
    model = "agg_daily_kpis"

    aggregates.create_aggregate(loaded_facts, model)

    loaded_facts.execute(
        f"""
        DELETE FROM {model}
        WHERE date_key = 20240115
        """
    )

    with pytest.raises(
        RuntimeError,
        match="group count mismatch",
    ):
        aggregates.validate_grain(
            loaded_facts, model, model
        )


def test_all_aggregate_outputs(
    con, aggregate_environment
):
    aggregates.build_aggregate_month(2024, 1)

    expected_counts = {
        "agg_daily_kpis": 2,
        "agg_hourly_demand": 4,
        "agg_zone_performance": 2,
        "agg_route_performance": 4,
        "agg_payment_analysis": 4,
    }

    for model, expected in expected_counts.items():
        path = get_output_path(
            aggregate_environment, model, 1
        )

        assert path.exists()

        result = con.execute(
            """
            SELECT COUNT(*), SUM(trip_count)
            FROM read_parquet(?)
            """,
            [path.as_posix()],
        ).fetchone()

        assert result == (expected, 5)


def test_successful_aggregate_audit(
    aggregate_environment,
):
    result = aggregates.build_aggregate_month(2024, 1)

    records = aggregate_environment["audit_records"]

    assert len(records) == 1

    record = records[0]

    assert record == result
    assert record["status"] == "SUCCESS"
    assert record["pipeline"] == "gold_aggregates"
    assert record["source"] == "yellow_taxi"
    assert record["year"] == 2024
    assert record["month"] == 1
    assert record["input_records"] == 5
    assert record["error"] is None
    assert record["duration_seconds"] >= 0
    assert record["execution_id"]
    assert record["timestamp"]

    assert record["source_metrics"]["trip_count"] == 5
    assert len(record["models"]) == 5

    for model in record["models"]:
        assert model["grain_validation"] == "PASSED"
        assert model["reconciliation"] == "PASSED"
        assert model["reconciled_trips"] == 5
        assert model["output_records"] > 0


def test_missing_fact_partition(aggregate_environment):
    with pytest.raises(duckdb.IOException):
        aggregates.build_aggregate_month(2024, 3)

    record = aggregate_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["error"]
    assert record["models"] == []


def test_empty_fact_partition(
    con, aggregate_environment
):
    path = (
        aggregate_environment["fact_path"]
        / "year=2024"
        / "month=01"
        / "trips.parquet"
    )

    write_parquet(
        con,
        "SELECT * FROM sample_facts WHERE false",
        path,
    )

    with pytest.raises(
        RuntimeError,
        match="Fact partition is empty",
    ):
        aggregates.build_aggregate_month(2024, 1)

    record = aggregate_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["models"] == []


@pytest.mark.parametrize(
    "date_expression",
    ["20240215", "NULL::INTEGER"],
)
def test_invalid_fact_date_keys(
    con, aggregate_environment, date_expression
):
    path = (
        aggregate_environment["fact_path"]
        / "year=2024"
        / "month=01"
        / "trips.parquet"
    )

    write_parquet(
        con,
        f"""
        SELECT * REPLACE (
            {date_expression} AS date_key
        )
        FROM sample_facts
        LIMIT 1
        """,
        path,
    )

    with pytest.raises(
        RuntimeError,
        match="Fact partition contains invalid date keys",
    ):
        aggregates.build_aggregate_month(2024, 1)

    record = aggregate_environment["audit_records"][0]

    assert record["status"] == "FAILED"
    assert record["error"]


def test_aggregate_reprocessing(
    con, aggregate_environment
):
    aggregates.build_aggregate_month(2024, 1)

    baseline = {}

    for model, keys in aggregates.AGGREGATE_MODELS.items():
        path = get_output_path(
            aggregate_environment, model, 1
        )

        ordering = ", ".join(keys)

        baseline[model] = con.execute(
            f"""
            SELECT *
            FROM read_parquet(?)
            ORDER BY {ordering}
            """,
            [path.as_posix()],
        ).fetchall()

    aggregates.build_aggregate_month(2024, 1)

    for model, keys in aggregates.AGGREGATE_MODELS.items():
        path = get_output_path(
            aggregate_environment, model, 1
        )

        ordering = ", ".join(keys)

        result = con.execute(
            f"""
            SELECT *
            FROM read_parquet(?)
            ORDER BY {ordering}
            """,
            [path.as_posix()],
        ).fetchall()

        assert result == baseline[model]

    records = aggregate_environment["audit_records"]

    assert len(records) == 2

    assert (
        records[0]["execution_id"]
        != records[1]["execution_id"]
    )


def test_aggregate_partition_isolation(
    con, aggregate_environment
):
    aggregates.build_aggregate_month(2024, 1)
    aggregates.build_aggregate_month(2024, 2)

    baseline = {}

    for model in aggregates.AGGREGATE_MODELS:
        path = get_output_path(
            aggregate_environment, model, 2
        )

        baseline[model] = (
            path.read_bytes(),
            path.stat().st_mtime_ns,
        )

    aggregates.build_aggregate_month(2024, 1)

    for model in aggregates.AGGREGATE_MODELS:
        february_path = get_output_path(
            aggregate_environment, model, 2
        )

        assert february_path.read_bytes() == baseline[model][0]

        assert (
            february_path.stat().st_mtime_ns
            == baseline[model][1]
        )

        january_path = get_output_path(
            aggregate_environment, model, 1
        )

        january_trips = con.execute(
            "SELECT SUM(trip_count) FROM read_parquet(?)",
            [january_path.as_posix()],
        ).fetchone()[0]

        february_trips = con.execute(
            "SELECT SUM(trip_count) FROM read_parquet(?)",
            [february_path.as_posix()],
        ).fetchone()[0]

        assert january_trips == 5
        assert february_trips == 2
