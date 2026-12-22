from datetime import datetime

import duckdb
import pytest

from src.transformation.quality_rules import build_quality_query


@pytest.fixture
def classify_trip(tmp_path):
    con = duckdb.connect()

    def classify(**overrides):
        trip = {
            "tpep_pickup_datetime": datetime(2024, 1, 15, 10, 0),
            "tpep_dropoff_datetime": datetime(2024, 1, 15, 10, 20),
            "trip_distance": 5.0,
            "PULocationID": 100,
            "DOLocationID": 200,
            "fare_amount": 20.0,
            "total_amount": 25.0,
            "passenger_count": 2,
            "year": 2024,
            "month": 1,
        }

        trip.update(overrides)

        con.execute("DROP TABLE IF EXISTS test_trips")

        con.execute("""
            CREATE TABLE test_trips (
                tpep_pickup_datetime TIMESTAMP,
                tpep_dropoff_datetime TIMESTAMP,
                trip_distance DOUBLE,
                PULocationID INTEGER,
                DOLocationID INTEGER,
                fare_amount DOUBLE,
                total_amount DOUBLE,
                passenger_count INTEGER,
                year INTEGER,
                month INTEGER
            )
        """)

        con.execute(
            "INSERT INTO test_trips VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            list(trip.values()),
        )

        parquet_path = (tmp_path / "trips.parquet").as_posix()

        con.execute(
            "COPY test_trips TO ? (FORMAT PARQUET)",
            [parquet_path],
        )

        query, parameters = build_quality_query()

        return con.execute(
            f"""
            SELECT
                quality_status,
                rejection_reasons,
                warning_reasons
            FROM ({query})
            """,
            [parquet_path, *parameters],
        ).fetchone()

    yield classify

    con.close()


def test_clean_trip(classify_trip):
    status, rejections, warnings = classify_trip()

    assert status == "CLEAN"
    assert rejections == []
    assert warnings == []


def test_missing_timestamp(classify_trip):
    status, rejections, _ = classify_trip(
        tpep_pickup_datetime=None
    )

    assert status == "REJECTED"
    assert "MISSING_TIMESTAMP" in rejections


def test_invalid_duration(classify_trip):
    status, rejections, _ = classify_trip(
        tpep_dropoff_datetime=datetime(2024, 1, 15, 9, 50)
    )

    assert status == "REJECTED"
    assert "INVALID_DURATION" in rejections


def test_excessive_duration(classify_trip):
    status, rejections, _ = classify_trip(
        tpep_dropoff_datetime=datetime(2024, 1, 15, 14, 0)
    )

    assert status == "REJECTED"
    assert "EXCESSIVE_DURATION" in rejections


def test_missing_distance(classify_trip):
    status, rejections, _ = classify_trip(
        trip_distance=None
    )

    assert status == "REJECTED"
    assert "MISSING_DISTANCE" in rejections


def test_negative_distance(classify_trip):
    status, rejections, _ = classify_trip(
        trip_distance=-5.0
    )

    assert status == "REJECTED"
    assert "NEGATIVE_DISTANCE" in rejections


def test_excessive_distance(classify_trip):
    status, rejections, _ = classify_trip(
        trip_distance=150.0
    )

    assert status == "REJECTED"
    assert "EXCESSIVE_DISTANCE" in rejections


def test_excessive_speed(classify_trip):
    status, rejections, _ = classify_trip(
        trip_distance=50.0
    )

    assert status == "REJECTED"
    assert "EXCESSIVE_SPEED" in rejections


def test_missing_location(classify_trip):
    status, rejections, _ = classify_trip(
        PULocationID=None
    )

    assert status == "REJECTED"
    assert "MISSING_LOCATION" in rejections


def test_outside_source_month(classify_trip):
    status, rejections, _ = classify_trip(month=2)

    assert status == "REJECTED"
    assert "OUTSIDE_SOURCE_MONTH" in rejections


def test_zero_distance_warning(classify_trip):
    status, rejections, warnings = classify_trip(
        trip_distance=0.0
    )

    assert status == "WARNING"
    assert rejections == []
    assert "ZERO_DISTANCE" in warnings


def test_negative_fare_warning(classify_trip):
    status, _, warnings = classify_trip(
        fare_amount=-20.0
    )

    assert status == "WARNING"
    assert "NEGATIVE_FARE" in warnings


def test_missing_passenger_count(classify_trip):
    status, _, warnings = classify_trip(
        passenger_count=None
    )

    assert status == "WARNING"
    assert "MISSING_PASSENGER_COUNT" in warnings


def test_high_passenger_count(classify_trip):
    status, _, warnings = classify_trip(
        passenger_count=8
    )

    assert status == "WARNING"
    assert "HIGH_PASSENGER_COUNT" in warnings


def test_multiple_warnings(classify_trip):
    status, _, warnings = classify_trip(
        trip_distance=0.0,
        fare_amount=-10.0,
        passenger_count=0,
    )

    assert status == "WARNING"
    assert "ZERO_DISTANCE" in warnings
    assert "NEGATIVE_FARE" in warnings
    assert "INVALID_PASSENGER_COUNT" in warnings


def test_rejection_priority_over_warning(classify_trip):
    status, rejections, warnings = classify_trip(
        trip_distance=-5.0,
        fare_amount=-10.0,
    )

    assert status == "REJECTED"
    assert "NEGATIVE_DISTANCE" in rejections
    assert "NEGATIVE_FARE" in warnings
def test_configurable_duration_threshold(
    classify_trip, monkeypatch
):
    from src.transformation import quality_rules

    rules = quality_rules.load_quality_rules()

    rules["rejection_thresholds"][
        "max_duration_minutes"
    ] = 10

    monkeypatch.setattr(
        quality_rules,
        "load_quality_rules",
        lambda: rules,
    )

    status, rejections, _ = classify_trip()

    assert status == "REJECTED"
    assert "EXCESSIVE_DURATION" in rejections


def test_configurable_distance_threshold(
    classify_trip, monkeypatch
):
    from src.transformation import quality_rules

    rules = quality_rules.load_quality_rules()

    rules["rejection_thresholds"][
        "max_distance_miles"
    ] = 3

    monkeypatch.setattr(
        quality_rules,
        "load_quality_rules",
        lambda: rules,
    )

    status, rejections, _ = classify_trip()

    assert status == "REJECTED"
    assert "EXCESSIVE_DISTANCE" in rejections


def test_configurable_fare_threshold(
    classify_trip, monkeypatch
):
    from src.transformation import quality_rules

    rules = quality_rules.load_quality_rules()

    rules["warning_thresholds"][
        "max_fare_amount"
    ] = 15

    monkeypatch.setattr(
        quality_rules,
        "load_quality_rules",
        lambda: rules,
    )

    status, rejections, warnings = classify_trip()

    assert status == "WARNING"
    assert rejections == []
    assert "HIGH_FARE" in warnings