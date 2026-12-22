import json
from datetime import datetime, timedelta

import duckdb
import pytest

from src.transformation import bronze_to_silver
from src.utils import audit


class LocalDuckDBConnection:
    def __init__(self, root):
        self.root = root
        self.connection = duckdb.connect(":memory:")

    def local_path(self, value):
        if isinstance(value, str) and value.startswith("s3://"):
            return (
                self.root / value.removeprefix("s3://")
            ).as_posix()

        return value

    def execute(self, query, parameters=None):
        query = query.replace(
            "s3://",
            self.root.as_posix() + "/",
        )

        if parameters is not None:
            parameters = [
                self.local_path(value)
                for value in parameters
            ]

            return self.connection.execute(
                query,
                parameters,
            )

        return self.connection.execute(query)

    def close(self):
        self.connection.close()


@pytest.fixture
def pipeline_environment(tmp_path, monkeypatch):
    root = tmp_path / "storage"

    bronze_path = (
        root
        / "nyc-mobility-bronze"
        / "yellow_taxi"
        / "year=2024"
        / "month=01"
        / "yellow_tripdata_2024-01.parquet"
    )

    silver_path = (
        root
        / "nyc-mobility-silver"
        / "yellow_taxi"
        / "year=2024"
        / "month=01"
        / "trips.parquet"
    )

    quarantine_path = (
        root
        / "nyc-mobility-silver"
        / "quarantine"
        / "yellow_taxi"
        / "year=2024"
        / "month=01"
        / "rejected_trips.parquet"
    )

    log_dir = tmp_path / "logs"

    for path in (
        bronze_path,
        silver_path,
        quarantine_path,
    ):
        path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

    monkeypatch.setattr(
        audit,
        "LOG_DIR",
        log_dir,
    )

    monkeypatch.setattr(
        bronze_to_silver,
        "create_duckdb_connection",
        lambda: LocalDuckDBConnection(root),
    )

    con = duckdb.connect(":memory:")

    try:
        con.execute(
            """
            CREATE TABLE sample_trips (
                VendorID INTEGER,
                tpep_pickup_datetime TIMESTAMP,
                tpep_dropoff_datetime TIMESTAMP,
                passenger_count BIGINT,
                trip_distance DOUBLE,
                RatecodeID BIGINT,
                store_and_fwd_flag VARCHAR,
                PULocationID INTEGER,
                DOLocationID INTEGER,
                payment_type BIGINT,
                fare_amount DOUBLE,
                extra DOUBLE,
                mta_tax DOUBLE,
                tip_amount DOUBLE,
                tolls_amount DOUBLE,
                improvement_surcharge DOUBLE,
                total_amount DOUBLE,
                congestion_surcharge DOUBLE,
                Airport_fee DOUBLE
            )
            """
        )

        pickup = datetime(2024, 1, 15, 10, 0)

        def make_trip(
            distance=5.0,
            duration=20,
            fare=20.0,
        ):
            return (
                1,
                pickup,
                pickup + timedelta(minutes=duration),
                1,
                distance,
                1,
                "N",
                100,
                200,
                1,
                fare,
                0.0,
                0.5,
                3.0,
                0.0,
                1.0,
                fare + 4.5,
                0.0,
                0.0,
            )

        rows = [
            make_trip(),
            make_trip(distance=8.0),
            make_trip(distance=0.0),
            make_trip(distance=-5.0),
            make_trip(duration=-10),
        ]

        con.executemany(
            """
            INSERT INTO sample_trips
            VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            rows,
        )

        con.execute(
            f"""
            COPY sample_trips
            TO '{bronze_path.as_posix()}'
            (FORMAT PARQUET)
            """
        )

    finally:
        con.close()

    return {
        "bronze": bronze_path,
        "silver": silver_path,
        "quarantine": quarantine_path,
        "audit": log_dir / "transformation_audit.jsonl",
    }


def read_audit_records(path):
    return [
        json.loads(line)
        for line in path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]


def count_records(path):
    con = duckdb.connect(":memory:")

    try:
        return con.execute(
            "SELECT COUNT(*) FROM read_parquet(?)",
            [path.as_posix()],
        ).fetchone()[0]

    finally:
        con.close()


def test_transformation_creates_outputs(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)

    assert pipeline_environment["silver"].is_file()
    assert pipeline_environment["quarantine"].is_file()


def test_record_reconciliation(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)

    bronze_count = count_records(
        pipeline_environment["bronze"]
    )

    silver_count = count_records(
        pipeline_environment["silver"]
    )

    quarantine_count = count_records(
        pipeline_environment["quarantine"]
    )

    assert bronze_count == 5
    assert silver_count == 3
    assert quarantine_count == 2

    assert bronze_count == (
        silver_count + quarantine_count
    )


def test_silver_contains_accepted_records(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)

    con = duckdb.connect(":memory:")

    try:
        results = con.execute(
            """
            SELECT quality_status, COUNT(*)
            FROM read_parquet(?)
            GROUP BY quality_status
            """,
            [
                pipeline_environment[
                    "silver"
                ].as_posix()
            ],
        ).fetchall()

        assert dict(results) == {
            "CLEAN": 2,
            "WARNING": 1,
        }

    finally:
        con.close()


def test_quarantine_contains_rejected_records(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)

    con = duckdb.connect(":memory:")

    try:
        results = con.execute(
            """
            SELECT
                quality_status,
                rejection_reasons
            FROM read_parquet(?)
            """,
            [
                pipeline_environment[
                    "quarantine"
                ].as_posix()
            ],
        ).fetchall()

        assert len(results) == 2

        assert all(
            status == "REJECTED"
            for status, _ in results
        )

        reasons = {
            reason
            for _, rejection_reasons in results
            for reason in rejection_reasons
        }

        assert "NEGATIVE_DISTANCE" in reasons
        assert "INVALID_DURATION" in reasons

    finally:
        con.close()


def test_successful_transformation_audit(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)

    records = read_audit_records(
        pipeline_environment["audit"]
    )

    assert len(records) == 1

    record = records[0]

    assert record["status"] == "SUCCESS"
    assert record["input_records"] == 5
    assert record["accepted_records"] == 3
    assert record["rejected_records"] == 2
    assert record["warning_records"] == 1
    assert record["clean_records"] == 2
    assert record["rejection_pct"] == 40.0
    assert record["silver_output_records"] == 3
    assert record["quarantine_output_records"] == 2
    assert record["input_reconciliation"] == "PASSED"
    assert record["output_reconciliation"] == "PASSED"
    assert record["error"] is None
    assert record["duration_seconds"] >= 0


def test_failed_transformation_audit(
    pipeline_environment,
):
    with pytest.raises(duckdb.IOException):
        bronze_to_silver.transform_month(2024, 12)

    records = read_audit_records(
        pipeline_environment["audit"]
    )

    assert len(records) == 1

    record = records[0]

    assert record["status"] == "FAILED"
    assert record["month"] == 12
    assert record["input_records"] is None
    assert record["input_reconciliation"] == "NOT_CHECKED"
    assert record["output_reconciliation"] == "NOT_CHECKED"
    assert record["error"]


def test_reprocessing_does_not_duplicate_records(
    pipeline_environment,
):
    bronze_to_silver.transform_month(2024, 1)
    bronze_to_silver.transform_month(2024, 1)

    assert count_records(
        pipeline_environment["silver"]
    ) == 3

    assert count_records(
        pipeline_environment["quarantine"]
    ) == 2

    records = read_audit_records(
        pipeline_environment["audit"]
    )

    assert len(records) == 2

    assert all(
        record["status"] == "SUCCESS"
        for record in records
    )

    assert (
        records[0]["execution_id"]
        != records[1]["execution_id"]
    )