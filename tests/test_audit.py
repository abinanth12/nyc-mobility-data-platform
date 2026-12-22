import json

import pytest

from src.utils import audit


@pytest.fixture
def audit_directory(tmp_path, monkeypatch):
    log_dir = tmp_path / "logs"

    monkeypatch.setattr(audit, "LOG_DIR", log_dir)

    return log_dir


def test_audit_directory_created(audit_directory):
    assert not audit_directory.exists()

    audit.write_audit_record(
        "test_audit.jsonl",
        {"status": "SUCCESS"},
    )

    assert audit_directory.is_dir()


def test_success_audit_record(audit_directory):
    record = {
        "execution_id": "test-001",
        "pipeline": "bronze_to_silver",
        "status": "SUCCESS",
        "input_records": 100,
        "accepted_records": 95,
        "rejected_records": 5,
        "input_reconciliation": "PASSED",
        "output_reconciliation": "PASSED",
    }

    path = audit.write_audit_record(
        "transformation_audit.jsonl",
        record,
    )

    saved_record = json.loads(
        path.read_text(encoding="utf-8")
    )

    assert saved_record == record


def test_failed_audit_record(audit_directory):
    record = {
        "execution_id": "test-002",
        "pipeline": "bronze_to_silver",
        "status": "FAILED",
        "input_records": None,
        "input_reconciliation": "NOT_CHECKED",
        "output_reconciliation": "NOT_CHECKED",
        "error": "Source file not found",
    }

    path = audit.write_audit_record(
        "transformation_audit.jsonl",
        record,
    )

    saved_record = json.loads(
        path.read_text(encoding="utf-8")
    )

    assert saved_record == record
    assert saved_record["status"] == "FAILED"


def test_audit_records_are_appended(audit_directory):
    first_record = {
        "execution_id": "test-001",
        "status": "SUCCESS",
    }

    second_record = {
        "execution_id": "test-002",
        "status": "FAILED",
    }

    audit.write_audit_record(
        "test_audit.jsonl",
        first_record,
    )

    path = audit.write_audit_record(
        "test_audit.jsonl",
        second_record,
    )

    records = [
        json.loads(line)
        for line in path.read_text(
            encoding="utf-8"
        ).splitlines()
    ]

    assert len(records) == 2
    assert records[0] == first_record
    assert records[1] == second_record


def test_audit_returns_correct_path(audit_directory):
    path = audit.write_audit_record(
        "test_audit.jsonl",
        {"status": "SUCCESS"},
    )

    assert path == audit_directory / "test_audit.jsonl"
    assert path.is_file()