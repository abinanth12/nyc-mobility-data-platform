import json
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[2]
LOG_DIR = ROOT_DIR / "logs"


def write_audit_record(filename, record):
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    audit_path = LOG_DIR / filename

    with audit_path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record) + "\n")

    return audit_path