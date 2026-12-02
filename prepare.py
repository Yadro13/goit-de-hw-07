import argparse
import base64
import csv
import os
import secrets
import zipfile
from collections import Counter
from contextlib import contextmanager
from io import TextIOWrapper
from pathlib import Path
from tempfile import NamedTemporaryFile


ROOT = Path(__file__).resolve().parent
CREATE_SOURCE = """\
CREATE TABLE IF NOT EXISTS athlete_event_results (
    result_id BIGINT UNSIGNED PRIMARY KEY,
    athlete_id INT UNSIGNED NOT NULL,
    medal ENUM('Bronze', 'Silver', 'Gold') NULL,
    INDEX medal_idx (medal)
);
START TRANSACTION;
"""
INSERT_SOURCE = "INSERT INTO athlete_event_results (result_id, athlete_id, medal) VALUES\n"
MEDALS = ("Bronze", "Silver", "Gold")


def create_environment():
    path = ROOT / ".env"
    try:
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        print("Using the existing local .env")
        return
    with os.fdopen(descriptor, "w", encoding="ascii") as target:
        for name in ("POSTGRES_PASSWORD", "MYSQL_PASSWORD", "MYSQL_ROOT_PASSWORD"):
            target.write(f"{name}={secrets.token_urlsafe(24)}\n")
        key = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii")
        target.write(f"AIRFLOW_FERNET_KEY={key}\n")
    print("Created a local .env with fresh credentials")


@contextmanager
def open_source(path):
    if not zipfile.is_zipfile(path):
        with path.open(encoding="utf-8-sig", newline="") as source:
            yield source
        return
    with zipfile.ZipFile(path) as archive:
        members = [name for name in archive.namelist() if Path(name).name == "athlete_events.csv"]
        if len(members) != 1:
            raise ValueError("The ZIP must contain exactly one athlete_events.csv")
        with archive.open(members[0]) as raw, TextIOWrapper(raw, encoding="utf-8-sig", newline="") as source:
            yield source


def write_seed(source_path):
    target_path = ROOT / "data" / "01_athletes.sql"
    target_path.parent.mkdir(exist_ok=True)
    summary = Counter()
    temp_path = None
    try:
        with open_source(source_path) as source, NamedTemporaryFile(
            "w", encoding="ascii", dir=target_path.parent, delete=False
        ) as target:
            temp_path = Path(target.name)
            rows = csv.DictReader(source)
            if not {"ID", "Medal"}.issubset(rows.fieldnames or ()):
                raise ValueError("Expected the ID and Medal columns from athlete_events.csv")
            target.write(CREATE_SOURCE)
            values = []
            for result_id, row in enumerate(rows, 1):
                athlete_id = int(row["ID"])
                medal = row["Medal"]
                if athlete_id <= 0 or medal not in (*MEDALS, "NA", ""):
                    raise ValueError(f"Invalid input at result {result_id}")
                summary[medal or "NA"] += 1
                sql_medal = f"'{medal}'" if medal in MEDALS else "NULL"
                values.append(f"({result_id},{athlete_id},{sql_medal})")
                if len(values) == 1000:
                    target.write(INSERT_SOURCE + ",\n".join(values) + ";\n")
                    values.clear()
            if not summary:
                raise ValueError("The source CSV is empty")
            if values:
                target.write(INSERT_SOURCE + ",\n".join(values) + ";\n")
            target.write("COMMIT;\n")
        temp_path.chmod(0o644)
        temp_path.replace(target_path)
    finally:
        if temp_path is not None:
            temp_path.unlink(missing_ok=True)
    print(f"Prepared {sum(summary.values()):,} results")
    for medal in MEDALS:
        print(f"{medal}: {summary[medal]:,}")


def main():
    parser = argparse.ArgumentParser(description="Prepare local secrets and Olympic MySQL seed.")
    parser.add_argument("--source", type=Path, required=True, help="Path to athlete_events.csv or ZIP")
    args = parser.parse_args()
    write_seed(args.source)
    create_environment()


if __name__ == "__main__":
    main()
