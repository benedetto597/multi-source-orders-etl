"""Acceptance tests: the dbt + DuckDB models must reproduce the pandas pipeline exactly.

Skipped unless the ``dbt`` extra is installed. The pandas pipeline is the oracle.
"""

import csv
import json
import os
import sqlite3
import subprocess
import sys
from collections import Counter
from contextlib import closing
from datetime import datetime
from pathlib import Path

import pytest

from orders_etl import pipeline, synthetic
from orders_etl.config import Settings

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("dbt.adapters.duckdb")

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
COLUMNS = (
    "id",
    "distribution_center",
    "order_code",
    "product_code",
    "status",
    "received_quantity",
    "requested_quantity",
    "total",
    "created_at",
    "updated_at",
    "supplier_code",
    "update_month",
    "source",
)
CSV_HEADER = (
    "id",
    "order_code",
    "product_code",
    "status",
    "received_quantity",
    "requested_quantity",
    "total",
    "created_at",
    "updated_at",
    "supplier_code",
    "update_month",
)


def _norm(value):
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, float):
        return round(value, 6)
    return value


def _rows(conn, table, extra=()):
    query = f"SELECT {', '.join((*COLUMNS, *extra))} FROM {table}"
    return [tuple(_norm(v) for v in row) for row in conn.execute(query).fetchall()]


def _tables(conn):
    return (
        _rows(conn, "consolidated_purchase_orders"),
        _rows(conn, "quarantined_purchase_orders", ("quarantine_reason",)),
    )


def _run_python(root, source_db, csv_dir):
    settings = Settings(
        source_db_url=f"sqlite:///{source_db.as_posix()}",
        csv_dir=csv_dir,
        target_db_path=root / "py" / "warehouse.db",
        reports_dir=root / "reports",
        mode="full",
        overlap_days=30,
        state_path=root / "py" / "etl_state.json",
    )
    pipeline.run_pipeline(settings, now=datetime(2025, 1, 15))
    with closing(sqlite3.connect(settings.target_db_path)) as conn:
        return _tables(conn)


def _dbt_build(root, source_db, csv_dir):
    env = {
        **os.environ,
        "ORDERS_SOURCE_DB": source_db.as_posix(),
        "ORDERS_CSV_DIR": csv_dir.as_posix(),
        "ORDERS_DUCKDB_PATH": (root / "dbt.duckdb").as_posix(),
    }
    command = [sys.executable, "-m", "dbt.cli.main", "build"]
    command += ["--project-dir", str(DBT_DIR), "--profiles-dir", str(DBT_DIR)]
    command += ["--target-path", str(root / "target"), "--log-path", str(root / "logs")]
    return subprocess.run(
        command, cwd=root, env=env, capture_output=True, encoding="utf-8", errors="replace"
    )


def _dbt_tables(root):
    with duckdb.connect(str(root / "dbt.duckdb"), read_only=True) as conn:
        return _tables(conn)


def _test_results(root, status):
    path = root / "target" / "run_results.json"
    results = json.loads(path.read_text(encoding="utf-8"))["results"]
    return {r["unique_id"].split(".")[2]: r["failures"] for r in results if r["status"] == status}


def _assert_same_rows(actual, expected):
    missing = list((Counter(expected) - Counter(actual)).elements())[:5]
    unexpected = list((Counter(actual) - Counter(expected)).elements())[:5]
    assert (missing, unexpected) == ([], [])
    assert len(actual) == len(expected)


def _sources(root, orders_per_dc):
    source_db, csv_dir = root / "source" / "legacy_source.db", root / "csv"
    synthetic.generate(source_db, csv_dir, orders_per_dc=orders_per_dc, seed=42)
    return source_db, csv_dir


def _write_csv(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, CSV_HEADER, restval="", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def _order(order_id, **values):
    row = {
        "id": order_id,
        "order_code": "110050000.0",
        "product_code": "4000001.0",
        "status": "Closed",
        "received_quantity": "5",
        "requested_quantity": "5",
        "total": "10.5",
        "created_at": "2024-12-01 08:00:00",
        "updated_at": "2024-12-02 08:00:00",
        "supplier_code": "Supplier 1",
        "update_month": "202412",
    }
    return {**row, **values}


@pytest.fixture(scope="module")
def default_run(tmp_path_factory):
    root = tmp_path_factory.mktemp("parity")
    source_db, csv_dir = _sources(root, 3000)
    expected = _run_python(root, source_db, csv_dir)
    proc = _dbt_build(root, source_db, csv_dir)
    assert proc.returncode == 0, proc.stdout[-4000:]
    return root, expected, _dbt_tables(root)


def test_target_matches_the_pandas_pipeline(default_run):
    _, (expected, _), (actual, _) = default_run
    assert len(actual) == 9173
    _assert_same_rows(actual, expected)


def test_quarantine_matches_the_pandas_pipeline(default_run):
    _, (_, expected), (_, actual) = default_run
    assert len(actual) == 15
    _assert_same_rows(actual, expected)


def test_checks_warn_like_the_python_validator(default_run):
    root, (target, quarantine), _ = default_run
    received, requested = COLUMNS.index("received_quantity"), COLUMNS.index("requested_quantity")
    over = sum(
        1
        for row in target
        if None not in (row[received], row[requested]) and row[received] > row[requested]
    )
    assert _test_results(root, "warn") == {
        "assert_no_over_delivery": over,
        "assert_no_quarantined_rows": len(quarantine),
    }
    assert len(_test_results(root, "pass")) >= 7


def test_edge_cases_match_the_pandas_pipeline(tmp_path):
    source_db, csv_dir = _sources(tmp_path, 100)
    with closing(sqlite3.connect(source_db)) as conn:
        sql_id, sql_updated = conn.execute(
            "SELECT id, updated_at FROM purchase_orders_dc_1 "
            "WHERE updated_at IS NOT NULL ORDER BY rowid LIMIT 1"
        ).fetchone()
    _write_csv(
        csv_dir / "dc_1" / "orders_202412_late.csv",
        [
            # same timestamp: the later row wins
            _order("90001", status="Shipped"),
            _order("90001", status="Closed"),
            # same timestamp as the SQL row: the CSV delivery wins
            _order(str(sql_id), status="Invoiced", updated_at=sql_updated),
            # a dated row beats a later undated one
            _order("90002", status="Confirmed"),
            _order("90002", status="Cancelled", created_at="", updated_at="N/A"),
            # created_at is the fallback when updated_at is missing
            _order("90003", status="Shipped", created_at="2024-12-05 10:00:00", updated_at=""),
            _order("90003", status="Closed", updated_at="2024-12-03 10:00:00"),
            # float-like ids, quantities and padded text
            _order("90004.0", updated_at="2024-12-01 09:00:00"),
            _order(" 90004 ", status="  Closed  ", received_quantity="12.0"),
            # pandas default missing-value markers
            _order("90005", status="N/A", supplier_code="NULL", total="null"),
            _order("90006", received_quantity="abc", product_code="", order_code=""),
            _order("A-7", order_code="X-1", created_at="not a date"),
            _order(""),
        ],
    )
    _write_csv(
        csv_dir / "regional" / "orders_202412.csv",
        [
            _order("91001", order_code="110060000.0"),
            _order("91002", order_code="210060000.0"),
            _order("91003", order_code="910060000.0"),
            _order("91004", order_code=""),
            _order("", order_code="910060001.0"),
        ],
    )
    expected_target, expected_quarantine = _run_python(tmp_path, source_db, csv_dir)
    proc = _dbt_build(tmp_path, source_db, csv_dir)
    assert proc.returncode == 0, proc.stdout[-4000:]
    target, quarantine = _dbt_tables(tmp_path)
    assert {"90001", "90004", "A-7", "91001", "91002"} <= {row[0] for row in target}
    assert {row[-1] for row in quarantine} == {"missing id", "unknown distribution center"}
    _assert_same_rows(target, expected_target)
    _assert_same_rows(quarantine, expected_quarantine)


def test_negative_quantity_fails_the_build(tmp_path):
    source_db, csv_dir = _sources(tmp_path, 100)
    _write_csv(
        csv_dir / "dc_1" / "orders_202412_late.csv",
        [_order("90001", requested_quantity="-5")],
    )
    proc = _dbt_build(tmp_path, source_db, csv_dir)
    assert proc.returncode != 0
    assert "assert_no_negative_values" in _test_results(tmp_path, "fail")
