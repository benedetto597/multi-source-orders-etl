"""Demo report context and deterministic SQLite queries against the target database."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path

from orders_etl import pipeline, synthetic
from orders_etl.schema import QUARANTINE_TABLE, TARGET_TABLE
from orders_etl.validate import ValidationReport

_SAMPLE_ORDERS_LIMIT = 10
_SAMPLE_QUARANTINE_LIMIT = 6


@dataclass(frozen=True)
class DemoContext:
    """Aggregated inputs and query results required to render the demo page."""

    orders_per_dc: int
    seed: int
    summary: synthetic.SyntheticSummary
    result: pipeline.PipelineResult
    report: ValidationReport
    by_status: list[tuple[str, int]]
    sample_orders: list[tuple[object, ...]]
    quarantine_reasons: list[tuple[str, int]]
    sample_quarantine: list[tuple[object, ...]]


def collect_target_details(
    db_path: Path,
) -> tuple[
    list[tuple[str, int]],
    list[tuple[object, ...]],
    list[tuple[str, int]],
    list[tuple[object, ...]],
]:
    """Read breakdowns and deterministic samples from the target SQLite database."""
    with closing(sqlite3.connect(db_path)) as conn:
        by_status = [
            (str(status) if status is not None else "(null)", int(count))
            for status, count in conn.execute(
                f"SELECT status, COUNT(*) FROM {TARGET_TABLE} "
                "GROUP BY status ORDER BY COUNT(*) DESC, status ASC"
            ).fetchall()
        ]
        sample_orders = conn.execute(
            f"""
            SELECT id, distribution_center, order_code, product_code, status,
                   requested_quantity, received_quantity, total, updated_at, source
            FROM {TARGET_TABLE}
            ORDER BY id ASC, distribution_center ASC
            LIMIT ?
            """,
            (_SAMPLE_ORDERS_LIMIT,),
        ).fetchall()
        quarantine_reasons = [
            (str(reason), int(count))
            for reason, count in conn.execute(
                f"SELECT quarantine_reason, COUNT(*) FROM {QUARANTINE_TABLE} "
                "GROUP BY quarantine_reason ORDER BY COUNT(*) DESC, quarantine_reason ASC"
            ).fetchall()
        ]
        sample_quarantine = conn.execute(
            f"""
            SELECT quarantine_reason, distribution_center, order_code, product_code,
                   status, requested_quantity, received_quantity, created_at, source
            FROM {QUARANTINE_TABLE}
            ORDER BY quarantine_reason ASC,
                     COALESCE(distribution_center, '') ASC,
                     COALESCE(source, '') ASC,
                     COALESCE(order_code, '') ASC,
                     COALESCE(product_code, -1) ASC,
                     COALESCE(created_at, '') ASC,
                     COALESCE(updated_at, '') ASC,
                     COALESCE(supplier_code, '') ASC,
                     COALESCE(total, -1) ASC
            LIMIT ?
            """,
            (_SAMPLE_QUARANTINE_LIMIT,),
        ).fetchall()
    return by_status, sample_orders, quarantine_reasons, sample_quarantine
