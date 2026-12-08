"""Generate a deterministic, self-contained static HTML demo report from the real ETL."""

from __future__ import annotations

import argparse
import html
import sqlite3
import tempfile
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from orders_etl import pipeline, synthetic
from orders_etl.config import Settings
from orders_etl.schema import QUARANTINE_TABLE, TARGET_TABLE
from orders_etl.validate import CheckResult, DataValidator, ValidationReport

REPO_URL = "https://github.com/benedetto597/multi-source-orders-etl"
_FIXED_NOW = datetime(2025, 1, 15, 0, 0, 0)
_SAMPLE_ORDERS_LIMIT = 10
_SAMPLE_QUARANTINE_LIMIT = 6


@dataclass(frozen=True)
class _DemoContext:
    orders_per_dc: int
    seed: int
    summary: synthetic.SyntheticSummary
    result: pipeline.PipelineResult
    report: ValidationReport
    by_status: list[tuple[str, int]]
    sample_orders: list[tuple[object, ...]]
    quarantine_reasons: list[tuple[str, int]]
    sample_quarantine: list[tuple[object, ...]]


def _e(value: object) -> str:
    """HTML-escape any data value (including quotes)."""
    return html.escape("" if value is None else str(value), quote=True)


def _fmt_int(value: object) -> str:
    if value is None:
        return "—"
    return f"{int(value):,}"


def _fmt_money(value: object) -> str:
    if value is None:
        return "—"
    return f"${float(value):,.2f}"


def _fmt_cell(value: object) -> str:
    if value is None or value == "":
        return "—"
    return _e(value)


def _pct(part: int, total: int) -> float:
    return (part / total * 100.0) if total > 0 else 0.0


def _collect_target_details(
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


def _render_kpis(ctx: _DemoContext) -> str:
    res = ctx.result
    dedup_pct = _pct(res.dedup.removed, res.extracted)
    quar_pct = _pct(res.quarantined, res.extracted)
    cards = [
        (
            "extracted",
            res.extracted,
            "Extracted Rows",
            f"SQL + {ctx.summary.csv_files} monthly CSVs",
            "accent",
        ),
        (
            "duplicates_removed",
            res.dedup.removed,
            "Duplicates Removed",
            f"{dedup_pct:.1f}% superseded versions",
            "neutral",
        ),
        (
            "rows_in_target",
            res.load.total,
            "Consolidated Rows",
            "Unique (id, dc) keys in target",
            "success",
        ),
        (
            "quarantined",
            res.quarantined,
            "Quarantined Rows",
            f"{quar_pct:.2f}% isolated for review",
            "warn" if res.quarantined > 0 else "success",
        ),
        (
            "duplicate_keys",
            res.load.duplicate_keys,
            "Duplicate Keys",
            "Primary-key integrity verified",
            "success" if res.load.duplicate_keys == 0 else "fail",
        ),
    ]
    items = []
    for key, raw_val, label, note, tone in cards:
        items.append(
            f'<article class="kpi-card kpi-{tone}" data-kpi="{_e(key)}" data-value="{raw_val}">'
            f'<span class="kpi-label">{_e(label)}</span>'
            f'<strong class="kpi-value">{_fmt_int(raw_val)}</strong>'
            f'<span class="kpi-note">{_e(note)}</span>'
            "</article>"
        )
    return "\n".join(items)


def _render_pipeline_steps(ctx: _DemoContext) -> str:
    res = ctx.result
    passed = ctx.report.count("PASS")
    warns = ctx.report.count("WARN")
    fails = ctx.report.count("FAIL") + ctx.report.count("ERROR")
    steps = [
        (
            "1",
            "Extract",
            f"{_fmt_int(res.extracted)} rows",
            "Legacy SQL tables (dc_1, dc_2) + monthly CSV drops",
        ),
        (
            "2",
            "Normalize",
            f"{_fmt_int(res.extracted)} rows",
            "Coerce drifting text/float IDs, quantities, and mixed dates",
        ),
        (
            "3",
            "Quarantine",
            f"{_fmt_int(res.quarantined)} isolated",
            "Route rows missing a usable business key aside for review",
        ),
        (
            "4",
            "Deduplicate",
            f"{_fmt_int(res.dedup.removed)} dropped",
            "Latest-wins per (id, distribution_center) with tie-breaking",
        ),
        (
            "5",
            "Load",
            f"{_fmt_int(res.load.total)} loaded",
            "Atomic single-transaction full refresh into SQLite warehouse",
        ),
        (
            "6",
            "Validate",
            f"{passed}P · {warns}W · {fails}F",
            f"{len(ctx.report.checks)} automated post-load data-quality checks",
        ),
    ]
    parts: list[str] = []
    for idx, (num, title, metric, desc) in enumerate(steps):
        if idx > 0:
            parts.append('<div class="step-arrow" aria-hidden="true">→</div>')
        parts.append(
            '<div class="step-card">'
            f'<div class="step-head"><span class="step-num">{num}</span>'
            f"<h3>{_e(title)}</h3></div>"
            f'<div class="step-metric">{_e(metric)}</div>'
            f'<p class="step-desc">{_e(desc)}</p>'
            "</div>"
        )
    return "\n".join(parts)


def _render_bar_chart(title: str, subtitle: str, rows: list[tuple[str, int]], tone: str) -> str:
    total = sum(count for _, count in rows)
    max_val = max((count for _, count in rows), default=0)
    bar_rows = []
    for label, count in rows:
        share = _pct(count, total)
        width = (count / max_val * 100.0) if max_val > 0 else 0.0
        bar_width = max(width, 1.5) if count > 0 else 0.0
        bar_rows.append(
            '<div class="bar-row">'
            '<div class="bar-meta">'
            f'<span class="bar-label">{_e(label)}</span>'
            f'<span class="bar-stat">{_fmt_int(count)} '
            f'<span class="bar-pct">({share:.1f}%)</span></span>'
            "</div>"
            '<div class="bar-track" role="img" '
            f'aria-label="{_e(label)}: {_fmt_int(count)} rows ({share:.1f}%)">'
            '<svg class="bar-svg" viewBox="0 0 100 8" preserveAspectRatio="none">'
            f'<rect class="bar-fill bar-{tone}" x="0" y="0" width="{bar_width:.2f}" '
            'height="8" rx="4" ry="4"></rect>'
            "</svg>"
            "</div>"
            "</div>"
        )
    return (
        '<article class="card chart-card">'
        f'<div class="card-header"><h3>{_e(title)}</h3>'
        f'<span class="card-sub">{_e(subtitle)}</span></div>'
        f'<div class="bar-list">{"".join(bar_rows)}</div>'
        "</article>"
    )


def _badge_class(status: str) -> str:
    return {
        "PASS": "badge-pass",
        "WARN": "badge-warn",
        "FAIL": "badge-fail",
        "ERROR": "badge-fail",
    }.get(status, "badge-neutral")


def _status_pill_class(status: object) -> str:
    mapping = {
        "Closed": "pill-closed",
        "Cancelled": "pill-cancelled",
        "In progress": "pill-progress",
        "Confirmed": "pill-info",
        "Shipped": "pill-info",
        "Invoiced": "pill-info",
        "Partially received": "pill-warn",
    }
    return mapping.get(str(status), "pill-neutral")


def _render_validation_rows(checks: list[CheckResult]) -> str:
    rows = []
    for idx, check in enumerate(checks, start=1):
        status = check.status
        rows.append(
            f'<tr data-check-status="{_e(status)}">'
            f'<td class="num-col">{idx}</td>'
            f'<td class="check-name">{_e(check.name)}</td>'
            f'<td><span class="badge {_badge_class(status)}">{_e(status)}</span></td>'
            f'<td class="check-detail">{_fmt_cell(check.detail)}</td>'
            "</tr>"
        )
    return "\n".join(rows)


def _render_sample_orders(rows: list[tuple[object, ...]]) -> str:
    out = []
    for row in rows:
        order_id, dc, order_code, product_code, status, req, rec, total, updated_at, source = row
        over = (
            req is not None
            and rec is not None
            and int(rec) > int(req)  # highlight over-delivered quantities
        )
        rec_cls = ' class="num-col qty-over"' if over else ' class="num-col"'
        out.append(
            "<tr>"
            f'<td class="mono">{_fmt_cell(order_id)}</td>'
            f'<td><span class="tag">{_fmt_cell(dc)}</span></td>'
            f'<td class="mono">{_fmt_cell(order_code)}</td>'
            f'<td class="mono">{_fmt_cell(product_code)}</td>'
            f'<td><span class="pill {_status_pill_class(status)}">{_fmt_cell(status)}</span></td>'
            f'<td class="num-col">{_fmt_int(req)}</td>'
            f"<td{rec_cls}>{_fmt_int(rec)}</td>"
            f'<td class="num-col">{_fmt_money(total)}</td>'
            f'<td class="mono">{_fmt_cell(updated_at)}</td>'
            f'<td><span class="tag tag-source">{_fmt_cell(source)}</span></td>'
            "</tr>"
        )
    return "\n".join(out)


def _render_quarantine_section(ctx: _DemoContext) -> str:
    if not ctx.quarantine_reasons:
        return (
            '<p class="empty-state">No rows were quarantined in this run. '
            "All extracted records carried a valid business key.</p>"
        )
    reason_chips = "".join(
        '<div class="reason-chip">'
        f'<span class="reason-name">{_e(reason)}</span>'
        f'<span class="reason-count">{_fmt_int(count)}</span>'
        "</div>"
        for reason, count in ctx.quarantine_reasons
    )
    rows = []
    for row in ctx.sample_quarantine:
        reason, dc, order_code, product_code, status, req, rec, created_at, source = row
        rows.append(
            "<tr>"
            f'<td><span class="badge badge-warn">{_fmt_cell(reason)}</span></td>'
            f'<td><span class="tag">{_fmt_cell(dc)}</span></td>'
            f'<td class="mono">{_fmt_cell(order_code)}</td>'
            f'<td class="mono">{_fmt_cell(product_code)}</td>'
            f'<td><span class="pill {_status_pill_class(status)}">{_fmt_cell(status)}</span></td>'
            f'<td class="num-col">{_fmt_int(req)}</td>'
            f'<td class="num-col">{_fmt_int(rec)}</td>'
            f'<td class="mono">{_fmt_cell(created_at)}</td>'
            f'<td><span class="tag tag-source">{_fmt_cell(source)}</span></td>'
            "</tr>"
        )
    return (
        f'<div class="reason-list">{reason_chips}</div>'
        '<div class="table-wrap">'
        "<table>"
        "<thead><tr>"
        "<th>Reason</th><th>DC</th><th>Order Code</th><th>Product</th>"
        '<th>Status</th><th class="num-col">Req.</th><th class="num-col">Rec.</th>'
        "<th>Created At</th><th>Source</th>"
        "</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody>"
        "</table>"
        "</div>"
    )


_CSS = """\
:root {
  --bg: #f8fafc;
  --surface: #ffffff;
  --surface-subtle: #f1f5f9;
  --border: #e2e8f0;
  --text: #0f172a;
  --text-muted: #475569;
  --accent: #2563eb;
  --accent-soft: #eff6ff;
  --accent-border: #bfdbfe;
  --pass-bg: #dcfce7;
  --pass-fg: #166534;
  --warn-bg: #fef3c7;
  --warn-fg: #92400e;
  --fail-bg: #fee2e2;
  --fail-fg: #991b1b;
  --bar-track: #e2e8f0;
  --bar-accent: #2563eb;
  --bar-teal: #0d9488;
  --bar-indigo: #4f46e5;
  --shadow: 0 1px 2px rgba(15, 23, 42, 0.05), 0 1px 3px rgba(15, 23, 42, 0.04);
  --radius: 12px;
}

@media (prefers-color-scheme: dark) {
  :root {
    --bg: #0b1120;
    --surface: #111827;
    --surface-subtle: #1e293b;
    --border: #1f2937;
    --text: #f1f5f9;
    --text-muted: #94a3b8;
    --accent: #60a5fa;
    --accent-soft: rgba(59, 130, 246, 0.14);
    --accent-border: rgba(96, 165, 250, 0.35);
    --pass-bg: rgba(34, 197, 94, 0.18);
    --pass-fg: #86efac;
    --warn-bg: rgba(245, 158, 11, 0.18);
    --warn-fg: #fcd34d;
    --fail-bg: rgba(239, 68, 68, 0.18);
    --fail-fg: #fca5a5;
    --bar-track: #1e293b;
    --bar-accent: #60a5fa;
    --bar-teal: #2dd4bf;
    --bar-indigo: #818cf8;
    --shadow: 0 1px 3px rgba(0, 0, 0, 0.35);
  }
}

*, *::before, *::after {
  box-sizing: border-box;
}

html, body {
  margin: 0;
  padding: 0;
  background: var(--bg);
  color: var(--text);
  font-family: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  line-height: 1.55;
  -webkit-font-smoothing: antialiased;
}

a {
  color: var(--accent);
  text-decoration: none;
}

a:hover {
  text-decoration: underline;
}

.page {
  max-width: 1120px;
  margin: 0 auto;
  padding: clamp(1rem, 3vw, 2.25rem) clamp(0.875rem, 2.5vw, 1.5rem) 3rem;
}

/* Header */
.hero {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: clamp(1.25rem, 3vw, 2rem);
  box-shadow: var(--shadow);
  margin-bottom: 1.5rem;
}

.hero-top {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: flex-start;
  gap: 1rem;
  margin-bottom: 0.75rem;
}

.eyebrow {
  display: inline-block;
  font-size: 0.75rem;
  font-weight: 700;
  letter-spacing: 0.08em;
  text-transform: uppercase;
  color: var(--accent);
  margin-bottom: 0.35rem;
}

h1 {
  margin: 0;
  font-size: clamp(1.45rem, 3.2vw, 2rem);
  line-height: 1.2;
  letter-spacing: -0.02em;
}

h2 {
  margin: 0 0 0.85rem;
  font-size: 1.15rem;
  letter-spacing: -0.01em;
}

h3 {
  margin: 0;
  font-size: 0.98rem;
}

.hero-lead {
  margin: 0.5rem 0 1rem;
  color: var(--text-muted);
  max-width: 72ch;
  font-size: 0.96rem;
}

.repo-btn {
  display: inline-flex;
  align-items: center;
  gap: 0.45rem;
  padding: 0.5rem 0.9rem;
  border-radius: 8px;
  border: 1px solid var(--border);
  background: var(--surface-subtle);
  color: var(--text);
  font-size: 0.85rem;
  font-weight: 600;
  white-space: nowrap;
}

.repo-btn:hover {
  border-color: var(--accent);
  color: var(--accent);
  text-decoration: none;
}

.notice {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  padding: 0.75rem 1rem;
  border-radius: 8px;
  background: var(--accent-soft);
  border: 1px solid var(--accent-border);
  font-size: 0.875rem;
}

.notice strong {
  color: var(--text);
}

.meta-chips {
  display: flex;
  flex-wrap: wrap;
  gap: 0.4rem;
}

.meta-chip {
  font-size: 0.78rem;
  font-weight: 600;
  padding: 0.2rem 0.55rem;
  border-radius: 999px;
  background: var(--surface);
  border: 1px solid var(--border);
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}

/* Sections & Cards */
section {
  margin-bottom: 1.75rem;
}

.section-head {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 0.5rem 1rem;
  margin-bottom: 0.85rem;
}

.section-head h2 {
  margin: 0;
}

.section-sub {
  font-size: 0.85rem;
  color: var(--text-muted);
}

.card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: clamp(1rem, 2.5vw, 1.35rem);
  box-shadow: var(--shadow);
  min-width: 0;
}

.card-header {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 0.35rem;
  margin-bottom: 0.9rem;
}

.card-sub {
  font-size: 0.78rem;
  color: var(--text-muted);
}

/* Problem Summary */
.problem-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(240px, 100%), 1fr));
  gap: 0.85rem;
}

.problem-item {
  background: var(--surface-subtle);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 0.9rem 1rem;
}

.problem-item h3 {
  font-size: 0.9rem;
  margin-bottom: 0.35rem;
}

.problem-item p {
  margin: 0;
  font-size: 0.85rem;
  color: var(--text-muted);
}

/* KPI Grid */
.kpi-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(175px, 100%), 1fr));
  gap: 0.85rem;
}

.kpi-card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-top: 3px solid var(--border);
  border-radius: var(--radius);
  padding: 1rem 1.1rem;
  box-shadow: var(--shadow);
  display: flex;
  flex-direction: column;
  gap: 0.25rem;
  min-width: 0;
}

.kpi-accent { border-top-color: var(--accent); }
.kpi-success { border-top-color: #16a34a; }
.kpi-warn { border-top-color: #d97706; }
.kpi-fail { border-top-color: #dc2626; }
.kpi-neutral { border-top-color: #64748b; }

.kpi-label {
  font-size: 0.78rem;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--text-muted);
}

.kpi-value {
  font-size: clamp(1.45rem, 3vw, 1.85rem);
  font-weight: 700;
  line-height: 1.15;
  font-variant-numeric: tabular-nums;
}

.kpi-note {
  font-size: 0.78rem;
  color: var(--text-muted);
}

/* Pipeline Steps */
.pipeline-flow {
  display: flex;
  flex-wrap: wrap;
  align-items: stretch;
  gap: 0.65rem;
}

.step-card {
  flex: 1 1 140px;
  min-width: 0;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 0.85rem;
  box-shadow: var(--shadow);
}

.step-head {
  display: flex;
  align-items: center;
  gap: 0.45rem;
  margin-bottom: 0.4rem;
}

.step-num {
  width: 1.35rem;
  height: 1.35rem;
  border-radius: 999px;
  background: var(--accent-soft);
  color: var(--accent);
  font-size: 0.75rem;
  font-weight: 700;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  flex-shrink: 0;
}

.step-metric {
  font-size: 0.85rem;
  font-weight: 700;
  color: var(--accent);
  font-variant-numeric: tabular-nums;
  margin-bottom: 0.25rem;
}

.step-desc {
  margin: 0;
  font-size: 0.78rem;
  color: var(--text-muted);
  line-height: 1.4;
}

.step-arrow {
  display: none;
  align-items: center;
  color: var(--text-muted);
  font-weight: 700;
  font-size: 1rem;
  user-select: none;
}

@media (min-width: 980px) {
  .pipeline-flow {
    flex-wrap: nowrap;
    gap: 0.4rem;
  }
  .step-arrow {
    display: flex;
  }
}

/* Charts */
.charts-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(290px, 100%), 1fr));
  gap: 1rem;
}

.bar-list {
  display: flex;
  flex-direction: column;
  gap: 0.7rem;
}

.bar-meta {
  display: flex;
  justify-content: space-between;
  align-items: baseline;
  gap: 0.5rem;
  font-size: 0.84rem;
  margin-bottom: 0.25rem;
}

.bar-label {
  font-weight: 600;
  overflow-wrap: anywhere;
}

.bar-stat {
  font-variant-numeric: tabular-nums;
  font-weight: 600;
  white-space: nowrap;
}

.bar-pct {
  color: var(--text-muted);
  font-weight: 400;
  font-size: 0.78rem;
}

.bar-track {
  width: 100%;
  height: 8px;
  border-radius: 999px;
  background: var(--bar-track);
  overflow: hidden;
}

.bar-svg {
  display: block;
  width: 100%;
  height: 8px;
}

.bar-accent { fill: var(--bar-accent); }
.bar-teal { fill: var(--bar-teal); }
.bar-indigo { fill: var(--bar-indigo); }

/* Badges & Tags */
.badge, .pill, .tag {
  display: inline-block;
  font-size: 0.74rem;
  font-weight: 700;
  padding: 0.16rem 0.52rem;
  border-radius: 999px;
  white-space: nowrap;
}

.badge-pass { background: var(--pass-bg); color: var(--pass-fg); }
.badge-warn { background: var(--warn-bg); color: var(--warn-fg); }
.badge-fail { background: var(--fail-bg); color: var(--fail-fg); }
.badge-neutral { background: var(--surface-subtle); color: var(--text-muted); }

.pill-closed { background: var(--pass-bg); color: var(--pass-fg); }
.pill-cancelled { background: var(--fail-bg); color: var(--fail-fg); }
.pill-progress, .pill-warn { background: var(--warn-bg); color: var(--warn-fg); }
.pill-info { background: var(--accent-soft); color: var(--accent); }
.pill-neutral { background: var(--surface-subtle); color: var(--text-muted); }

.tag {
  background: var(--surface-subtle);
  color: var(--text);
  border: 1px solid var(--border);
  border-radius: 6px;
  font-weight: 600;
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
}

.tag-source {
  color: var(--text-muted);
}

/* Validation Summary */
.verdict-bar {
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  justify-content: space-between;
  gap: 0.75rem;
  margin-bottom: 1rem;
  padding-bottom: 0.85rem;
  border-bottom: 1px solid var(--border);
}

.verdict-counts {
  display: flex;
  flex-wrap: wrap;
  gap: 0.5rem 1rem;
  font-size: 0.84rem;
  color: var(--text-muted);
  font-variant-numeric: tabular-nums;
}

/* Tables */
.table-wrap {
  width: 100%;
  overflow-x: auto;
  -webkit-overflow-scrolling: touch;
}

table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.84rem;
}

th, td {
  padding: 0.6rem 0.7rem;
  text-align: left;
  border-bottom: 1px solid var(--border);
  vertical-align: middle;
}

th {
  font-size: 0.74rem;
  font-weight: 700;
  text-transform: uppercase;
  letter-spacing: 0.04em;
  color: var(--text-muted);
  background: var(--surface-subtle);
  white-space: nowrap;
}

tbody tr:last-child td {
  border-bottom: none;
}

.num-col {
  text-align: right;
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}

.mono {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 0.8rem;
  white-space: nowrap;
}

.check-name {
  font-weight: 600;
  white-space: nowrap;
}

.check-detail {
  color: var(--text-muted);
  min-width: 180px;
}

.qty-over {
  color: var(--warn-fg);
  font-weight: 700;
}

/* Quarantine */
.reason-list {
  display: flex;
  flex-wrap: wrap;
  gap: 0.6rem;
  margin-bottom: 1rem;
}

.reason-chip {
  display: inline-flex;
  align-items: center;
  gap: 0.5rem;
  padding: 0.4rem 0.75rem;
  border-radius: 8px;
  background: var(--surface-subtle);
  border: 1px solid var(--border);
  font-size: 0.84rem;
}

.reason-name {
  font-weight: 600;
}

.reason-count {
  font-weight: 700;
  padding: 0.1rem 0.45rem;
  border-radius: 999px;
  background: var(--warn-bg);
  color: var(--warn-fg);
  font-variant-numeric: tabular-nums;
  font-size: 0.78rem;
}

.empty-state {
  margin: 0;
  color: var(--text-muted);
  font-size: 0.88rem;
}

/* Footer */
footer {
  margin-top: 2rem;
  padding-top: 1.25rem;
  border-top: 1px solid var(--border);
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 0.5rem 1rem;
  font-size: 0.82rem;
  color: var(--text-muted);
}

footer a {
  overflow-wrap: anywhere;
}

code {
  font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  font-size: 0.82em;
  background: var(--surface-subtle);
  padding: 0.1rem 0.35rem;
  border-radius: 4px;
}
"""


def _render_html(ctx: _DemoContext) -> str:
    report = ctx.report
    if not report.ok:
        verdict_label, verdict_cls = "FAILED", "badge-fail"
    elif report.count("WARN"):
        verdict_label, verdict_cls = "PASSED WITH WARNINGS", "badge-warn"
    else:
        verdict_label, verdict_cls = "PASSED", "badge-pass"

    dc_rows = sorted(ctx.result.load.by_dc.items(), key=lambda kv: kv[0])
    source_rows = sorted(ctx.result.load.by_source.items(), key=lambda kv: (-kv[1], kv[0]))
    status_rows = ctx.by_status

    charts_html = "\n".join(
        [
            _render_bar_chart("By Distribution Center", "Target rows per DC", dc_rows, "accent"),
            _render_bar_chart("By Winning Source", "Latest-wins lineage", source_rows, "teal"),
            _render_bar_chart("By Order Status", "Consolidated states", status_rows, "indigo"),
        ]
    )

    sql_total = sum(ctx.summary.sql_rows.values())
    csv_total = sum(ctx.summary.csv_rows.values())
    total_checks = len(report.checks)
    passed_checks = report.count("PASS")
    warn_checks = report.count("WARN")
    fail_checks = report.count("FAIL") + report.count("ERROR")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <link rel="icon" href="data:,">
  <title>Multi-Source Orders ETL — Static Demo Report</title>
  <style>
{_CSS}
  </style>
</head>
<body>
  <div class="page">
    <header class="hero">
      <div class="hero-top">
        <div>
          <span class="eyebrow">ETL Pipeline Output</span>
          <h1>Multi-Source Orders ETL</h1>
        </div>
        <a class="repo-btn" href="{REPO_URL}" target="_blank" rel="noopener noreferrer">
          View source on GitHub ↗
        </a>
      </div>
      <p class="hero-lead">
        Consolidates purchase orders from two distribution centers arriving through a legacy SQL
        database with schema drift and monthly CSV drops into a single deduplicated, validated
        warehouse table.
      </p>
      <div class="notice" role="note">
        <div>
          <strong>Synthetic data notice:</strong> Every metric and row below is produced by
          running the real pipeline on deterministic <strong>synthetic data</strong>
          (seed <code>{ctx.seed}</code>, <code>{_fmt_int(ctx.orders_per_dc)}</code> SQL orders per
          center).
        </div>
        <div class="meta-chips">
          <span class="meta-chip">mode: {_e(ctx.result.mode)}</span>
          <span class="meta-chip">SQL: {_fmt_int(sql_total)}</span>
          <span class="meta-chip">CSVs: {_fmt_int(csv_total)} ({ctx.summary.csv_files} files)</span>
        </div>
      </div>
    </header>

    <main>
      <section aria-labelledby="kpi-heading">
        <div class="section-head">
          <h2 id="kpi-heading">Run Summary</h2>
          <span class="section-sub">
            End-to-end volumes across extract, dedup, quarantine, and load
          </span>
        </div>
        <div class="kpi-grid">
          {_render_kpis(ctx)}
        </div>
      </section>

      <section aria-labelledby="problem-heading">
        <div class="section-head">
          <h2 id="problem-heading">The Problem Solved</h2>
          <span class="section-sub">Why raw sources cannot be unioned directly</span>
        </div>
        <div class="card">
          <div class="problem-grid">
            <div class="problem-item">
              <h3>Schema &amp; Type Drift</h3>
              <p>
                <code>dc_1</code> stores order codes, product codes, quantities, and dates as
                text/floats, while <code>dc_2</code> uses numeric columns with nullable
                <code>updated_at</code>.
              </p>
            </div>
            <div class="problem-item">
              <h3>Overlapping Re-Deliveries</h3>
              <p>
                Monthly CSV drops re-deliver earlier SQL orders with newer statuses. Business keys
                are composite <code>(id, distribution_center)</code> and resolved with latest-wins.
              </p>
            </div>
            <div class="problem-item">
              <h3>Non-Destructive Quality Guards</h3>
              <p>
                Records missing a usable key are isolated into
                <code>quarantined_purchase_orders</code> instead of aborting the batch, while
                over-deliveries are preserved and flagged.
              </p>
            </div>
          </div>
        </div>
      </section>

      <section aria-labelledby="pipeline-heading">
        <div class="section-head">
          <h2 id="pipeline-heading">Pipeline Stages</h2>
          <span class="section-sub">Actual row flow through each stage of this run</span>
        </div>
        <div class="pipeline-flow">
          {_render_pipeline_steps(ctx)}
        </div>
      </section>

      <section aria-labelledby="charts-heading">
        <div class="section-head">
          <h2 id="charts-heading">Target Table Breakdown</h2>
          <span class="section-sub">
            Distribution of {_fmt_int(ctx.result.load.total)} consolidated rows
          </span>
        </div>
        <div class="charts-grid">
          {charts_html}
        </div>
      </section>

      <section aria-labelledby="validation-heading">
        <div class="section-head">
          <h2 id="validation-heading">Data-Quality Validation</h2>
          <span class="section-sub">
            Post-load verification against <code>{TARGET_TABLE}</code>
          </span>
        </div>
        <div class="card">
          <div class="verdict-bar">
            <span class="badge {verdict_cls}">{_e(verdict_label)}</span>
            <div class="verdict-counts">
              <span><strong>{total_checks}</strong> checks</span>
              <span><strong>{passed_checks}</strong> passed</span>
              <span><strong>{warn_checks}</strong> warnings</span>
              <span><strong>{fail_checks}</strong> failed</span>
            </div>
          </div>
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th class="num-col">#</th>
                  <th>Check</th>
                  <th>Status</th>
                  <th>Detail</th>
                </tr>
              </thead>
              <tbody>
                {_render_validation_rows(report.checks)}
              </tbody>
            </table>
          </div>
        </div>
      </section>

      <section aria-labelledby="sample-heading">
        <div class="section-head">
          <h2 id="sample-heading">Sample Consolidated Rows</h2>
          <span class="section-sub">
            First {len(ctx.sample_orders)} rows ordered by <code>(id, distribution_center)</code>
          </span>
        </div>
        <div class="card">
          <div class="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>ID</th>
                  <th>DC</th>
                  <th>Order Code</th>
                  <th>Product</th>
                  <th>Status</th>
                  <th class="num-col">Req. Qty</th>
                  <th class="num-col">Rec. Qty</th>
                  <th class="num-col">Total</th>
                  <th>Updated At</th>
                  <th>Source</th>
                </tr>
              </thead>
              <tbody>
                {_render_sample_orders(ctx.sample_orders)}
              </tbody>
            </table>
          </div>
        </div>
      </section>

      <section aria-labelledby="quarantine-heading">
        <div class="section-head">
          <h2 id="quarantine-heading">Quarantine Review</h2>
          <span class="section-sub">
            Rows routed to <code>{QUARANTINE_TABLE}</code> for inspection
          </span>
        </div>
        <div class="card">
          {_render_quarantine_section(ctx)}
        </div>
      </section>
    </main>

    <footer>
      <span>
        Built deterministically from synthetic data via
        <code>python -m orders_etl.demo --out site</code>.
      </span>
      <a href="{REPO_URL}" target="_blank" rel="noopener noreferrer">{REPO_URL}</a>
    </footer>
  </div>
</body>
</html>
"""


def build_demo(out_dir: Path, orders_per_dc: int = 3000, seed: int = 42) -> Path:
    """Run the real ETL on synthetic data in a temp dir and write ``<out_dir>/index.html``."""
    out_dir = Path(out_dir)
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        source_db = root / "source" / "legacy_source.db"
        csv_dir = root / "csv"
        target_db = root / "target" / "warehouse.db"

        summary = synthetic.generate(source_db, csv_dir, orders_per_dc=orders_per_dc, seed=seed)
        settings = Settings(
            source_db_url=f"sqlite:///{source_db.as_posix()}",
            csv_dir=csv_dir,
            target_db_path=target_db,
            reports_dir=root / "reports",
            mode="full",
            overlap_days=30,
            state_path=root / "target" / "etl_state.json",
        )
        result = pipeline.run_pipeline(settings, now=_FIXED_NOW)
        report = DataValidator(settings.target_db_path).run()
        by_status, sample_orders, quarantine_reasons, sample_quarantine = _collect_target_details(
            settings.target_db_path
        )

    ctx = _DemoContext(
        orders_per_dc=orders_per_dc,
        seed=seed,
        summary=summary,
        result=result,
        report=report,
        by_status=by_status,
        sample_orders=sample_orders,
        quarantine_reasons=quarantine_reasons,
        sample_quarantine=sample_quarantine,
    )

    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / "index.html"
    out_path.write_text(_render_html(ctx), encoding="utf-8", newline="\n")
    return out_path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m orders_etl.demo",
        description="Build the static HTML demo report from a full ETL run on synthetic data.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("site"),
        help="Output directory for index.html (default: site)",
    )
    parser.add_argument(
        "--orders-per-dc",
        type=int,
        default=3000,
        help="Synthetic SQL orders generated per distribution center (default: 3000)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=42,
        help="Random seed for synthetic data generation (default: 42)",
    )
    args = parser.parse_args(argv)
    out_path = build_demo(args.out, orders_per_dc=args.orders_per_dc, seed=args.seed)
    print(f"Demo report written to {out_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
