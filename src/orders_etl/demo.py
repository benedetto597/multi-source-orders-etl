"""Generate a deterministic, self-contained static HTML demo report from the real ETL."""

from __future__ import annotations

import argparse
import base64
import html
import sqlite3
import tempfile
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime
from functools import cache
from importlib.resources import files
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
            "Extracted rows",
            f"SQL + {ctx.summary.csv_files} monthly CSVs",
            "accent",
        ),
        (
            "duplicates_removed",
            res.dedup.removed,
            "Duplicates removed",
            f"{dedup_pct:.1f}% superseded versions",
            "neutral",
        ),
        (
            "rows_in_target",
            res.load.total,
            "Consolidated rows",
            "Unique (id, dc) keys in target",
            "success",
        ),
        (
            "quarantined",
            res.quarantined,
            "Quarantined rows",
            f"{quar_pct:.2f}% isolated for review",
            "warn" if res.quarantined > 0 else "success",
        ),
        (
            "duplicate_keys",
            res.load.duplicate_keys,
            "Duplicate keys",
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
            f"{passed} pass, {warns} warn, {fails} fail",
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
        "<th>Reason</th><th>DC</th><th>Order code</th><th>Product</th>"
        '<th>Status</th><th class="num-col">Req.</th><th class="num-col">Rec.</th>'
        "<th>Created At</th><th>Source</th>"
        "</tr></thead>"
        f"<tbody>{''.join(rows)}</tbody>"
        "</table>"
        "</div>"
    )


_FONT_REF = 'url("fonts/instrument-sans-latin.woff2")'


@cache
def _page_css() -> str:
    """Shared demo-kit CSS (font inlined as a data URI) followed by this report's own styles."""
    kit = files("orders_etl") / "kit"
    font = base64.b64encode((kit / "fonts" / "instrument-sans-latin.woff2").read_bytes()).decode()
    base = (kit / "demo-kit.css").read_text(encoding="utf-8")
    base = base.replace(_FONT_REF, f"url(data:font/woff2;base64,{font})")
    return base + "\n" + (kit / "orders.css").read_text(encoding="utf-8")


def _render_html(ctx: _DemoContext) -> str:
    report = ctx.report
    if not report.ok:
        verdict_label, verdict_cls = "Failed", "badge-fail"
    elif report.count("WARN"):
        verdict_label, verdict_cls = "Passed with warnings", "badge-warn"
    else:
        verdict_label, verdict_cls = "Passed", "badge-pass"

    dc_rows = sorted(ctx.result.load.by_dc.items(), key=lambda kv: kv[0])
    source_rows = sorted(ctx.result.load.by_source.items(), key=lambda kv: (-kv[1], kv[0]))
    status_rows = ctx.by_status

    charts_html = "\n".join(
        [
            _render_bar_chart("By distribution center", "Target rows per DC", dc_rows, "accent"),
            _render_bar_chart("By winning source", "Latest-wins lineage", source_rows, "teal"),
            _render_bar_chart("By order status", "Consolidated states", status_rows, "indigo"),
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
  <title>Multi-source orders ETL: demo report</title>
  <style>
{_page_css()}
  </style>
</head>
<body>
  <header class="dk-plate">
    <div class="dk-wrap">
      <div class="dk-plate__top">
        <a class="dk-plate__owner" href="https://github.com/benedetto597">
          Edgar Benedetto’s portfolio</a>
        <a class="dk-plate__source" href="{REPO_URL}" rel="noopener noreferrer">
          View source on GitHub</a>
      </div>
      <div class="dk-plate__grid">
        <div>
          <h1 class="dk-plate__name">Multi-source orders ETL</h1>
          <p class="dk-plate__summary">
            Consolidates purchase orders from two distribution centers, arriving through a legacy
            SQL database with schema drift and monthly CSV drops, into one deduplicated, validated
            warehouse table.
          </p>
        </div>
        <dl class="dk-plate__specs">
          <dt>Stack</dt>
          <dd class="dk-chips">
            <span class="dk-chip">Python</span><span class="dk-chip">pandas</span>
            <span class="dk-chip">SQLAlchemy</span><span class="dk-chip">SQLite</span>
          </dd>
          <dt>Data</dt>
          <dd role="note">Synthetic data: every number below comes from running the real pipeline on
            deterministic synthetic data (seed <code>{ctx.seed}</code>,
            {_fmt_int(ctx.orders_per_dc)} SQL orders per center).</dd>
          <dt>Run</dt>
          <dd class="dk-chips">
            <span class="dk-chip">mode {_e(ctx.result.mode)}</span>
            <span class="dk-chip">{_fmt_int(sql_total)} SQL rows</span>
            <span class="dk-chip">
              {_fmt_int(csv_total)} CSV rows in {ctx.summary.csv_files} files</span>
          </dd>
        </dl>
      </div>
    </div>
  </header>

    <main class="dk-wrap">
      <section aria-labelledby="kpi-heading">
        <div class="section-head">
          <h2 id="kpi-heading">Run summary</h2>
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
          <h2 id="problem-heading">The problem</h2>
          <span class="section-sub">Why raw sources cannot be unioned directly</span>
        </div>
        <div class="card">
          <div class="problem-grid">
            <div class="problem-item">
              <h3>Schema and type drift</h3>
              <p>
                <code>dc_1</code> stores order codes, product codes, quantities, and dates as
                text/floats, while <code>dc_2</code> uses numeric columns with nullable
                <code>updated_at</code>.
              </p>
            </div>
            <div class="problem-item">
              <h3>Overlapping re-deliveries</h3>
              <p>
                Monthly CSV drops re-deliver earlier SQL orders with newer statuses. Business keys
                are composite <code>(id, distribution_center)</code> and resolved with latest-wins.
              </p>
            </div>
            <div class="problem-item">
              <h3>Non-destructive quality guards</h3>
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
          <h2 id="pipeline-heading">Pipeline stages</h2>
          <span class="section-sub">Actual row flow through each stage of this run</span>
        </div>
        <div class="pipeline-flow">
          {_render_pipeline_steps(ctx)}
        </div>
      </section>

      <section aria-labelledby="charts-heading">
        <div class="section-head">
          <h2 id="charts-heading">Target table breakdown</h2>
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
          <h2 id="validation-heading">Data-quality validation</h2>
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
          <h2 id="sample-heading">Sample consolidated rows</h2>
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
                  <th>Order code</th>
                  <th>Product</th>
                  <th>Status</th>
                  <th class="num-col">Req. qty</th>
                  <th class="num-col">Rec. qty</th>
                  <th class="num-col">Total</th>
                  <th>Updated at</th>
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
          <h2 id="quarantine-heading">Quarantine review</h2>
          <span class="section-sub">
            Rows routed to <code>{QUARANTINE_TABLE}</code> for inspection
          </span>
        </div>
        <div class="card">
          {_render_quarantine_section(ctx)}
        </div>
      </section>
    </main>

  <footer class="dk-footer">
    <div class="dk-wrap">
      <span>Built deterministically from synthetic data with
        <code>python -m orders_etl.demo --out site</code>.</span>
      <a href="{REPO_URL}" rel="noopener noreferrer">Source on GitHub</a>
    </div>
  </footer>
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
    # The page embeds Instrument Sans, so its license travels with the deploy folder.
    license_text = (files("orders_etl") / "kit" / "fonts" / "OFL.txt").read_text(encoding="utf-8")
    (out_dir / "OFL.txt").write_text(license_text, encoding="utf-8", newline="\n")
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
