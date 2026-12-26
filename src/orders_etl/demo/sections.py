"""HTML fragment builders for the demo report sections."""

from __future__ import annotations

from orders_etl.demo.data import DemoContext
from orders_etl.demo.formatting import escape, fmt_cell, fmt_int, fmt_money, pct
from orders_etl.validate import CheckResult

_PIPELINE_DESCS = (
    ("Extract", "Legacy SQL tables (dc_1, dc_2) + monthly CSV drops"),
    ("Normalize", "Coerce drifting text/float IDs, quantities, and mixed dates"),
    ("Quarantine", "Route rows missing a usable business key aside for review"),
    ("Deduplicate", "Latest-wins per (id, distribution_center) with tie-breaking"),
    ("Load", "Atomic single-transaction full refresh into SQLite warehouse"),
)


def _badge_class(status: str) -> str:
    return {
        "PASS": "badge-pass",
        "WARN": "badge-warn",
        "FAIL": "badge-fail",
        "ERROR": "badge-fail",
    }.get(status, "badge-neutral")


def _status_pill_class(status: object) -> str:
    return {
        "Closed": "pill-closed",
        "Cancelled": "pill-cancelled",
        "In progress": "pill-progress",
        "Confirmed": "pill-info",
        "Shipped": "pill-info",
        "Invoiced": "pill-info",
        "Partially received": "pill-warn",
    }.get(str(status), "pill-neutral")


def render_kpis(ctx: DemoContext) -> str:
    """Render the top-level run summary KPI cards."""
    res = ctx.result
    sql_note = f"SQL + {ctx.summary.csv_files} monthly CSVs"
    dedup_note = f"{pct(res.dedup.removed, res.extracted):.1f}% superseded versions"
    target_note = "Unique (id, dc) keys in target"
    quar_note = f"{pct(res.quarantined, res.extracted):.2f}% isolated for review"
    pk_note = "Primary-key integrity verified"
    quar_tone = "warn" if res.quarantined > 0 else "success"
    dup_tone = "success" if res.load.duplicate_keys == 0 else "fail"
    cards = [
        ("extracted", res.extracted, "Extracted rows", sql_note, "accent"),
        ("duplicates_removed", res.dedup.removed, "Duplicates removed", dedup_note, "neutral"),
        ("rows_in_target", res.load.total, "Consolidated rows", target_note, "success"),
        ("quarantined", res.quarantined, "Quarantined rows", quar_note, quar_tone),
        ("duplicate_keys", res.load.duplicate_keys, "Duplicate keys", pk_note, dup_tone),
    ]
    return "\n".join(
        f'<article class="kpi-card kpi-{tone}" data-kpi="{escape(key)}" data-value="{raw_val}">'
        f'<span class="kpi-label">{escape(label)}</span>'
        f'<strong class="kpi-value">{fmt_int(raw_val)}</strong>'
        f'<span class="kpi-note">{escape(note)}</span>'
        "</article>"
        for key, raw_val, label, note, tone in cards
    )


def render_pipeline_steps(ctx: DemoContext) -> str:
    """Render the six-stage pipeline flow cards."""
    res, report = ctx.result, ctx.report
    fails = report.count("FAIL") + report.count("ERROR")
    metrics = (
        f"{fmt_int(res.extracted)} rows",
        f"{fmt_int(res.extracted)} rows",
        f"{fmt_int(res.quarantined)} isolated",
        f"{fmt_int(res.dedup.removed)} dropped",
        f"{fmt_int(res.load.total)} loaded",
        f"{report.count('PASS')} pass, {report.count('WARN')} warn, {fails} fail",
    )
    stages = (
        *_PIPELINE_DESCS,
        ("Validate", f"{len(report.checks)} automated post-load data-quality checks"),
    )
    arrow = '\n<div class="step-arrow" aria-hidden="true">→</div>\n'
    return arrow.join(
        '<div class="step-card">'
        f'<div class="step-head"><span class="step-num">{num}</span>'
        f"<h3>{escape(title)}</h3></div>"
        f'<div class="step-metric">{escape(metric)}</div>'
        f'<p class="step-desc">{escape(desc)}</p>'
        "</div>"
        for num, ((title, desc), metric) in enumerate(zip(stages, metrics, strict=True), start=1)
    )


def render_bar_chart(title: str, subtitle: str, rows: list[tuple[str, int]], tone: str) -> str:
    """Render a horizontal SVG bar chart card."""
    total = sum(count for _, count in rows)
    max_val = max((count for _, count in rows), default=0)
    bar_rows = []
    for label, count in rows:
        share = pct(count, total)
        width = (count / max_val * 100.0) if max_val > 0 else 0.0
        bar_width = max(width, 1.5) if count > 0 else 0.0
        bar_rows.append(
            '<div class="bar-row"><div class="bar-meta">'
            f'<span class="bar-label">{escape(label)}</span>'
            f'<span class="bar-stat">{fmt_int(count)} '
            f'<span class="bar-pct">({share:.1f}%)</span></span></div>'
            '<div class="bar-track" role="img" '
            f'aria-label="{escape(label)}: {fmt_int(count)} rows ({share:.1f}%)">'
            '<svg class="bar-svg" viewBox="0 0 100 8" preserveAspectRatio="none">'
            f'<rect class="bar-fill bar-{tone}" x="0" y="0" width="{bar_width:.2f}" '
            'height="8" rx="4" ry="4"></rect></svg></div></div>'
        )
    return (
        '<article class="card chart-card">'
        f'<div class="card-header"><h3>{escape(title)}</h3>'
        f'<span class="card-sub">{escape(subtitle)}</span></div>'
        f'<div class="bar-list">{"".join(bar_rows)}</div>'
        "</article>"
    )


def render_validation_rows(checks: list[CheckResult]) -> str:
    """Render table rows for post-load data-quality checks."""
    return "\n".join(
        f'<tr data-check-status="{escape(check.status)}">'
        f'<td class="num-col">{idx}</td>'
        f'<td class="check-name">{escape(check.name)}</td>'
        f'<td><span class="badge {_badge_class(check.status)}">{escape(check.status)}</span></td>'
        f'<td class="check-detail">{fmt_cell(check.detail)}</td>'
        "</tr>"
        for idx, check in enumerate(checks, start=1)
    )


def render_sample_orders(rows: list[tuple[object, ...]]) -> str:
    """Render sample consolidated order table rows."""
    out = []
    for order_id, dc, order_code, product_code, status, req, rec, total, updated_at, source in rows:
        over = req is not None and rec is not None and int(rec) > int(req)
        rec_cls = ' class="num-col qty-over"' if over else ' class="num-col"'
        out.append(
            f'<tr><td class="mono">{fmt_cell(order_id)}</td>'
            f'<td><span class="tag">{fmt_cell(dc)}</span></td>'
            f'<td class="mono">{fmt_cell(order_code)}</td>'
            f'<td class="mono">{fmt_cell(product_code)}</td>'
            f'<td><span class="pill {_status_pill_class(status)}">{fmt_cell(status)}</span></td>'
            f'<td class="num-col">{fmt_int(req)}</td>'
            f"<td{rec_cls}>{fmt_int(rec)}</td>"
            f'<td class="num-col">{fmt_money(total)}</td>'
            f'<td class="mono">{fmt_cell(updated_at)}</td>'
            f'<td><span class="tag tag-source">{fmt_cell(source)}</span></td></tr>'
        )
    return "\n".join(out)


def render_quarantine_section(ctx: DemoContext) -> str:
    """Render the quarantine reason chips and sample quarantined rows."""
    if not ctx.quarantine_reasons:
        return (
            '<p class="empty-state">No rows were quarantined in this run. '
            "All extracted records carried a valid business key.</p>"
        )
    reason_chips = "".join(
        '<div class="reason-chip">'
        f'<span class="reason-name">{escape(reason)}</span>'
        f'<span class="reason-count">{fmt_int(count)}</span></div>'
        for reason, count in ctx.quarantine_reasons
    )
    rows = "".join(
        f'<tr><td><span class="badge badge-warn">{fmt_cell(reason)}</span></td>'
        f'<td><span class="tag">{fmt_cell(dc)}</span></td>'
        f'<td class="mono">{fmt_cell(order_code)}</td>'
        f'<td class="mono">{fmt_cell(product_code)}</td>'
        f'<td><span class="pill {_status_pill_class(status)}">{fmt_cell(status)}</span></td>'
        f'<td class="num-col">{fmt_int(req)}</td>'
        f'<td class="num-col">{fmt_int(rec)}</td>'
        f'<td class="mono">{fmt_cell(created_at)}</td>'
        f'<td><span class="tag tag-source">{fmt_cell(source)}</span></td></tr>'
        for reason, dc, order_code, product_code, status, req, rec, created_at, source in (
            ctx.sample_quarantine
        )
    )
    return (
        f'<div class="reason-list">{reason_chips}</div><div class="table-wrap"><table>'
        "<thead><tr><th>Reason</th><th>DC</th><th>Order code</th><th>Product</th>"
        '<th>Status</th><th class="num-col">Req.</th><th class="num-col">Rec.</th>'
        f"<th>Created At</th><th>Source</th></tr></thead><tbody>{rows}</tbody></table></div>"
    )
