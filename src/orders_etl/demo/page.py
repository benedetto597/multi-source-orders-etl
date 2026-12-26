"""CSS assembly and full-page HTML rendering for the demo report."""

from __future__ import annotations

import base64
from functools import cache
from importlib.resources import files
from string import Template

from orders_etl.demo.data import DemoContext
from orders_etl.demo.formatting import escape, fmt_int
from orders_etl.demo.sections import (
    render_bar_chart,
    render_kpis,
    render_pipeline_steps,
    render_quarantine_section,
    render_sample_orders,
    render_validation_rows,
)
from orders_etl.schema import QUARANTINE_TABLE, TARGET_TABLE

REPO_URL = "https://github.com/benedetto597/multi-source-orders-etl"
_FONT_REF = 'url("fonts/instrument-sans-latin.woff2")'


@cache
def _page_css() -> str:
    """Shared demo-kit CSS (font inlined as a data URI) followed by this report's own styles."""
    kit = files("orders_etl") / "kit"
    font = base64.b64encode((kit / "fonts" / "instrument-sans-latin.woff2").read_bytes()).decode()
    base = (kit / "demo-kit.css").read_text(encoding="utf-8")
    base = base.replace(_FONT_REF, f"url(data:font/woff2;base64,{font})")
    return base + "\n" + (kit / "orders.css").read_text(encoding="utf-8")


@cache
def _page_template() -> Template:
    """Load the HTML page template from package data."""
    return Template((files("orders_etl.demo") / "page.html").read_text(encoding="utf-8"))


def render_html(ctx: DemoContext) -> str:
    """Render the complete self-contained HTML report for a demo run."""
    report = ctx.report
    if not report.ok:
        verdict_label, verdict_cls = "Failed", "badge-fail"
    elif report.count("WARN"):
        verdict_label, verdict_cls = "Passed with warnings", "badge-warn"
    else:
        verdict_label, verdict_cls = "Passed", "badge-pass"

    dc_rows = sorted(ctx.result.load.by_dc.items(), key=lambda kv: kv[0])
    source_rows = sorted(ctx.result.load.by_source.items(), key=lambda kv: (-kv[1], kv[0]))

    charts_html = "\n".join(
        [
            render_bar_chart("By distribution center", "Target rows per DC", dc_rows, "accent"),
            render_bar_chart("By winning source", "Latest-wins lineage", source_rows, "teal"),
            render_bar_chart("By order status", "Consolidated states", ctx.by_status, "indigo"),
        ]
    )

    sql_total = sum(ctx.summary.sql_rows.values())
    csv_total = sum(ctx.summary.csv_rows.values())

    return _page_template().substitute(
        css=_page_css(),
        repo_url=REPO_URL,
        seed=ctx.seed,
        orders_per_dc=fmt_int(ctx.orders_per_dc),
        mode=escape(ctx.result.mode),
        sql_total=fmt_int(sql_total),
        csv_total=fmt_int(csv_total),
        csv_files=ctx.summary.csv_files,
        kpis=render_kpis(ctx),
        pipeline_steps=render_pipeline_steps(ctx),
        target_total=fmt_int(ctx.result.load.total),
        charts=charts_html,
        target_table=TARGET_TABLE,
        verdict_cls=verdict_cls,
        verdict_label=escape(verdict_label),
        total_checks=len(report.checks),
        passed_checks=report.count("PASS"),
        warn_checks=report.count("WARN"),
        fail_checks=report.count("FAIL") + report.count("ERROR"),
        validation_rows=render_validation_rows(report.checks),
        sample_orders_count=len(ctx.sample_orders),
        sample_orders=render_sample_orders(ctx.sample_orders),
        quarantine_table=QUARANTINE_TABLE,
        quarantine_section=render_quarantine_section(ctx),
    )
