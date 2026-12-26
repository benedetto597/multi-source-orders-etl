"""HTML escaping and value formatting helpers for the demo report."""

from __future__ import annotations

import html


def escape(value: object) -> str:
    """HTML-escape any data value (including quotes)."""
    return html.escape("" if value is None else str(value), quote=True)


def fmt_int(value: object) -> str:
    """Format an integer with thousands separators, or an em dash if None."""
    if value is None:
        return "—"
    return f"{int(value):,}"


def fmt_money(value: object) -> str:
    """Format a monetary amount as USD, or an em dash if None."""
    if value is None:
        return "—"
    return f"${float(value):,.2f}"


def fmt_cell(value: object) -> str:
    """Format a table cell value, HTML-escaped, or an em dash if empty."""
    if value is None or value == "":
        return "—"
    return escape(value)


def pct(part: int, total: int) -> float:
    """Return ``part`` as a percentage of ``total`` (0.0 when ``total`` is 0)."""
    return (part / total * 100.0) if total > 0 else 0.0
