"""Run the ETL on synthetic data and write the static demo report files."""

from __future__ import annotations

import argparse
import tempfile
from collections.abc import Sequence
from datetime import datetime
from importlib.resources import files
from pathlib import Path

from orders_etl import pipeline, synthetic
from orders_etl.config import Settings
from orders_etl.demo.data import DemoContext, collect_target_details
from orders_etl.demo.page import render_html
from orders_etl.validate import DataValidator

_FIXED_NOW = datetime(2025, 1, 15, 0, 0, 0)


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
        by_status, sample_orders, quarantine_reasons, sample_quarantine = collect_target_details(
            settings.target_db_path
        )

    ctx = DemoContext(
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
    out_path.write_text(render_html(ctx), encoding="utf-8", newline="\n")
    # The page embeds Instrument Sans, so its license travels with the deploy folder.
    license_text = (files("orders_etl") / "kit" / "fonts" / "OFL.txt").read_text(encoding="utf-8")
    (out_dir / "OFL.txt").write_text(license_text, encoding="utf-8", newline="\n")
    return out_path


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments and build the static HTML demo report."""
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
