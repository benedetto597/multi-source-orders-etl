"""Acceptance tests for the static demo report."""

import re
import subprocess
import sys
from pathlib import Path

import pytest

from orders_etl.demo import build_demo


@pytest.fixture(scope="module")
def page(tmp_path_factory) -> str:
    path = build_demo(tmp_path_factory.mktemp("site"))
    assert path.name == "index.html"
    return path.read_text(encoding="utf-8")


def _kpi(html: str, name: str) -> int:
    match = re.search(rf'data-kpi="{name}"[^>]*data-value="(\d+)"', html)
    assert match, f"missing KPI {name}"
    return int(match.group(1))


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("extracted", 10600),
        ("duplicates_removed", 1412),
        ("rows_in_target", 9173),
        ("quarantined", 15),
        ("duplicate_keys", 0),
    ],
)
def test_kpis_match_the_documented_default_run(page, name, value):
    assert _kpi(page, name) == value


def test_all_nine_checks_are_listed(page):
    statuses = re.findall(r'data-check-status="(PASS|WARN|FAIL)"', page)
    assert len(statuses) == 9
    assert statuses.count("PASS") == 7
    assert statuses.count("WARN") == 2


def test_page_is_self_contained_and_labelled(page):
    assert not re.search(r'\ssrc\s*=\s*["\']?\s*(https?:)?//', page, re.I)
    assert not re.search(r'<link[^>]+href="(https?:)?//', page, re.I)
    assert "@import" not in page and "url(http" not in page
    assert '<link rel="icon" href="data:,">' in page
    assert 'name="viewport"' in page
    assert "synthetic data" in page.lower()
    assert "https://github.com/benedetto597/multi-source-orders-etl" in page


def test_no_machine_paths(page, tmp_path_factory):
    assert str(Path.home()) not in page
    assert Path.home().as_posix() not in page
    assert "AppData" not in page and "/tmp/" not in page


def test_deterministic(tmp_path):
    first = build_demo(tmp_path / "a", orders_per_dc=200, seed=7).read_bytes()
    second = build_demo(tmp_path / "b", orders_per_dc=200, seed=7).read_bytes()
    assert first == second


def test_ignores_environment_and_leaves_cwd_clean(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ETL_MODE", "incremental")
    monkeypatch.setenv("TARGET_DB_PATH", str(tmp_path / "leak.db"))
    monkeypatch.setenv("SOURCE_DB_URL", "sqlite:///leak_source.db")
    out = build_demo(tmp_path / "site", orders_per_dc=200)
    assert out.exists()
    assert sorted(p.name for p in tmp_path.iterdir()) == ["site"]


def test_module_is_runnable(tmp_path):
    subprocess.run(
        [sys.executable, "-m", "orders_etl.demo", "--out", str(tmp_path), "--orders-per-dc", "200"],
        check=True,
    )
    assert (tmp_path / "index.html").stat().st_size > 2000


def test_demo_uses_shared_kit(page):
    assert "data:font/woff2;base64," in page
    assert 'class="dk-plate"' in page
    assert "fonts/instrument-sans-latin.woff2" not in page


def test_ships_the_font_license(tmp_path):
    build_demo(tmp_path, orders_per_dc=200)
    assert "SIL Open Font License" in (tmp_path / "OFL.txt").read_text(encoding="utf-8")
