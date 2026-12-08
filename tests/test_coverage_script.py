"""scripts.coverage on a synthetic lake with known holes: whole documents, a partial one, a day."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import scripts.coverage as cov
from ercot_lake.catalog import Catalog, CatalogProduct
from ercot_lake.contract import CATALOG_KEY, CONTRACT_VERSION, SPP_SCHEMA, curated_key
from ercot_lake.reader import LakeReader
from ingest.config import DEFAULT_CONFIG_PATH, Settings, load_settings

DAY = date(2026, 9, 3)  # CDT
START = datetime(2026, 9, 3, 5, 0, tzinfo=UTC)  # 00:00 CDT
AS_OF = datetime(2026, 9, 6, tzinfo=UTC)
WHOLE = {3, 10, 11}  # documents never taken
PARTIAL = 20  # a document taken for one point only


def _row(start: datetime, posted: datetime, point: str, interval_minutes: int) -> dict[str, object]:
    return {
        "interval_start": start,
        "interval_minutes": interval_minutes,
        "posted_at": posted,
        "ingested_at": posted + timedelta(minutes=2),
        "source": "api",
        "schema_version": 1,
        "settlement_point": point,
        "settlement_point_type": "HU",
        "price_mwh": 1.0,
        "dst_flag": False,
    }


def _write(root: Path, product: str, day: date, posted: datetime, rows: list[dict[str, object]]):
    path = root / curated_key(product, day, posted)
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=SPP_SCHEMA), path)


@pytest.fixture
def cfg() -> Settings:
    return load_settings(DEFAULT_CONFIG_PATH)


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    products = {
        k: CatalogProduct(name=k, table="spp", interval_minutes=m, schema_version=1, live=True)
        for k, m in (("np6-905-cd", 15), ("np4-190-cd", 60))
    }
    cat = Catalog(
        contract_version=CONTRACT_VERSION,
        generated_at=AS_OF,
        timezone="America/Chicago",
        products=products,
    )
    (tmp_path / CATALOG_KEY).parent.mkdir(parents=True)
    (tmp_path / CATALOG_KEY).write_text(cat.to_json())
    for i in range(96):
        if i in WHOLE:
            continue
        start = START + timedelta(minutes=15 * i)
        posted = start + timedelta(minutes=17, seconds=1)
        points = ["LZ_X"] if i == PARTIAL else ["HB_NORTH", "LZ_X"]
        _write(tmp_path, "np6-905-cd", DAY, posted, [_row(start, posted, p, 15) for p in points])
    posted = datetime(2026, 9, 2, 17, 31, tzinfo=UTC)
    hours = [START + timedelta(hours=h) for h in range(24) if h != 7]
    _write(tmp_path, "np4-190-cd", DAY, posted, [_row(h, posted, "HB_NORTH", 60) for h in hours])
    return tmp_path


def test_missing_documents_are_listed_and_classified(lake: Path, cfg: Settings) -> None:
    days, stamps = cov.coverage(
        LakeReader(lake), cfg.product("np6-905-cd"), DAY, DAY, as_of=AS_OF, point="HB_NORTH"
    )
    (d,) = days
    assert (d.expected, d.present) == (96, 92)
    gone = {int((m - START).total_seconds() // 900) for m in d.missing}
    assert gone == WHOLE | {PARTIAL}
    assert [int((m - START).total_seconds() // 900) for m in d.partial] == [PARTIAL]
    assert len(stamps) == 93  # the partial document's stamp is known too
    assert "missing 4 (1 partial)" in cov.render_day(d)


def test_repair_windows_bracket_by_neighbours_and_hold_no_present_posting(
    lake: Path, cfg: Settings
) -> None:
    days, stamps = cov.coverage(
        LakeReader(lake), cfg.product("np6-905-cd"), DAY, DAY, as_of=AS_OF, point="HB_NORTH"
    )
    whole = [m for m in days[0].missing if m not in days[0].partial]
    windows = cov.repair_windows(whole, stamps, 15)
    assert [len(w.intervals) for w in windows] == [1, 2]  # 10 and 11 share a window
    for w in windows:
        assert not [s for s in stamps if w.from_ < s <= w.to]
        for m in w.intervals:  # the missing document's expected stamp falls inside
            assert w.from_ < m + timedelta(minutes=17) <= w.to
    event = windows[0].event("np6-905-cd")
    assert event["source"] == "archive"
    assert event["from"].endswith("+00:00")


def test_repair_windows_edges() -> None:
    t = START
    assert cov.repair_windows([t], [], 15) == []  # nothing to bracket with
    assert cov.repair_windows([t], [t + timedelta(hours=1)], 15) == []  # no earlier stamp
    assert cov.repair_windows([t + timedelta(hours=5)], [t], 15) == []  # no later stamp


def test_day_ahead_hour_missing(lake: Path, cfg: Settings) -> None:
    days, _ = cov.coverage(
        LakeReader(lake), cfg.product("np4-190-cd"), DAY, DAY, as_of=AS_OF, point="HB_NORTH"
    )
    assert days[0].expected == 24
    assert [m.hour for m in days[0].missing] == [12]  # 07:00 CDT


def test_series_start_follows_the_first_interval(lake: Path, cfg: Settings) -> None:
    # a product without collected_from is not missing the days before its first data
    days, _ = cov.coverage(
        LakeReader(lake), cfg.product("np4-190-cd"), DAY - timedelta(days=3), DAY,
        as_of=AS_OF, point="HB_NORTH",
    )  # fmt: skip
    assert [d.day for d in days] == [DAY]


def test_month_counts() -> None:
    a = cov.Day("p", date(2026, 9, 1), "intervals", 96, 95, (START,))
    b = cov.Day("p", date(2026, 9, 2), "intervals", 96, 96)
    assert cov.month_counts([a, b]) == {"2026-09": (1, 192, 1)}


def test_main_prints_events_only_to_stdout(lake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = ["--root", str(lake), "--product", "np6-905-cd", "--from", "2026-09-03",
            "--to", "2026-09-03", "--as-of", AS_OF.isoformat(), "--events"]  # fmt: skip
    assert cov.main(args) == 1  # a gap is a failing exit
    out = capsys.readouterr()
    events = [json.loads(line) for line in out.out.splitlines()]
    assert len(events) == 2
    assert "missing 4" in out.err


def test_main_report_lists_windows(lake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    args = ["--root", str(lake), "--product", "np6-905-cd", "--from", "2026-09-03",
            "--to", "2026-09-03", "--as-of", AS_OF.isoformat(), "--repair"]  # fmt: skip
    cov.main(args)
    text = capsys.readouterr().out
    assert "np6-905-cd: expected 96, missing 4 in 1 days" in text
    assert "repairs 2" in text
