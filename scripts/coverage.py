"""Coverage of a lake, per product and day: expected intervals against present ones. Read-only.

    uv run python -m scripts.coverage --root ./data --from 2025-12-05 --to 2026-12-07 \
        [--product np6-905-cd,np4-190-cd] [--point HB_NORTH] [--only NAME] [--as-of ISO] \
        [--all-days] [--repair | --events]

The expected grid is the daily report's (``ingest.report``), counted from each product's
``collected_from``; the present intervals are read through ``ercot_lake`` as of ``--as-of``
(default now), so what is printed is what a consumer reading at that moment would find. Hourly
reports (load forecast, wind, solar) are counted by posting hour, as the report does, from the
``posted_at`` of the rows (a lake copy has no ``raw/`` listing).

Prices are checked for one settlement point (``--point``, default HB_NORTH) and each missing
interval is then looked up for every point: missing for all (a document ERCOT never posted or
we never took) or only for some (a document taken in part).

``--repair`` adds, for products posted one document per interval, the posting windows that
would repair the holes, and ``--events`` prints them (only them, to stdout) as backfill events,
one JSON object per line. A window is bounded by the stamps of the documents present on either
side (lower exclusive, upper inclusive) so that it holds no posting already in the lake;
consecutive missing documents with no present posting between them share one window.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import cast

import pyarrow as pa
import pyarrow.compute as pc

from ercot_lake.reader import LakeReader
from ercot_lake.timeutil import CT
from ingest.config import Product, load_settings
from ingest.report import expected_intervals, expected_posting_hours

CHUNK_DAYS = 30  # interval days per read; the reader refuses more than 62
HOURLY_REACH = timedelta(days=8)  # an hourly report lists intervals up to a week ahead
POSTING_LAG = timedelta(minutes=2)  # a 15-minute price document is stamped ~2 min after the end
_PAIR = pa.schema(
    [("interval_start", pa.timestamp("us", tz="UTC")), ("posted_at", pa.timestamp("us", tz="UTC"))]
)
SEP = " | "
SHOWN = 100  # missing starts printed per day


@dataclass(frozen=True)
class Day:
    product: str
    day: date
    unit: str  # intervals | postings
    expected: int
    present: int
    missing: tuple[datetime, ...] = ()
    # the missing intervals that exist for some other point (a partly taken document)
    partial: tuple[datetime, ...] = ()


@dataclass(frozen=True)
class Window:
    """One posting window: ``from_`` exclusive, ``to`` inclusive, both UTC."""

    from_: datetime
    to: datetime
    intervals: tuple[datetime, ...] = field(default=())

    def event(self, product: str) -> dict[str, str]:
        return {
            "product": product,
            "source": "archive",
            "from": self.from_.isoformat(),
            "to": self.to.isoformat(),
        }


def repair_windows(
    missing: Sequence[datetime],
    stamps: Sequence[datetime],
    interval_minutes: int,
) -> list[Window]:
    """Posting windows that hold the documents of ``missing`` intervals and no present one.

    A document is expected at its interval's end plus ``POSTING_LAG``. Its neighbours are the
    nearest present stamps either side of that moment: the window runs from the earlier
    (exclusive) to one second before the later (``to`` is inclusive), so a document stamped
    anywhere between them is taken, and holes with the same neighbours share one window. A hole
    after the newest stamp has no upper neighbour and is left to the scheduled run.
    """
    present = sorted(set(stamps))
    step = timedelta(minutes=interval_minutes)
    groups: dict[tuple[datetime, datetime], list[datetime]] = {}
    for start in sorted(missing):
        due = start + step + POSTING_LAG
        before = [s for s in present if s < due]
        after = [s for s in present if s >= due]
        if not before or not after:
            continue
        groups.setdefault((before[-1], after[0]), []).append(start)
    return [
        Window(lo, hi - timedelta(seconds=1), tuple(starts))
        for (lo, hi), starts in sorted(groups.items())
    ]


def _only(product: Product, point: str | None, only: str | None) -> list[str] | None:
    """The name filter: a settlement point for prices, or one series (the first declared)."""
    if only:
        return [only]
    if product.table == "spp":
        return [point] if point else None
    if product.table == "series" and product.transform.series:
        return [next(iter(product.transform.series.values()))]
    return None


def read_postings(  # noqa: PLR0913, PLR0917  (a range, a filter and a clock)
    reader: LakeReader,
    product: Product,
    only: list[str] | None,
    d_from: date,
    d_to: date,
    as_of: datetime,
) -> pa.Table:
    """``interval_start`` and ``posted_at`` of every posting row of the days, as known then."""
    hourly = product.cadence == "hourly"
    parts: list[pa.Table] = []
    day = d_from
    while day <= d_to:
        last = min(day + timedelta(days=CHUNK_DAYS - 1), d_to)
        start = datetime.combine(day, datetime.min.time(), tzinfo=CT).astimezone(UTC)
        end = datetime.combine(last + timedelta(days=1), datetime.min.time(), tzinfo=CT)
        end = end.astimezone(UTC)
        if hourly:  # postings of these days list intervals around them
            start, end = start - timedelta(days=1), end + HOURLY_REACH
        t = reader.postings(product.key, start, end, as_of=as_of, only=only)
        parts.append(t.select(["interval_start", "posted_at"]).cast(_PAIR))
        day = last + timedelta(days=1)
    return pa.concat_tables(parts) if parts else _PAIR.empty_table()


def _starts(table: pa.Table, column: str) -> set[datetime]:
    return set(cast(list[datetime], pc.unique(table.column(column)).to_pylist()))


def _all_points(reader: LakeReader, product: Product, day: date, as_of: datetime) -> set[datetime]:
    """Intervals of a day that exist for any settlement point or AS type, any series."""
    start = datetime.combine(day, datetime.min.time(), tzinfo=CT).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), datetime.min.time(), tzinfo=CT)
    t = reader.postings(product.key, start, end.astimezone(UTC), as_of=as_of)
    return _starts(t, "interval_start")


def coverage(  # noqa: PLR0913  (a range, a filter and a clock)
    reader: LakeReader,
    product: Product,
    d_from: date,
    d_to: date,
    *,
    as_of: datetime,
    point: str | None = None,
    only: str | None = None,
) -> tuple[list[Day], list[datetime]]:
    """Per delivery day: expected and present counts, and the missing starts.

    Also returns every posting stamp seen (for ``repair_windows``): those of the filtered
    rows plus those of any interval found for another point.
    """
    names = _only(product, point, only)
    table = read_postings(reader, product, names, d_from, d_to, as_of)
    hourly = product.cadence == "hourly"
    if hourly:
        seen = {t.replace(minute=0, second=0, microsecond=0) for t in _starts(table, "posted_at")}
    else:
        seen = _starts(table, "interval_start")
    stamps = sorted(_starts(table, "posted_at"))
    # Counted from the declared start, else from the first interval the lake holds: a product
    # added later has no earlier history to be missing.
    first = product.collected_from or (min(seen) if seen else None)
    days: list[Day] = []
    day = d_from
    while day <= d_to:
        if hourly:
            grid = expected_posting_hours(day, now=as_of)
        else:
            grid = expected_intervals(product, day, now=as_of)
        if first is not None:
            grid = [s for s in grid if s >= first]
        if grid:
            missing = tuple(s for s in grid if s not in seen)
            partial: tuple[datetime, ...] = ()
            if missing and not hourly and names is not None and product.table != "series":
                others = _all_points(reader, product, day, as_of)
                partial = tuple(s for s in missing if s in others)
                if partial:
                    more = reader.postings(
                        product.key, min(partial), max(partial) + timedelta(minutes=1), as_of=as_of
                    )
                    stamps.extend(_starts(more, "posted_at"))
            days.append(
                Day(
                    product.key,
                    day,
                    "postings" if hourly else "intervals",
                    len(grid),
                    len(grid) - len(missing),
                    missing,
                    partial,
                )
            )
        day += timedelta(days=1)
    return days, sorted(set(stamps))


def _ct(ts: datetime) -> str:
    return ts.astimezone(CT).strftime("%m-%d %H:%M")


def render_day(d: Day) -> str:
    base = f"{d.product}{SEP}{d.day}{SEP}expected {d.expected}{SEP}present {d.present}"
    if not d.missing:
        return base
    shown = ", ".join(f"{m.strftime('%Y-%m-%dT%H:%MZ')} ({_ct(m)} CT)" for m in d.missing[:SHOWN])
    more = f" (+{len(d.missing) - SHOWN})" if len(d.missing) > SHOWN else ""
    kind = "partial" if len(d.partial) == len(d.missing) else "all points"
    if d.partial and len(d.partial) != len(d.missing):
        kind = f"{len(d.partial)} partial"
    return f"{base}{SEP}missing {len(d.missing)} ({kind}): {shown}{more}"


def month_counts(days: Sequence[Day]) -> dict[str, tuple[int, int, int]]:
    """Per month ``YYYY-MM``: days with a gap, expected, missing."""
    out: dict[str, list[int]] = {}
    for d in days:
        row = out.setdefault(d.day.strftime("%Y-%m"), [0, 0, 0])
        row[0] += 1 if d.missing else 0
        row[1] += d.expected
        row[2] += len(d.missing)
    return {k: (v[0], v[1], v[2]) for k, v in sorted(out.items())}


def main(argv: list[str] | None = None) -> int:
    cfg = load_settings()
    ap = argparse.ArgumentParser(prog="coverage", description=__doc__.split("\n\n")[0])
    ap.add_argument("--root", default=cfg.lake.root, help="lake root (default: LAKE_ROOT)")
    ap.add_argument("--product", default="all", help="comma-separated keys, or 'all'")
    ap.add_argument("--from", dest="d_from", type=date.fromisoformat, required=True)
    ap.add_argument("--to", dest="d_to", type=date.fromisoformat, required=True)
    ap.add_argument("--point", default="HB_NORTH", help="settlement point for price products")
    ap.add_argument("--only", help="one series or AS type, instead of the default")
    ap.add_argument(
        "--as-of", type=datetime.fromisoformat, help="ISO time with offset (default now)"
    )
    ap.add_argument("--all-days", action="store_true", help="print complete days too")
    ap.add_argument("--repair", action="store_true", help="print the repair windows")
    ap.add_argument("--events", action="store_true", help="only the backfill events, as JSON lines")
    args = ap.parse_args(argv)
    as_of = args.as_of or datetime.now(UTC)
    if as_of.tzinfo is None:
        ap.error("--as-of needs an offset")
    keys = list(cfg.products) if args.product == "all" else args.product.split(",")
    out = sys.stderr if args.events else sys.stdout
    reader = LakeReader(Path(args.root).as_posix() if "://" not in args.root else args.root)
    failed = False
    for key in keys:
        product = cfg.product(key)
        days, stamps = coverage(
            reader, product, args.d_from, args.d_to, as_of=as_of, point=args.point, only=args.only
        )
        for d in days:
            if d.missing or args.all_days:
                print(render_day(d), file=out)
        total = sum(d.expected for d in days)
        gone = sum(len(d.missing) for d in days)
        failed |= gone > 0
        print(f"{key}: expected {total}, missing {gone} in {len(days)} days", file=out)
        for month, (n, exp, miss) in month_counts(days).items():
            print(f"  {month}: {n} days with a gap, {miss} missing of {exp}", file=out)
        if (args.repair or args.events) and product.cadence in ("15min", "5min"):
            gap = [m for d in days for m in d.missing if m not in d.partial]
            windows = repair_windows(gap, stamps, product.interval_minutes)
            for w in windows:
                print(json.dumps(w.event(key)), file=sys.stdout if args.events else out)
                if not args.events:
                    print(f"  repairs {len(w.intervals)}: {SEP.join(map(str, w.intervals))}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
