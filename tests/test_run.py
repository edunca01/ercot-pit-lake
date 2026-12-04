"""The ingest loop against an in-memory document source: raw, curated, watermark, manifest."""

from __future__ import annotations

import io
import zipfile
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from ercot_lake.contract import manifest_key
from ercot_lake.timeutil import utc_to_ct
from ingest.config import LakeConfig, Product, Settings
from ingest.ercot_api import DocumentNotReadyError
from ingest.lake import Lake
from ingest.run import Doc, Run, Window, resolve_window, run_product
from ingest.state import LocalStateStore, Watermark
from ingest.transforms import SchemaDriftError

T0 = datetime(2026, 9, 4, 16, 2, 1, tzinfo=UTC)  # 11:02:01 CDT
CSV_HEADER = (
    "DeliveryDate,DeliveryHour,DeliveryInterval,SettlementPointName,SettlementPointType,"
    "SettlementPointPrice,DSTFlag\n"
)

Env = tuple[Product, Lake, LocalStateStore]


def posting(posted_at: datetime, rows: str, *, name: str = "SPPHLZNP6905") -> bytes:
    """An ERCOT posting zip: one CSV named with the posting time in CT, as ERCOT names it."""
    ct = utc_to_ct(posted_at)
    fname = f"cdr.00012301.0000000000000000.{ct:%Y%m%d}.{ct:%H%M%S}.{name}.csv"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(fname, CSV_HEADER + rows)
    return buf.getvalue()


def doc(posted_at: datetime, rows: str, *, name: str = "SPPHLZNP6905") -> Doc:
    blob = posting(posted_at, rows, name=name)
    return Doc(posted_at=posted_at, name=name, load=lambda: blob)


@pytest.fixture
def env(tmp_path: Path, cfg: Settings) -> Env:
    lake = Lake(LakeConfig(root=str(tmp_path / "lake")))
    return cfg.product("np6-905-cd"), lake, LocalStateStore(tmp_path / "state")


def run(env: Env, docs: list[Doc] | Iterator[Doc], window: Window, **kw: object) -> object:
    product, lake, state = env
    return run_product(
        Run(product=product, lake=lake, state=state, docs=docs, window=window, **kw)  # type: ignore[arg-type]
    )


def test_resolve_window_uses_lookback_then_watermark(cfg: Settings) -> None:
    p = cfg.product("np6-905-cd")
    w = resolve_window(p, Watermark(product=p.key), now=T0, explicit=None)
    assert w == Window(T0 - timedelta(hours=p.initial_lookback_hours), T0)
    resumed = Watermark(product=p.key, last_posted_at=T0 - timedelta(minutes=15))
    assert resolve_window(p, resumed, now=T0, explicit=None).post_from == (
        resumed.last_posted_at - timedelta(minutes=p.lookback_min)
    )
    assert p.lookback_min == 60
    explicit = Window(T0 - timedelta(days=1), T0)
    assert resolve_window(p, Watermark(product=p.key), now=T0, explicit=explicit) == explicit


def test_happy_path_writes_raw_curated_watermark_manifest(env: Env) -> None:
    product, lake, state = env
    docs = [
        doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n09/04/2026,11,4,LZ_HOUSTON,LZ,31.0,N\n"),
        doc(T0 + timedelta(minutes=15), "09/04/2026,12,1,HB_NORTH,HU,32.0,N\n"),
    ]
    s = run(env, docs, Window(T0 - timedelta(hours=1), T0 + timedelta(hours=1)))

    assert (s.status, s.docs, s.rows_written) == ("ok", 2, 3)  # type: ignore[attr-defined]
    assert s.partitions == {"2026-09-04"}  # type: ignore[attr-defined]
    assert s.last_posted_at == docs[1].posted_at  # type: ignore[attr-defined]
    assert s.latest_interval_start == datetime(2026, 9, 4, 16, 0, tzinfo=UTC)  # type: ignore[attr-defined]

    assert lake.list_keys("raw/np6-905-cd") == [
        "raw/np6-905-cd/date=2026-09-04/posted=20260904T160201Z.zip",
        "raw/np6-905-cd/date=2026-09-04/posted=20260904T161701Z.zip",
    ]
    parts = lake.list_keys("curated/np6-905-cd")
    assert parts == [
        "curated/np6-905-cd/date=2026-09-04/part-20260904T160201Z.parquet",
        "curated/np6-905-cd/date=2026-09-04/part-20260904T161701Z.parquet",
    ]
    t = pq.read_table(Path(lake.root) / parts[0])
    assert t.num_rows == 2
    assert set(t.column("posted_at").to_pylist()) == {T0}

    wm = state.get(product.key)
    assert (wm.last_status, wm.last_posted_at) == ("ok", docs[1].posted_at)

    m = lake.read_json(manifest_key(product.key))
    assert (m["docs"], m["rows_written"], m["schema_version"]) == (2, 3, 1)
    assert m["last_posted_at"] == docs[1].posted_at.isoformat()
    assert "lake_root" not in m  # the manifest never names the bucket


def test_doc_spanning_midnight_splits_partitions(env: Env) -> None:
    _, lake, _ = env
    posted = datetime(2026, 9, 5, 5, 2, 1, tzinfo=UTC)  # 00:02 CDT Sep 5
    rows = "09/04/2026,24,4,HB_NORTH,HU,30.0,N\n09/05/2026,1,1,HB_NORTH,HU,31.0,N\n"
    s = run(env, [doc(posted, rows)], Window(posted - timedelta(hours=1), posted))
    assert s.partitions == {"2026-09-04", "2026-09-05"}  # type: ignore[attr-defined]
    assert "raw/np6-905-cd/date=2026-09-05/" in lake.list_keys("raw")[0]


def test_failure_keeps_watermark_at_last_good_doc_and_the_next_run_resumes(env: Env) -> None:
    product, lake, state = env
    good = doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n")
    second = doc(T0 + timedelta(minutes=15), "09/04/2026,12,1,HB_NORTH,HU,32.0,N\n")

    def boom() -> bytes:
        msg = "download failed"
        raise RuntimeError(msg)

    bad = Doc(posted_at=second.posted_at, name="bad", load=boom)
    window = Window(T0 - timedelta(hours=1), T0 + timedelta(hours=1))
    with pytest.raises(RuntimeError, match="download failed"):
        run(env, [good, bad], window)

    wm = state.get(product.key)
    assert (wm.last_status, wm.last_error) == ("error", "RuntimeError: download failed")
    assert wm.last_posted_at == T0  # past the good doc, not the bad one
    assert not lake.exists(manifest_key(product.key))  # no manifest on failure

    # The next scheduled run lists from the lookback and picks up exactly the missing doc: the
    # good one is behind the watermark and already in the lake.
    listing = [good, second]
    resumed = resolve_window(product, wm, now=T0 + timedelta(hours=1), explicit=None)
    todo = [d for d in listing if resumed.post_from < d.posted_at <= resumed.post_to]
    s = run(env, todo, resumed, skip_present_behind_watermark=True)
    assert (s.docs, s.status) == (1, "ok")  # type: ignore[attr-defined]
    assert state.get(product.key).last_posted_at == second.posted_at
    assert len(lake.list_keys("curated/np6-905-cd")) == 2


def test_schema_drift_fails_the_run_after_raw_lands(env: Env) -> None:
    _, lake, _ = env
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("cdr.1.0.20260904.110201.X.csv", "DeliveryDate,Renamed\n09/04/2026,1\n")
    blob = buf.getvalue()
    drift = Doc(posted_at=T0, name="drift", load=lambda: blob)
    with pytest.raises(SchemaDriftError):
        run(env, [drift], Window(T0 - timedelta(hours=1), T0))
    # raw landed before the transform failed: nothing is lost, a fix can replay it
    assert lake.list_keys("raw/np6-905-cd") == [
        "raw/np6-905-cd/date=2026-09-04/posted=20260904T160201Z.zip"
    ]
    assert lake.list_keys("curated") == []


def test_rerun_is_idempotent(env: Env) -> None:
    product, lake, state = env
    d = doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n")
    for _ in range(2):
        run(env, [d], Window(T0 - timedelta(hours=1), T0), update_watermark=False)
    assert len(lake.list_keys("raw")) == 1
    assert len(lake.list_keys("curated")) == 1
    assert state.get(product.key).last_posted_at is None  # backfill leaves the watermark alone


def test_a_run_with_nothing_new_keeps_the_previous_manifest_data(env: Env) -> None:
    product, lake, state = env
    run(env, [doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n")], Window(T0 - timedelta(hours=1), T0))
    s = run(env, iter(()), Window(T0, T0 + timedelta(minutes=15)))
    assert s.docs == 0  # type: ignore[attr-defined]
    m = lake.read_json(manifest_key(product.key))
    assert (m["docs"], m["rows_written"]) == (0, 0)
    assert m["last_posted_at"] == T0.isoformat()  # carried forward
    assert m["partitions"] == ["2026-09-04"]
    assert state.get(product.key).last_status == "ok"


def test_a_listed_but_not_ready_doc_defers_without_error(env: Env) -> None:
    """A listed-but-undownloadable doc ends the run cleanly: status ok, watermark at the last
    good doc, later docs untouched (no holes under the watermark)."""
    product, _, state = env

    def not_ready() -> bytes:
        msg = "listed but not downloadable yet (400)"
        raise DocumentNotReadyError(msg)

    good = doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n")
    pending = Doc(posted_at=T0 + timedelta(minutes=15), name="pending", load=not_ready)
    later_blob = posting(T0 + timedelta(minutes=30), "09/04/2026,11,6,HB_NORTH,HU,32.0,N\n")
    calls = {"later": 0}

    def later_load() -> bytes:
        calls["later"] += 1
        return later_blob

    later = Doc(posted_at=T0 + timedelta(minutes=30), name="later", load=later_load)
    s = run(env, [good, pending, later], Window(T0 - timedelta(hours=1), T0 + timedelta(hours=1)))
    assert (s.status, s.error, s.docs, s.deferred) == ("ok", None, 1, "pending")  # type: ignore[attr-defined]
    assert calls["later"] == 0
    wm = state.get(product.key)
    assert (wm.last_status, wm.last_posted_at) == ("ok", T0)


def test_backfill_leaves_the_manifest_alone(env: Env) -> None:
    """Freshness reads the manifest. A backfill of months-old postings must not replace it,
    or last_posted_at jumps back months and the product looks stale."""
    product, lake, _ = env
    run(env, [doc(T0, "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n")], Window(T0 - timedelta(hours=1), T0))
    before = lake.read_json(manifest_key(product.key))
    old = doc(T0 - timedelta(days=200), "02/16/2026,11,4,HB_NORTH,HU,20.0,N\n")
    window = Window(T0 - timedelta(days=201), T0 - timedelta(days=199))
    run(env, [old], window, update_watermark=False)
    after = lake.read_json(manifest_key(product.key))
    assert after["last_posted_at"] == before["last_posted_at"] == T0.isoformat()
    assert lake.list_keys("curated/np6-905-cd/date=2026-02-16")  # the data itself did land


def test_a_second_pass_posting_on_the_fall_back_night_keeps_its_own_keys(env: Env) -> None:
    """01:30:20 happens twice on 2026-11-01 and the zip's filename says only "01:30:20". The
    listed time (already resolved in posting order) decides, so the second pass gets its own
    raw and curated keys instead of overwriting the first pass's."""
    _, lake, _ = env
    first = datetime(2026, 11, 1, 6, 30, 20, tzinfo=UTC)  # 01:30:20 CDT
    second = first + timedelta(hours=1)  # 01:30:20 CST
    docs = [
        doc(first, "11/01/2026,2,2,HB_NORTH,HU,30.0,N\n"),
        doc(second, "11/01/2026,2,2,HB_NORTH,HU,31.0,Y\n"),
    ]
    run(env, docs, Window(first - timedelta(minutes=1), second))
    assert lake.list_keys("raw/np6-905-cd") == [
        "raw/np6-905-cd/date=2026-11-01/posted=20261101T063020Z.zip",
        "raw/np6-905-cd/date=2026-11-01/posted=20261101T073020Z.zip",
    ]
    parts = lake.list_keys("curated/np6-905-cd")
    assert [p.rsplit("/", 1)[1] for p in parts] == [
        "part-20261101T063020Z.parquet",
        "part-20261101T073020Z.parquet",
    ]
    t = pq.read_table(Path(lake.root) / parts[1])
    assert t.column("posted_at").to_pylist() == [second]
    assert t.column("dst_flag").to_pylist() == [True]


def test_a_posting_that_repeats_a_business_key_fails_loudly(env: Env) -> None:
    """Two prices for one interval and point in one posting: which one was "known" is
    undefined, so the run fails (after raw has landed) instead of guessing."""
    _, lake, _ = env
    rows = "09/04/2026,11,4,HB_NORTH,HU,30.0,N\n09/04/2026,11,4,HB_NORTH,HU,31.0,N\n"
    with pytest.raises(SchemaDriftError, match="1 business keys repeat"):
        run(env, [doc(T0, rows)], Window(T0 - timedelta(hours=1), T0))
    assert lake.list_keys("raw/np6-905-cd")
    assert lake.list_keys("curated") == []


def test_the_same_point_under_two_types_is_not_a_repeat(env: Env) -> None:
    rows = "09/04/2026,11,4,LZ_HOUSTON,LZ,30.0,N\n09/04/2026,11,4,LZ_HOUSTON,LZEW,30.5,N\n"
    assert run(env, [doc(T0, rows)], Window(T0 - timedelta(hours=1), T0)).rows_written == 2  # type: ignore[attr-defined]


# -- a posting listed only after a later-stamped one was ingested ------------------------------


class _Ercot:
    """What the archive lists at each moment: a posting is visible from its ``visible_at``.
    Mirrors the client's filter (``post_from < posted_at <= post_to``, oldest first)."""

    def __init__(self) -> None:
        self.docs: list[tuple[datetime, Doc]] = []  # (visible_at, doc)
        self.downloads: list[datetime] = []

    def add(self, posted_at: datetime, visible_at: datetime, rows: str) -> None:
        base = doc(posted_at, rows)

        def load(p: datetime = posted_at, b: Doc = base) -> bytes:
            self.downloads.append(p)
            return b.load()

        self.docs.append((visible_at, Doc(posted_at, base.name, load)))

    def listing(self, window: Window, now: datetime) -> list[Doc]:
        return sorted(
            (d for seen, d in self.docs if seen <= now and window.post_from < d.posted_at),
            key=lambda d: d.posted_at,
        )


class _CountingLake(Lake):
    lists = 0

    def list_keys(self, prefix: str) -> list[str]:
        type(self).lists += 1
        return super().list_keys(prefix)


def _scheduled(env: Env, ercot: _Ercot, now: datetime) -> object:
    product, lake, state = env
    window = resolve_window(product, state.get(product.key), now=now, explicit=None)
    return run_product(
        Run(
            product,
            lake,
            state,
            ercot.listing(window, now),
            Window(window.post_from, now),
            skip_present_behind_watermark=True,
        )
    )


def _late_env(env: Env) -> tuple[Env, _Ercot, list[datetime]]:
    product, lake, state = env
    counting = _CountingLake(LakeConfig(root=lake.root))
    posts = [T0 + timedelta(minutes=15 * i) for i in range(3)]
    ercot = _Ercot()
    for i, p in enumerate(posts):
        # the second posting becomes listable only after the third was ingested
        seen = posts[2] + timedelta(minutes=6) if i == 1 else p + timedelta(minutes=1)
        ercot.add(p, seen, f"09/04/2026,{11 + (i + 3) // 4},{(i + 3) % 4 + 1},HB_NORTH,HU,1.0,N\n")
    return (product, counting, state), ercot, posts


def test_a_posting_listed_late_is_ingested_once_with_a_warning(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    e, ercot, posts = _late_env(env)
    product, lake, state = e
    _scheduled(e, ercot, posts[0] + timedelta(minutes=3))
    s2 = _scheduled(e, ercot, posts[2] + timedelta(minutes=3))  # takes 3rd; 2nd not yet listed
    assert s2.docs == 1 and s2.late_docs == 0  # type: ignore[attr-defined]
    assert state.get(product.key).last_posted_at == posts[2]
    manifest_before = lake.read_json(manifest_key(product.key))

    with caplog.at_level("WARNING", logger="ingest.run"):
        s3 = _scheduled(e, ercot, posts[2] + timedelta(minutes=7))  # now listed, behind
    assert (s3.docs, s3.late_docs, s3.status) == (1, 1, "ok")  # type: ignore[attr-defined]
    assert s3.last_posted_at is None  # type: ignore[attr-defined]
    line = next(r.getMessage() for r in caplog.records if "late document" in r.getMessage())
    assert posts[1].isoformat() in line and "min late" in line and product.key in line

    # the watermark and the manifest's newest posting did not move backwards
    assert state.get(product.key).last_posted_at == posts[2]
    manifest = lake.read_json(manifest_key(product.key))
    assert manifest["last_posted_at"] == manifest_before["last_posted_at"] == posts[2].isoformat()
    assert manifest["late_docs"] == 1
    keys = lake.list_keys("curated/np6-905-cd")
    assert len(keys) == 3 and len(set(keys)) == 3
    t = pq.read_table(
        Path(lake.root) / "curated/np6-905-cd/date=2026-09-04/part-20260904T161701Z.parquet"
    )
    assert t.column("posted_at").to_pylist() == [posts[1]]  # ERCOT's stamp, our own ingested_at
    assert t.column("ingested_at").to_pylist()[0] > posts[1]

    # further runs: nothing is fetched again, nothing duplicated
    ercot.downloads.clear()
    for minute in (8, 9, 10):
        s = _scheduled(e, ercot, posts[2] + timedelta(minutes=minute))
        assert (s.docs, s.late_docs) == (0, 0)  # type: ignore[attr-defined]
    assert ercot.downloads == []
    assert lake.list_keys("curated/np6-905-cd") == keys


def test_a_document_already_in_the_lake_is_not_fetched_again(env: Env) -> None:
    e, ercot, posts = _late_env(env)
    _scheduled(e, ercot, posts[0] + timedelta(minutes=3))
    _scheduled(e, ercot, posts[2] + timedelta(minutes=3))
    ercot.downloads.clear()
    # run again with the first two postings (one behind the watermark, present) in the listing
    s = _scheduled(e, ercot, posts[2] + timedelta(minutes=4))
    assert s.docs == 0  # type: ignore[attr-defined]
    assert ercot.downloads == []


def test_an_idle_scheduled_run_makes_one_lake_listing(env: Env) -> None:
    e, ercot, posts = _late_env(env)
    _scheduled(e, ercot, posts[2] + timedelta(minutes=3))
    _CountingLake.lists = 0
    _scheduled(e, ercot, posts[2] + timedelta(minutes=4))
    assert _CountingLake.lists == 1  # one LIST of the day's raw prefix, no per-document call


def test_a_late_document_that_is_not_downloadable_yet_does_not_hold_back_newer_ones(
    env: Env,
) -> None:
    product, _, state = env
    first, mid, last = T0, T0 + timedelta(minutes=15), T0 + timedelta(minutes=30)
    ok = [doc(first, "09/04/2026,11,4,HB_NORTH,HU,1.0,N\n")]
    s = run(env, ok, Window(first - timedelta(hours=1), first))
    assert s.docs == 1  # type: ignore[attr-defined]

    def not_ready() -> bytes:
        msg = "listed but not downloadable yet"
        raise DocumentNotReadyError(msg)

    docs = [
        Doc(mid, "late", not_ready),
        doc(last, "09/04/2026,12,1,HB_NORTH,HU,2.0,N\n"),
    ]
    s2 = run(env, docs, Window(first, last), skip_present_behind_watermark=False)
    assert s2.deferred == "late" and s2.docs == 0  # type: ignore[attr-defined]  # ahead: defers

    state.put(Watermark(product=product.key, last_posted_at=last))
    docs = [
        Doc(mid, "late", not_ready),
        doc(last + timedelta(minutes=15), "09/04/2026,12,2,HB_NORTH,HU,3.0,N\n"),
    ]
    s3 = run(
        env, docs, Window(first, last + timedelta(minutes=15)), skip_present_behind_watermark=True
    )
    assert s3.deferred is None and s3.docs == 1 and s3.late_docs == 0  # type: ignore[attr-defined]


def test_watermark_never_moves_back_on_an_explicit_older_window(env: Env) -> None:
    product, _, state = env
    new = T0 + timedelta(minutes=30)
    run(env, [doc(new, "09/04/2026,12,1,HB_NORTH,HU,2.0,N\n")], Window(T0, new))
    run(
        env,
        [doc(T0 + timedelta(minutes=15), "09/04/2026,11,4,HB_NORTH,HU,1.0,N\n")],
        Window(T0, new),
    )
    assert state.get(product.key).last_posted_at == new


# -- a late document that fails ------------------------------------------------------------------


def _raw_keys(lake: Lake) -> list[str]:
    return lake.list_keys("raw/np6-905-cd")


def _to_the_late_one(e: Env, ercot: _Ercot, posts: list[datetime]) -> None:
    _scheduled(e, ercot, posts[0] + timedelta(minutes=3))
    _scheduled(e, ercot, posts[2] + timedelta(minutes=3))  # the second is not listed yet


def test_a_late_document_whose_curated_write_fails_is_retried_by_the_next_run(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    e, ercot, posts = _late_env(env)
    product, lake, state = e
    _to_the_late_one(e, ercot, posts)
    raw_before = _raw_keys(lake)

    real, calls = lake.write_table, []

    def flaky(key: str, table: object) -> None:
        calls.append(key)
        if len(calls) == 1:
            msg = "curated write failed"
            raise OSError(msg)
        real(key, table)  # type: ignore[arg-type]

    monkeypatch.setattr(lake, "write_table", flaky)
    s = _scheduled(e, ercot, posts[2] + timedelta(minutes=7))
    assert (s.docs, s.late_docs, s.late_failed, s.status) == (0, 0, 1, "ok")  # type: ignore[attr-defined]
    assert _raw_keys(lake) == raw_before  # the failed attempt left no raw object behind

    s = _scheduled(e, ercot, posts[2] + timedelta(minutes=8))
    assert (s.docs, s.late_docs, s.late_failed) == (1, 1, 0)  # type: ignore[attr-defined]
    assert len(_raw_keys(lake)) == len(raw_before) + 1
    assert len(lake.list_keys("curated/np6-905-cd")) == 3
    assert state.get(product.key).last_posted_at == posts[2]


def test_a_late_document_that_cannot_be_downloaded_does_not_stop_a_newer_one(env: Env) -> None:
    e, ercot, posts = _late_env(env)
    product, lake, state = e
    _to_the_late_one(e, ercot, posts)

    def broken() -> bytes:
        msg = "boom"
        raise RuntimeError(msg)

    ercot.docs = [
        (seen, Doc(d.posted_at, d.name, broken)) if d.posted_at == posts[1] else (seen, d)
        for seen, d in ercot.docs
    ]
    newer = posts[2] + timedelta(minutes=15)
    ercot.add(newer, posts[2] + timedelta(minutes=16), "09/04/2026,12,4,HB_NORTH,HU,1.0,N\n")
    s = _scheduled(e, ercot, newer + timedelta(minutes=3))
    assert (s.docs, s.late_failed, s.status) == (1, 1, "ok")  # type: ignore[attr-defined]
    assert s.last_posted_at == newer  # type: ignore[attr-defined]
    assert state.get(product.key).last_posted_at == newer
    assert lake.read_json(manifest_key(product.key))["last_posted_at"] == newer.isoformat()


def test_a_late_document_that_always_fails_logs_an_error_each_run_and_the_manifest_stays_fresh(
    env: Env, caplog: pytest.LogCaptureFixture
) -> None:
    e, ercot, posts = _late_env(env)
    product, lake, _ = e
    _to_the_late_one(e, ercot, posts)

    def broken() -> bytes:
        msg = "boom"
        raise RuntimeError(msg)

    ercot.docs = [
        (seen, Doc(d.posted_at, d.name, broken)) if d.posted_at == posts[1] else (seen, d)
        for seen, d in ercot.docs
    ]
    for minute in (7, 8):
        caplog.clear()
        with caplog.at_level("ERROR", logger="ingest.run"):
            s = _scheduled(e, ercot, posts[2] + timedelta(minutes=minute))
        assert s.late_failed == 1  # type: ignore[attr-defined]
        msg = next(r.getMessage() for r in caplog.records if r.levelname == "ERROR")
        assert product.key in msg and posts[1].isoformat() in msg and "boom" in msg
        manifest = lake.read_json(manifest_key(product.key))
        assert manifest["late_failed"] == 1
        assert manifest["started_at"] == s.started_at.isoformat()  # type: ignore[attr-defined]
