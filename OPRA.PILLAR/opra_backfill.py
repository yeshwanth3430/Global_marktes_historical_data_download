"""Shared engine for the OPRA per-session bar backfills.

Not run directly — each backfill is its own thin script that fills in a Config and
calls run(). See OPRA.PILLAR_s&p_get_ohlcv_1m.py and siblings.

The one idea worth knowing: sessions are fetched in BATCHES, not one at a time.
A parent-symbol request spends most of its wall clock resolving thousands of
strikes into instrument ids, and that cost is paid per request no matter how many
days the request spans. Measured on SPX ohlcv-1m: five separate one-day requests
take 68.0s, one five-day request takes 15.0s for byte-identical output — 4.5x.

Output stays one parquet per session regardless: the batch frame is sliced by date
and written per day, so the on-disk layout and the resume granularity are both
still daily. A batch is only a transport detail.
"""

import argparse
import csv
import os
import shutil
import sys
import threading
from concurrent import futures
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

import databento as db
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from databento.common.error import BentoClientError
from dotenv import load_dotenv

DATASET = "OPRA.PILLAR"
HISTORY_START = "2019-01-01"

# stat_type 9 on OPRA is open interest (databento_dbn.StatType.OPEN_INTEREST). The
# statistics schema multiplexes many stat types down one stream, so this filter is
# not optional — without it other types would be mixed into the OI column.
STAT_OPEN_INTEREST = 9

MANIFEST_COLUMNS = [
    "date", "status", "rows", "contracts", "oi_contracts", "bytes", "cost", "fetched_at",
]

# On a market holiday no contract resolves at all, and the API answers a parent
# request with a 422 rather than a zero size. An unresolvable session means "no
# data", not a failure worth retrying next run.
NODATA_ERRORS = ("symbology_invalid_request", "data_not_available")

OI_SCHEMA = pa.schema(
    [
        ("ts_event", pa.timestamp("ns", tz="UTC")),
        ("symbol", pa.string()),
        ("instrument_id", pa.uint32()),
        ("open_interest", pa.int64()),
    ]
)
OI_COLUMNS = [f.name for f in OI_SCHEMA]


def bar_schema():
    """Pinned so every session file shares one schema and each root's folder reads
    as a single parquet dataset. Matches what to_df() returns for the ohlcv schemas
    exactly — nothing dropped, only reordered — plus the joined open_interest."""
    return pa.schema(
        [
            ("ts_event", pa.timestamp("ns", tz="UTC")),
            ("symbol", pa.string()),
            ("instrument_id", pa.uint32()),
            ("open", pa.float64()),
            ("high", pa.float64()),
            ("low", pa.float64()),
            ("close", pa.float64()),
            ("volume", pa.uint64()),
            # Nullable: a contract can trade in a bar yet have no OI record for the
            # session. Null means "not reported", which is not the same as zero OI.
            ("open_interest", pa.int64()),
            ("rtype", pa.uint8()),
            ("publisher_id", pa.uint16()),
        ]
    )


ARROW_SCHEMA = bar_schema()
BAR_COLUMNS = [f.name for f in ARROW_SCHEMA]


@dataclass
class Config:
    """Everything that differs between one backfill script and another."""

    schema: str  # "ohlcv-1m" | "ohlcv-1s"
    roots: list
    basedir: str
    api_key_env: str
    batch: int  # sessions per request
    min_free_gb: float
    script: str = "opra_backfill.py"
    dead_roots: dict = field(default_factory=dict)  # symbol -> why it may be empty


@dataclass
class Root:
    """One option root and the three paths it owns."""

    symbol: str
    bars: str
    oi: str
    manifest: str

    @classmethod
    def under(cls, basedir, symbol):
        bars = os.path.join(basedir, symbol)
        return cls(
            symbol=symbol,
            bars=bars,
            oi=os.path.join(bars, "_oi_daily"),
            manifest=os.path.join(bars, "_manifest.csv"),
        )

    def make_dirs(self):
        os.makedirs(self.bars, exist_ok=True)
        os.makedirs(self.oi, exist_ok=True)


# ---------------------------------------------------------------- manifest


def load_manifest(root):
    """Sessions already handled, keyed by date -> status."""
    if not os.path.exists(root.manifest):
        return {}
    done = {}
    with open(root.manifest, newline="") as f:
        for row in csv.DictReader(f):
            # Failures stay pending so the next run retries them.
            if row["status"] == "error":
                done.pop(row["date"], None)
            else:
                done[row["date"]] = row["status"]
    return done


def append_manifest(root, row):
    new = not os.path.exists(root.manifest)
    with open(root.manifest, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_COLUMNS)
        if new:
            writer.writeheader()
        writer.writerow(row)


def spent_so_far(root):
    """Total billed across every previous run — the budget is cumulative."""
    if not os.path.exists(root.manifest):
        return 0.0
    with open(root.manifest, newline="") as f:
        return sum(float(row.get("cost") or 0) for row in csv.DictReader(f))


def reconcile(root, done):
    """Trust files on disk over the manifest — a manifest can be lost or truncated.

    A session is complete only when BOTH its bars and its OI snapshot landed. The
    two writes are separate os.replace calls, so a kill between them leaves bars
    with no OI — recovering off the bars file alone would skip that day forever and
    leave exactly the hole this function exists to prevent. Days that legitimately
    have no OI at all are held by the manifest, which is consulted first.

    Only finished parquet counts: a hard kill leaves <date>.<schema>.dbn.zst behind,
    and matching on the leading date alone would read that as a completed session.
    """
    if not os.path.isdir(root.bars):
        return done
    for name in os.listdir(root.bars):
        if name.startswith("_") or not name.endswith(".parquet"):
            continue
        day = name[: -len(".parquet")]
        if len(day) != 10 or day in done:
            continue
        if os.path.exists(os.path.join(root.oi, name)):
            done[day] = "recovered"
    return done


# ---------------------------------------------------------------- fetching


def sessions(start, end, every):
    """Weekday sessions in range. Holidays fall out later — they return no data."""
    days = pd.bdate_range(start, end)
    return [d.strftime("%Y-%m-%d") for d in days][::every]


def batches(days, size):
    """Group pending sessions into runs of at most `size`.

    The span is capped as well as the count: `days` has already had completed
    sessions removed, so a naive slice can straddle a months-wide gap and make the
    request re-download everything in between only to throw it away.
    """
    out, run = [], []
    for day in days:
        if run and (len(run) >= size or _span_days(run[0], day) > 2 * size):
            out.append(run)
            run = []
        run.append(day)
    if run:
        out.append(run)
    return out


def _span_days(first, last):
    return (pd.Timestamp(last) - pd.Timestamp(first)).days


def range_params(symbol, start, end, schema):
    return dict(
        dataset=DATASET,
        schema=schema,
        symbols=f"{symbol}.OPT",
        stype_in="parent",
        start=f"{start}T00:00",
        end=f"{end}T23:59",
    )


def billable_size(client, params):
    """Bytes this request would bill, or None if the range has no data at all."""
    try:
        return client.metadata.get_billable_size(**params)
    except BentoClientError as exc:
        if any(key in str(exc) for key in NODATA_ERRORS):
            return None
        raise


def get_frame(client, symbol, start, end, schema, dbn_path):
    """Download one schema over a date range as a DataFrame, or None if no data.

    map_symbols=True resolves instrument_id into the OSI `symbol` column; without
    it the files are only joinable against a definitions snapshot.
    """
    try:
        store = client.timeseries.get_range(
            **range_params(symbol, start, end, schema), path=dbn_path
        )
    except BentoClientError as exc:
        if any(key in str(exc) for key in NODATA_ERRORS):
            return None
        raise
    frame = store.to_df(map_symbols=True).reset_index()
    return None if frame.empty else frame


def open_interest(frame):
    """statistics rows -> the OI record per contract, or None if none in range."""
    oi = frame[frame.stat_type.astype("int64") == STAT_OPEN_INTEREST]
    if oi.empty:
        return None
    # Verified one record per contract per session, but keep the last defensively
    # so a future duplicate becomes the latest value rather than an exception.
    return oi.sort_values("ts_event").drop_duplicates(
        ["session", "instrument_id"], keep="last"
    )


def with_session(frame):
    """Tag each row with its UTC session date, the key every split is done on."""
    frame["session"] = frame.ts_event.dt.strftime("%Y-%m-%d")
    return frame


def write_day(cfg, root, day, bars, oi, keep_dbn):
    """Write one session's two parquet files. Returns the manifest row."""
    final = os.path.join(root.bars, f"{day}.parquet")
    oi_final = os.path.join(root.oi, f"{day}.parquet")
    temps = [f"{final}.part", f"{oi_final}.part"]

    try:
        if oi is None or oi.empty:
            bars = bars.copy()
            bars["open_interest"] = pd.Series([pd.NA] * len(bars), dtype="Int64")
            oi_rows = 0
        else:
            bars = bars.copy()
            bars["open_interest"] = bars.instrument_id.map(
                oi.set_index("instrument_id").quantity
            ).astype("Int64")
            oi_rows = len(oi)

        table = pa.Table.from_pandas(
            bars[BAR_COLUMNS], schema=ARROW_SCHEMA, preserve_index=False
        )

        # OI first, bars second. reconcile() treats a day as done only once both
        # exist, so the bars file has to be the one that lands last — landing it
        # first would mark the session complete for a window in which its OI
        # snapshot does not yet exist.
        if oi_rows:
            snap = oi.rename(columns={"quantity": "open_interest"})
            snap["open_interest"] = snap.open_interest.astype("Int64")
            pq.write_table(
                pa.Table.from_pandas(snap[OI_COLUMNS], schema=OI_SCHEMA, preserve_index=False),
                temps[1],
                compression="zstd",
            )
            os.replace(temps[1], oi_final)

        pq.write_table(table, temps[0], compression="zstd")
        os.replace(temps[0], final)
    finally:
        for path in temps:
            if os.path.exists(path):
                os.remove(path)

    written = os.path.getsize(final) + (os.path.getsize(oi_final) if oi_rows else 0)
    return dict(
        date=day,
        status="ok",
        rows=table.num_rows,
        contracts=int(bars.instrument_id.nunique()),
        oi_contracts=oi_rows,
        bytes=written,
        cost=0,
        fetched_at=stamp(),
    )


def nodata_row(day):
    return dict(
        date=day, status="nodata", rows=0, contracts=0, oi_contracts=0,
        bytes=0, cost=0, fetched_at=stamp(),
    )


def fetch_batch(client, cfg, root, days, keep_dbn):
    """Fetch a run of sessions in two requests, then split by day.

    Deliberately no get_billable_size/get_cost pre-flight: those cost ~8s and ~4s
    against a multi-thousand-symbol parent expansion, against a download that is
    the dominant term — a pre-flight is pure overhead on numbers we already know.
    A holiday is detected from get_range's own 422 instead.
    """
    start, end = days[0], days[-1]
    tag = f"{start}_{end}"
    dbns = [
        os.path.join(root.bars, f"{tag}.{s}.dbn.zst")
        for s in (cfg.schema, "statistics")
    ]

    try:
        bars = get_frame(client, root.symbol, start, end, cfg.schema, dbns[0])
        if bars is None:
            return [nodata_row(d) for d in days]
        bars = with_session(bars)

        stats = get_frame(client, root.symbol, start, end, "statistics", dbns[1])
        oi_all = None if stats is None else open_interest(with_session(stats))

        by_day = dict(tuple(bars.groupby("session")))
        oi_by_day = {} if oi_all is None else dict(tuple(oi_all.groupby("session")))

        rows = []
        for day in days:
            frame = by_day.get(day)
            if frame is None or frame.empty:
                rows.append(nodata_row(day))
                continue
            rows.append(
                write_day(cfg, root, day, frame, oi_by_day.get(day), keep_dbn)
            )
        return rows
    finally:
        if not keep_dbn:
            for path in dbns:
                if os.path.exists(path):
                    os.remove(path)


def stamp():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def api_key(cfg):
    for name in (cfg.api_key_env, "DATABENTO_API_KEY"):
        if os.environ.get(name):
            return os.environ[name], name
    sys.exit(f"no API key: set {cfg.api_key_env} or DATABENTO_API_KEY in .env")


def mask(key):
    return f"{key[:6]}...{key[-4:]}" if len(key) > 12 else "set"


def free_gb(path):
    while not os.path.isdir(path):
        path = os.path.dirname(path) or "/"
    return shutil.disk_usage(path).free / 1e9


def available_start(client, cfg):
    """First session both schemas exist for — clamping beats a run of 422s."""
    rng = client.metadata.get_dataset_range(dataset=DATASET)
    per_schema = rng.get("schema", {})
    return max(
        (per_schema.get(s, {}).get("start") or rng["start"])[:10]
        for s in (cfg.schema, "statistics")
    )


def folder_bytes(path):
    if not os.path.isdir(path):
        return 0
    return sum(
        os.path.getsize(os.path.join(path, n))
        for n in os.listdir(path)
        if not n.startswith("_") and os.path.isfile(os.path.join(path, n))
    )


# ---------------------------------------------------------------- reporting


def estimate(client, cfg, root, todo, samples=4):
    """Price a root off a spread sample — a metadata call per session is too slow."""
    step = max(1, len(todo) // samples)
    picks = todo[::step][:samples]

    size = cost = 0.0
    trading = 0
    for day in picks:
        billable = billable_size(client, range_params(root.symbol, day, day, cfg.schema))
        if not billable:
            continue
        stat = billable_size(client, range_params(root.symbol, day, day, "statistics")) or 0
        size += billable + stat
        for schema in (cfg.schema, "statistics"):
            cost += client.metadata.get_cost(**range_params(root.symbol, day, day, schema))
        trading += 1

    if not trading:
        note = cfg.dead_roots.get(root.symbol, "")
        print(f"  {root.symbol:5} no data in any sampled session  {note}")
        return 0.0, 0.0

    live = len(todo) * trading / len(picks)
    gb = size / trading * live / 1e9
    dollars = cost / trading * live
    print(
        f"  {root.symbol:5} {live:6.0f} sessions  {size / trading / 1e6:7.1f} MB/session  "
        f"{gb:7.1f} GB raw  ${dollars:8.2f}"
    )
    return gb, dollars


def show_status(cfg, roots, args):
    total_files = total_bytes = total_cost = 0
    print(f"{'root':6} {'stored':>8} {'holidays':>9} {'left':>7} {'size':>9} {'billed':>9}")
    for root in roots:
        if not os.path.isdir(root.bars):
            print(f"{root.symbol:6} {'-':>8} {'-':>9} {'-':>7} {'-':>9} {'-':>9}")
            continue
        done = reconcile(root, load_manifest(root))
        todo = [d for d in sessions(args.start, args.end, args.every) if d not in done]
        ok = sum(1 for s in done.values() if s in ("ok", "recovered"))
        nodata = sum(1 for s in done.values() if s == "nodata")
        size = folder_bytes(root.bars) + folder_bytes(root.oi)
        cost = spent_so_far(root)
        total_files += ok
        total_bytes += size
        total_cost += cost
        print(
            f"{root.symbol:6} {ok:8,} {nodata:9,} {len(todo):7,} "
            f"{size / 1e9:8.2f}G {cost:8.2f}$"
        )
    print(
        f"{'total':6} {total_files:8,} {'':>9} {'':>7} "
        f"{total_bytes / 1e9:8.2f}G {total_cost:8.2f}$"
    )
    print(f"free disk: {free_gb(cfg.basedir):.1f} GB")


# ---------------------------------------------------------------- driver


def run_root(client, cfg, root, todo, args, halt):
    """Fetch every pending session for one root. Returns sessions handled."""
    lock = threading.Lock()
    counter = {"n": 0}
    groups = batches(todo, args.batch)

    def report(rows):
        with lock:
            for row in rows:
                counter["n"] += 1
                append_manifest(root, row)
            done = counter["n"]
            last = rows[-1]
            skipped = sum(1 for r in rows if r["status"] == "nodata")
            got = len(rows) - skipped
            mb = sum(r["bytes"] for r in rows) / 1e6
            print(
                f"  {root.symbol:5} [{done}/{len(todo)}] {rows[0]['date']}..{last['date']}  "
                f"{got} sessions {mb:6.1f} MB" + (f"  ({skipped} holiday)" if skipped else "")
            )

    def fail(days, error):
        with lock:
            counter["n"] += len(days)
            print(f"  {root.symbol:5} {days[0]}..{days[-1]}  FAILED: {error[:60]}")
            for day in days:
                append_manifest(
                    root,
                    dict(
                        date=day, status="error", rows=0, contracts=0, oi_contracts=0,
                        bytes=0, cost=0, fetched_at=stamp(),
                    ),
                )

    # The guards live in the worker, not the submit loop: submitting thousands of
    # futures drains in milliseconds, so a check out there would only ever run at
    # startup and could never stop a run that fills the disk hours later.
    def work(days):
        if halt["reason"]:
            return
        if free_gb(root.bars) < args.min_free_gb:
            halt["reason"] = f"{free_gb(root.bars):.1f} GB free, below --min-free-gb"
            return
        try:
            report(fetch_batch(client, cfg, root, days, args.keep_dbn))
        except Exception as exc:
            # One bad batch shouldn't end a multi-year backfill. Retry the days
            # singly so a single poisoned session doesn't cost the whole group.
            if len(days) > 1:
                for day in days:
                    try:
                        report(fetch_batch(client, cfg, root, [day], args.keep_dbn))
                    except Exception as inner:
                        fail([day], str(inner))
            else:
                fail(days, str(exc))

    with futures.ThreadPoolExecutor(max_workers=args.workers) as pool:
        try:
            futures.wait([pool.submit(work, g) for g in groups])
        except KeyboardInterrupt:
            print("\ninterrupted — rerun to resume from where the manifests left off")
            pool.shutdown(wait=False, cancel_futures=True)
            sys.exit(130)

    return counter["n"]


def build_parser(cfg):
    parser = argparse.ArgumentParser(prog=cfg.script)
    parser.add_argument("symbols", nargs="*", default=[],
                        help=f"roots (default: {' '.join(cfg.roots)})")
    parser.add_argument("--start", default=HISTORY_START)
    parser.add_argument("--end", default=date.today().isoformat())
    parser.add_argument("--every", type=int, default=1, help="step N sessions")
    parser.add_argument("--limit", type=int, help="max sessions per root this run")
    parser.add_argument("--keep-dbn", action="store_true")
    parser.add_argument("--min-free-gb", type=float, default=cfg.min_free_gb)
    parser.add_argument("--workers", type=int, default=8, help="batches in parallel")
    parser.add_argument("--batch", type=int, default=cfg.batch,
                        help="sessions per request (1 disables batching)")
    parser.add_argument("--dry-run", action="store_true", help="price the range, fetch nothing")
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--basedir", default=cfg.basedir, help="output tree")
    return parser


def run(cfg):
    load_dotenv(os.path.join(os.path.dirname(os.path.abspath(cfg.script)), ".env"))
    load_dotenv()

    args = build_parser(cfg).parse_args()
    basedir = os.path.abspath(args.basedir)
    wanted = [s.upper() for s in args.symbols] or cfg.roots
    roots = [Root.under(basedir, s) for s in wanted]

    os.makedirs(basedir, exist_ok=True)
    print(f"tree  : {basedir}")
    print(f"schema: {cfg.schema}")
    print(f"roots : {', '.join(wanted)}")

    if args.status:
        print()
        show_status(cfg, roots, args)
        return

    key, key_name = api_key(cfg)
    print(f"key   : {key_name} ({mask(key)})\n")
    client = db.Historical(key)
    earliest = available_start(client, cfg)

    pending = {}
    for root in roots:
        root.make_dirs()
        done = reconcile(root, load_manifest(root))
        todo = [d for d in sessions(args.start, args.end, args.every) if d not in done]
        if args.start < earliest:
            todo = [d for d in todo if d >= earliest]
        pending[root.symbol] = todo[: args.limit] if args.limit else todo

    if args.start < earliest:
        print(f"note: data starts {earliest} on {DATASET}, clamped from {args.start}\n")

    if not any(pending.values()):
        print("nothing to do — every root is already complete for this range")
        return

    if args.dry_run:
        print("pricing a sample per root:")
        gb = dollars = 0.0
        for root in roots:
            if pending[root.symbol]:
                g, d = estimate(client, cfg, root, pending[root.symbol])
                gb += g
                dollars += d
        print(f"\n  total {gb:.1f} GB raw DBN, ${dollars:.2f}")
        print("  (parquet lands several times smaller; rerun without --dry-run)")
        return

    for root in roots:
        note = cfg.dead_roots.get(root.symbol, "")
        print(f"{root.symbol:6} {len(pending[root.symbol]):>6,} sessions pending  {note}")
    print(
        f"\nfree disk: {free_gb(basedir):.1f} GB, {args.workers} workers, "
        f"batch {args.batch} sessions/request\n"
    )

    # Roots run one after another rather than all at once: the worker pool already
    # saturates the API, and a serial order means an interruption leaves earlier
    # roots complete instead of all of them half-done.
    halt = {"reason": None}
    for root in roots:
        todo = pending[root.symbol]
        if not todo or halt["reason"]:
            continue
        print(f"--- {root.symbol} ({len(todo):,} sessions) ---")
        handled = run_root(client, cfg, root, todo, args, halt)
        print(f"--- {root.symbol} done: {handled:,} sessions ---\n")

    if halt["reason"]:
        print(f"STOPPED: {halt['reason']}")
        print("Resolve and rerun; every root resumes from its own manifest.")
        sys.exit(1)

    print("done — all roots complete for this range")
