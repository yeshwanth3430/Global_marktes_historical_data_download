"""Backfill OPRA instrument definitions, one CSV per session, resumable.

    python3 get_instruments.py                    # resume backfill -> today
    python3 get_instruments.py --limit 10         # only 10 sessions this run
    python3 get_instruments.py --every 5          # weekly cadence instead of daily
    python3 get_instruments.py --status           # what's done, what's left
    python3 get_instruments.py --format csv       # uncompressed (9x the disk)

Every session lands in OPRA_instruments/<date>.csv.gz alongside a _manifest.csv
recording what was fetched. A rerun reads the manifest and picks up from the last
completed session, so a crash, a Ctrl-C, or a week's gap all resume correctly.
"""

import argparse
import csv
import gzip
import os
import shutil
import sys
from datetime import date, datetime, timezone

import databento as db
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from databento_dbn import UNDEF_PRICE, UNDEF_TIMESTAMP
from dotenv import load_dotenv

load_dotenv()

DATASET = "OPRA.PILLAR"
HISTORY_START = "2025-02-24"  # first session OPRA definitions exist for

# Anchored to this file, not the cwd. A relative OUTDIR resolves against wherever
# the script happens to be launched from, so the wrong cwd doesn't resume the
# backfill — it silently starts a fresh one, re-downloading (and re-billing) six
# years of definitions into a new folder. Override with --outdir.
_HERE = os.path.dirname(os.path.abspath(__file__))
OUTDIR = os.path.normpath(os.path.join(_HERE, "..", "..", "OPRA_instruments"))
MANIFEST = os.path.join(OUTDIR, "_manifest.csv")
MANIFEST_COLUMNS = ["date", "status", "contracts", "bytes", "fetched_at"]

COLUMNS = [
    "raw_symbol",
    "instrument_id",
    "instrument_class",
    "underlying",
    "asset",
    "exchange",
    "currency",
    "expiration",
    "strike_price",
    "security_type",
]

PRICE_SCALE = 1e-9

# Explicit schema keeps every session file identical, so the folder reads as one
# dataset even though sessions differ in which fields they populate.
ARROW_SCHEMA = pa.schema(
    [
        ("raw_symbol", pa.string()),
        ("instrument_id", pa.uint32()),
        ("instrument_class", pa.string()),
        ("underlying", pa.string()),
        ("asset", pa.string()),
        ("exchange", pa.string()),
        ("currency", pa.string()),
        ("expiration", pa.timestamp("ns", tz="UTC")),
        ("strike_price", pa.float64()),
        ("security_type", pa.string()),
    ]
)

# Bigger row groups compress better (dictionary encoding resets per group), but
# each batch is held in memory — 500k is the knee of that curve.
BATCH_ROWS = 500_000


# ---------------------------------------------------------------- manifest


def load_manifest():
    """Sessions already handled, keyed by date -> status."""
    if not os.path.exists(MANIFEST):
        return {}
    done = {}
    with open(MANIFEST, newline="") as f:
        for row in csv.DictReader(f):
            # Failures stay pending so the next run retries them.
            if row["status"] == "error":
                done.pop(row["date"], None)
            else:
                done[row["date"]] = row["status"]
    return done


def append_manifest(row):
    new = not os.path.exists(MANIFEST)
    with open(MANIFEST, "a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_COLUMNS)
        if new:
            writer.writeheader()
        writer.writerow(row)


def reconcile(done):
    """Trust files on disk over the manifest — a manifest can be lost or truncated."""
    for name in os.listdir(OUTDIR):
        if name.startswith("_") or name.endswith(".part"):
            continue
        day = name.split(".")[0]
        if len(day) == 10 and day not in done:
            done[day] = "recovered"
    return done


# ---------------------------------------------------------------- fetching


def sessions(start, end, every):
    """Weekday sessions in range. Holidays fall out later — they return no data."""
    days = pd.bdate_range(start, end)
    return [d.strftime("%Y-%m-%d") for d in days][::every]


def decode(rec):
    """One DBN definition record -> a plain dict with real values."""
    row = {}
    for col in COLUMNS:
        value = getattr(rec, col, None)
        if isinstance(value, bytes):
            value = value.decode().strip()
        # instrument_class and friends arrive as DBN enums; their str is the code.
        elif value is not None and type(value).__module__ == "databento_dbn":
            value = str(value)
        row[col] = value

    # Sentinels mean "not applicable" for this instrument -> leave blank.
    if row["strike_price"] == UNDEF_PRICE:
        row["strike_price"] = None
    elif row["strike_price"] is not None:
        row["strike_price"] = round(row["strike_price"] * PRICE_SCALE, 6)

    if row["expiration"] == UNDEF_TIMESTAMP:
        row["expiration"] = None
    elif row["expiration"] is not None:
        row["expiration"] = pd.Timestamp(row["expiration"], unit="ns", tz="UTC")

    if isinstance(row["instrument_class"], int):
        row["instrument_class"] = chr(row["instrument_class"])

    return row


def write_parquet(store, path):
    """Write in row-group batches — a 2M-contract session must never be held whole."""
    written = 0
    batch = []
    writer = pq.ParquetWriter(path, ARROW_SCHEMA, compression="zstd")

    def flush():
        nonlocal batch
        if not batch:
            return
        frame = pd.DataFrame(batch, columns=COLUMNS)
        writer.write_table(pa.Table.from_pandas(frame, schema=ARROW_SCHEMA, preserve_index=False))
        batch = []

    try:
        for rec in store:
            batch.append(decode(rec))
            written += 1
            if len(batch) >= BATCH_ROWS:
                flush()
        flush()
    finally:
        writer.close()

    return written


def write_csv(store, path, fmt):
    opener = gzip.open if fmt == "csv.gz" else open
    written = 0

    with opener(path, "wt", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for rec in store:
            writer.writerow(decode(rec))
            written += 1

    return written


def write_rows(store, path, fmt):
    """Stream records to disk. Never buffer — a session is up to 2M contracts."""
    if fmt == "parquet":
        return write_parquet(store, path)
    return write_csv(store, path, fmt)


def fetch_session(client, day, fmt, keep_dbn):
    """Fetch one session. Returns the manifest row."""
    params = dict(
        dataset=DATASET,
        schema="definition",
        symbols="ALL_SYMBOLS",
        start=f"{day}T00:00",
        end=f"{day}T23:59",
    )

    if not client.metadata.get_billable_size(**params):
        return dict(date=day, status="nodata", contracts=0, bytes=0, fetched_at=stamp())

    # Download and convert through temp names, then rename into place. A crash
    # mid-write leaves a .part file, never a truncated CSV the next run trusts.
    final = os.path.join(OUTDIR, f"{day}.{fmt}")
    part = f"{final}.part"
    dbn_path = os.path.join(OUTDIR, f"{day}.dbn.zst")

    try:
        store = client.timeseries.get_range(**params, path=dbn_path)
        count = write_rows(store, part, fmt)
        os.replace(part, final)
    finally:
        if os.path.exists(part):
            os.remove(part)
        if not keep_dbn and os.path.exists(dbn_path):
            os.remove(dbn_path)

    return dict(
        date=day,
        status="ok",
        contracts=count,
        bytes=os.path.getsize(final),
        fetched_at=stamp(),
    )


def stamp():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def free_gb():
    return shutil.disk_usage(OUTDIR).free / 1e9


# ---------------------------------------------------------------- reporting


def show_status(done, todo):
    ok = sum(1 for s in done.values() if s in ("ok", "recovered"))
    nodata = sum(1 for s in done.values() if s == "nodata")
    size = sum(
        os.path.getsize(os.path.join(OUTDIR, n))
        for n in os.listdir(OUTDIR)
        if not n.startswith("_")
    )
    print(f"stored    : {ok:,} sessions, {size / 1e9:.1f} GB")
    print(f"no data   : {nodata:,} sessions (holidays)")
    print(f"remaining : {len(todo):,} sessions")
    print(f"free disk : {free_gb():.1f} GB")
    if ok and todo:
        per = size / ok
        print(f"projected : {per * len(todo) / 1e9:.1f} GB more at {per / 1e6:.0f} MB/session")


def main():
    global OUTDIR, MANIFEST

    parser = argparse.ArgumentParser()
    parser.add_argument("--start", default=HISTORY_START)
    parser.add_argument("--end", default=date.today().isoformat())
    parser.add_argument("--every", type=int, default=1, help="step N sessions")
    parser.add_argument("--limit", type=int, help="max sessions this run")
    parser.add_argument("--format", default="parquet", choices=["parquet", "csv.gz", "csv"])
    parser.add_argument("--keep-dbn", action="store_true")
    parser.add_argument("--min-free-gb", type=float, default=5.0)
    parser.add_argument("--status", action="store_true")
    parser.add_argument("--outdir", default=OUTDIR, help="dataset dir (default: %(default)s)")
    args = parser.parse_args()

    OUTDIR = os.path.abspath(args.outdir)
    MANIFEST = os.path.join(OUTDIR, "_manifest.csv")

    os.makedirs(OUTDIR, exist_ok=True)
    done = reconcile(load_manifest())
    todo = [d for d in sessions(args.start, args.end, args.every) if d not in done]

    # Printed every run: the one number that tells you at a glance whether this is
    # resuming the real dataset or about to start a new one somewhere unexpected.
    print(f"dataset: {OUTDIR} ({len(done):,} sessions on record)")

    if args.status:
        show_status(done, todo)
        return

    if not todo:
        print(f"nothing to do — {len(done):,} sessions already fetched")
        return

    print(f"{len(done):,} done, {len(todo):,} to fetch ({todo[0]} -> {todo[-1]})")
    print(f"free disk: {free_gb():.1f} GB, stopping below {args.min_free_gb} GB\n")

    client = db.Historical(os.environ["DATABENTO_API_KEY"])
    todo = todo[: args.limit] if args.limit else todo

    for i, day in enumerate(todo, 1):
        if free_gb() < args.min_free_gb:
            print(f"\nSTOPPED: {free_gb():.1f} GB free, below --min-free-gb threshold")
            print(f"{i - 1} sessions fetched this run. Free space and rerun to continue.")
            sys.exit(1)

        try:
            row = fetch_session(client, day, args.format, args.keep_dbn)
        except KeyboardInterrupt:
            print(f"\ninterrupted at {day} — rerun to resume from here")
            sys.exit(130)
        except Exception as exc:
            # Log and move on; a bad session shouldn't end a multi-day backfill.
            print(f"[{i}/{len(todo)}] {day}  FAILED: {str(exc)[:70]}")
            append_manifest(
                dict(date=day, status="error", contracts=0, bytes=0, fetched_at=stamp())
            )
            continue

        append_manifest(row)
        if row["status"] == "nodata":
            print(f"[{i}/{len(todo)}] {day}  holiday, skipped")
        else:
            print(
                f"[{i}/{len(todo)}] {day}  {row['contracts']:>9,} defs  "
                f"{row['bytes'] / 1e6:6.1f} MB  ({free_gb():.0f} GB free)"
            )

    print(f"\ndone — {len(todo)} sessions this run")


if __name__ == "__main__":
    main()
