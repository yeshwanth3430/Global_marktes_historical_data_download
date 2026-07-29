"""Pull historical bars/trades for an option root (or any symbol) from Databento.

    python3 get_historical.py SPXW                          # cost check, 1 session
    python3 get_historical.py SPXW --download
    python3 get_historical.py SPXW --start 2026-07-01 --end 2026-07-29 --download
    python3 get_historical.py SPY --schema trades --download

Option roots resolve through `stype_in="parent"` (SPXW -> SPXW.OPT), which pulls
every strike and expiry under that root.
"""

import argparse
import os

import databento as db
import pandas as pd
from dotenv import load_dotenv

load_dotenv()


def build_params(args):
    symbols = args.symbol
    stype_in = "raw_symbol"

    # An OSI contract ("SPXW  260728C07440000") is already tradable; a bare root is
    # not, and has to expand through the parent type into all its strikes/expiries.
    is_osi = " " in symbols
    if args.dataset == "OPRA.PILLAR" and not is_osi and "." not in symbols:
        symbols, stype_in = f"{symbols}.OPT", "parent"

    return dict(
        dataset=args.dataset,
        schema=args.schema,
        symbols=symbols,
        stype_in=stype_in,
        start=f"{args.start}T00:00",
        end=f"{args.end}T23:59",
    )


def to_frame(store):
    # map_symbols=True resolves instrument_id -> OSI symbol into a `symbol` column.
    return store.to_df(map_symbols=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("symbol")
    parser.add_argument("--dataset", default="OPRA.PILLAR")
    parser.add_argument("--schema", default="CMBP-1")
    parser.add_argument("--start", default="2026-07-28")
    parser.add_argument("--end")
    parser.add_argument("--download", action="store_true")
    args = parser.parse_args()
    args.end = args.end or args.start

    client = db.Historical(os.environ["DATABENTO_API_KEY"])
    params = build_params(args)

    size = client.metadata.get_billable_size(**params)
    cost = client.metadata.get_cost(**params)
    span = args.start if args.start == args.end else f"{args.start}..{args.end}"
    print(f"{params['symbols']} {args.schema} {span}: ${cost:.4f}, {size / 1e6:.1f} MB")

    if not size:
        print("no data in that range")
        return
    if not args.download:
        print("(dry run — pass --download to fetch)")
        return

    stem = f"{args.symbol}_{args.schema}_{args.start}_{args.end}"
    dbn_path = f"{stem}.dbn.zst"

    if os.path.exists(dbn_path):
        print(f"reusing     -> {dbn_path}")
        store = db.DBNStore.from_file(dbn_path)
    else:
        print(f"downloading -> {dbn_path}")
        store = client.timeseries.get_range(**params, path=dbn_path)

    df = to_frame(store)
    print(f"{len(df):,} rows, {df.instrument_id.nunique():,} contracts")

    parquet_path = f"{stem}.parquet"
    df.to_parquet(parquet_path)
    print(f"wrote {parquet_path} ({os.path.getsize(parquet_path) / 1e6:.1f} MB)")

    with pd.option_context("display.width", 200, "display.max_columns", 20):
        print(df.head(10).to_string())


if __name__ == "__main__":
    main()
