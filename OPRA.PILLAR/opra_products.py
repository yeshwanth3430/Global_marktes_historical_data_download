"""What option products exist on OPRA, rolled up from a session's definitions.

    python3 opra_products.py                 # newest stored session, top 40
    python3 opra_products.py --top 100
    python3 opra_products.py SPY QQQ SPXW    # detail on specific roots
    python3 opra_products.py --date 2013-04-01

A "product" is the option root (SPY, SPXW, NDXP...), not the contract. Each root
fans out into thousands of strike/expiry combinations.

Reads the parquet sessions written by OPRA.PILLAR_get_instruments.py.
"""

import argparse
import glob
import os
import sys

import pandas as pd

INDIR = "OPRA_instruments"
OUTPUT = "opra_products.csv"

COLUMNS = ["instrument_class", "underlying", "expiration", "strike_price"]


def load(day=None):
    pattern = f"{day}.parquet" if day else "*.parquet"
    files = sorted(glob.glob(os.path.join(INDIR, pattern)))
    if not files:
        sys.exit(
            f"no {pattern} in {INDIR}/ — run: python3 OPRA.PILLAR_get_instruments.py --limit 1"
        )

    path = files[-1]
    print(f"reading {path}")
    df = pd.read_parquet(path, columns=COLUMNS)

    # Class K rows are underlying references, not tradable options.
    return df[df.instrument_class.isin(["C", "P"])]


def roll_up(df):
    grouped = df.groupby("underlying")
    return pd.DataFrame(
        {
            "contracts": grouped.size(),
            "calls": grouped.instrument_class.apply(lambda s: (s == "C").sum()),
            "puts": grouped.instrument_class.apply(lambda s: (s == "P").sum()),
            "expirations": grouped.expiration.nunique(),
            "first_expiry": grouped.expiration.min(),
            "last_expiry": grouped.expiration.max(),
            "strikes": grouped.strike_price.nunique(),
            "min_strike": grouped.strike_price.min(),
            "max_strike": grouped.strike_price.max(),
        }
    ).sort_values("contracts", ascending=False)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("symbols", nargs="*", help="show detail for these roots only")
    parser.add_argument("--date", help="session to use (default: newest stored)")
    parser.add_argument("--top", type=int, default=40)
    args = parser.parse_args()

    df = load(args.date)
    products = roll_up(df)
    products.to_csv(OUTPUT)

    print(f"\n{len(products):,} option products across {len(df):,} contracts")
    print(f"wrote {OUTPUT}\n")

    if args.symbols:
        print(products.loc[products.index.intersection(args.symbols)].to_string())
        return

    show = products.head(args.top).copy()
    show["first_expiry"] = show.first_expiry.dt.date
    show["last_expiry"] = show.last_expiry.dt.date
    print(show.to_string())


if __name__ == "__main__":
    main()
