"""Backfill NASDAQ-complex 1-second option bars with open interest, resumable.

    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1s.py --dry-run   # price it FIRST
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1s.py             # all roots, resume -> today
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1s.py QQQ         # just one root
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1s.py --status    # what's done, what's left

Layout — one folder per root, day-wise files inside:

    1_sec_options_nasdaq/
      QQQ/   <date>.parquet   second bars + the contract's open_interest
             _manifest.csv    what was fetched, per session
             _oi_daily/       every contract's OI that session, traded or not
      NDX/ NDXP/ NQX/ MNX/ QQQM/  ...

A separate tree from the 1-minute backfill, not a sibling schema inside it. The two
never share a folder: one root's parquet directory has to read as a single dataset,
and 1s and 1m bars carry the same column names at different rtypes, so mixing them
would silently double-count on any read of the folder.

ohlcv-1s is the same trade-derived aggregation as ohlcv-1m over a 60x finer grid.
It is nowhere near 60x the bytes — option bars are sparse and most contracts print
nothing in most seconds — but it is consistently larger. Measured billable size:

    QQQ     3.5 MB -> 61.6 MB     (vs 2.9 -> 24.6 at 1m)
    NDXP    0.2 MB ->  2.4 MB
    NDX     0.2 MB ->  0.1 MB
    NQX/MNX  no data in the 2026 sample

Bar timestamps are the start of the second and only appear where a trade landed, so
a contract's rows are not a regular grid — do not reindex against one without
knowing you want the fill.

See opra_backfill.py for the engine, the batching rationale, and the open-interest
semantics (OI is once per session and reflects the PRIOR close, so at 1s the same
daily value repeats across every second-bar of that contract).
"""

import os

import opra_backfill as engine

if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    engine.run(
        engine.Config(
            schema="ohlcv-1s",
            roots=["QQQ", "NDX", "NDXP", "QQQM", "NQX", "MNX"],
            basedir=os.path.normpath(os.path.join(here, "..", "..", "1_sec_options_nasdaq")),
            api_key_env="DATABENTO_API_KEY_NASDAQ_1S",
            # Narrower than the 1m batch: a batch is held in memory as one frame,
            # and QQQ at 1s is ~2.5x the bytes per session.
            batch=5,
            # Higher floor than the 1m backfill: a single 1s session is a much
            # bigger write, so the disk has to be checked further ahead.
            min_free_gb=20.0,
            script=__file__,
            dead_roots={
                "NQX": "(no data in 2026 sample)",
                "MNX": "(no data in 2026 sample)",
            },
        )
    )
