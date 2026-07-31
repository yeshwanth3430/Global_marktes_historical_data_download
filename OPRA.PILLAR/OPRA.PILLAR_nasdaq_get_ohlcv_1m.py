"""Backfill NASDAQ-complex 1-minute option bars with open interest, resumable.

    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1m.py --dry-run   # price it first
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1m.py             # all roots, resume -> today
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1m.py QQQ         # just one root
    python3 OPRA.PILLAR_nasdaq_get_ohlcv_1m.py --status    # what's done, what's left

Layout — one folder per root, day-wise files inside:

    1_min_options_nasdaq/
      QQQ/   <date>.parquet   minute bars + the contract's open_interest
             _manifest.csv    what was fetched, per session
             _oi_daily/       every contract's OI that session, traded or not
      NDX/ NDXP/ NQX/ MNX/ QQQM/  ...

A separate tree from the S&P backfills. Each root resumes independently off its
own manifest, so interrupting one root never costs the others their progress.

The roots are not equally alive. Measured billable size for one 2019 session and
one 2026 session:

    QQQ     2.9 MB -> 24.6 MB      the only heavy one
    NDXP    0.1 MB ->  1.7 MB
    NDX     0.1 MB ->  0.1 MB
    QQQM     new-ish, see --dry-run
    NQX     0.0 MB -> no data      expect mostly empty sessions
    MNX     0.0 MB -> no data      expect mostly empty sessions

NQX and MNX are kept in the default set because they were asked for, but they will
log long runs of "holiday, skipped" — that is the data being absent, not a fault.

See opra_backfill.py for the engine, the batching rationale, and the open-interest
semantics (OI is once per session and reflects the PRIOR close).
"""

import os

import opra_backfill as engine

if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    engine.run(
        engine.Config(
            schema="ohlcv-1m",
            roots=["QQQ", "NDX", "NDXP", "QQQM", "NQX", "MNX"],
            basedir=os.path.normpath(os.path.join(here, "..", "..", "1_min_options_nasdaq")),
            api_key_env="DATABENTO_API_KEY_NASDAQ_1M",
            # These roots are light, so a wide batch stays well inside memory while
            # amortising the symbology resolution that dominates a parent request.
            batch=10,
            min_free_gb=5.0,
            script=__file__,
            dead_roots={
                "NQX": "(no data in 2026 sample)",
                "MNX": "(no data in 2026 sample)",
            },
        )
    )
