"""Backfill S&P-complex 1-second option bars with open interest, resumable.

    python3 'OPRA.PILLAR_s&p_get_ohlcv_1s.py' --dry-run   # price it FIRST
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1s.py'             # all roots, resume -> today
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1s.py' SPY         # just one root
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1s.py' --status    # what's done, what's left

(Quote the filename — & is a shell control character.)

Layout — one folder per root, day-wise files inside:

    1_sec_options/
      SPY/   <date>.parquet   second bars + the contract's open_interest
             _manifest.csv    what was fetched, per session
             _oi_daily/       every contract's OI that session, traded or not
      SPX/ XSP/ SPXW/  ...

A separate tree from the 1-minute backfill, not a sibling schema inside it. The two
never share a folder: one root's parquet directory has to read as a single dataset,
and 1s and 1m bars carry the same column names at different rtypes, so mixing them
would silently double-count on any read of the folder.

PRICE THIS BEFORE YOU RUN IT. ohlcv-1s is the same trade-derived aggregation as
ohlcv-1m over a 60x finer grid. It is nowhere near 60x the bytes — option bars are
sparse and most contracts print nothing in most seconds — but it is consistently
larger, and SPY is the heaviest root in the set. --dry-run samples four sessions
per root and reports GB and dollars for the whole pending range.

SPY is multi-listed, so its bars arrive ONE PER EXCHANGE: a contract-second appears
once per venue that printed in it, and (ts_event, instrument_id) is NOT unique. Sum
volume across publisher_id for consolidated size. The CBOE-exclusive index roots
(SPX, XSP, SPXW) have one publisher and no such issue.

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
            roots=["SPY", "SPX", "XSP", "SPXW"],
            basedir=os.path.normpath(os.path.join(here, "..", "..", "1_sec_options")),
            api_key_env="DATABENTO_API_KEY_1S",
            # Narrower than the 1m batch: a batch is held in memory as one frame,
            # and SPY at 1s is the largest per-session payload in either tree.
            batch=3,
            # Higher floor than the 1m backfill: a single 1s session is a much
            # bigger write, so the disk has to be checked further ahead.
            min_free_gb=20.0,
            script=__file__,
        )
    )
