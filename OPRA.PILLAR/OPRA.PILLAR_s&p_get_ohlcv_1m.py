"""Backfill S&P-complex 1-minute option bars with open interest, resumable.

    python3 'OPRA.PILLAR_s&p_get_ohlcv_1m.py' --dry-run   # price the range
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1m.py'             # all roots, resume -> today
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1m.py' SPY         # just one root
    python3 'OPRA.PILLAR_s&p_get_ohlcv_1m.py' --status    # what's done, what's left

(Quote the filename — & is a shell control character.)

Layout — one folder per root, day-wise files inside:

    1_min_options/
      SPY/   <date>.parquet   minute bars + the contract's open_interest
             _manifest.csv    what was fetched, per session
             _oi_daily/       every contract's OI that session, traded or not
      SPX/ XSP/ SPXW/  ...

Roots differ enormously in weight — measured billable size for one 2019 session
and one 2026 session:

    SPY     8.6 MB -> 91.7 MB     multi-listed across ~18 exchanges
    SPXW    2.6 MB -> 27.6 MB     CBOE only
    XSP     0.3 MB -> 18.7 MB     CBOE only
    SPX     0.7 MB -> 11.1 MB     CBOE only

SPY is multi-listed, so its bars arrive ONE PER EXCHANGE: a contract-minute
appears once per venue that printed in it, and (ts_event, instrument_id) is NOT
unique — 66% of SPY rows share a key with another row. Sum volume across
publisher_id for consolidated size; reading a single row undercounts. The three
CBOE-exclusive index roots have one publisher and no such issue.

SPX is the AM-settled monthly root, SPXW the PM-settled weeklies, XSP the
1/10-size mini — separate roots on OPRA, not interchangeable.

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
            roots=["SPY", "SPX", "XSP", "SPXW"],
            basedir=os.path.normpath(os.path.join(here, "..", "..", "1_min_options")),
            api_key_env="DATABENTO_API_KEY_1M",
            # SPY sessions are the heavy ones here; 5 keeps a batch frame modest
            # while still amortising the symbology resolution across the request.
            batch=5,
            min_free_gb=5.0,
            script=__file__,
        )
    )
