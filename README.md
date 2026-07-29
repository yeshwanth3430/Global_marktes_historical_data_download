# OPRA.PILLAR historical data download

Tools for pulling US equity options data from [Databento](https://databento.com)'s
`OPRA.PILLAR` dataset — the consolidated feed across all 18 US options exchanges.

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env        # then paste your key into .env
```

Get a key at <https://databento.com/portal/keys>.

## Scripts

### `OPRA.PILLAR_get_instruments.py` — instrument backfill

Downloads the full instrument universe for every session from 2013-04-01 to today,
one parquet file per session in `OPRA_instruments/`.

```bash
python3 OPRA.PILLAR_get_instruments.py            # resume backfill -> today
python3 OPRA.PILLAR_get_instruments.py --status   # progress + disk projection
python3 OPRA.PILLAR_get_instruments.py --limit 50 # only 50 sessions this run
python3 OPRA.PILLAR_get_instruments.py --every 5  # weekly cadence instead of daily
```

**Resumable.** Every session is logged to `OPRA_instruments/_manifest.csv`. A rerun
reads the manifest and continues from the last completed session, so a crash, a
Ctrl-C, or a week's gap all pick up correctly. Files are written to a `.part` name
and renamed into place, so an interrupted write never leaves a truncated file that
the next run would trust. Failed sessions stay pending and are retried.

**Disk guard.** Stops cleanly when free space drops below `--min-free-gb`
(default 5) rather than filling the volume. Full daily backfill is ~3,478 sessions,
roughly 30 GB and ~19 hours.

### `opra_products.py` — what products exist

Rolls a session's definitions up by option root.

```bash
python3 opra_products.py              # top 40 roots by contract count
python3 opra_products.py SPY SPXW     # detail on specific roots
```

### `get_historical.py` — market data

```bash
python3 get_historical.py SPXW                     # cost check only
python3 get_historical.py SPXW --download          # 1-second bars, one session
python3 get_historical.py SPX --schema trades --download
python3 get_historical.py SPXW --start 2026-07-01 --end 2026-07-29 --download
```

Option roots resolve through `stype_in="parent"` (`SPXW` -> `SPXW.OPT`), which
expands to every strike and expiry under the root. Pass a full OSI symbol
(`"SPXW  260728C07440000"`) to scope to one contract.

Every run prints cost and size from the metadata API before transferring anything;
`--download` is required to actually fetch.

## Sizing

OPRA is the highest-bandwidth market data feed in existence. One session of SPX
options, same strikes and expiries throughout:

| Schema | Records | Size |
| --- | --- | --- |
| `ohlcv-1s` | 15,396 | 0.9 MB |
| `trades` | 20,783 | 1.0 MB |
| `tcbbo` | — | 1.7 MB |
| `cmbp-1` | 977,425,483 | **78 GB** |

`cmbp-1` at root level is not a "download and see" schema — scope it to specific
contracts or a short time window. `tcbbo` gives the consolidated BBO at each trade
and covers most analysis needs at 1/45,000th the size.

## History depth

`OPRA.PILLAR` starts **2013-04-01**, but depth varies by schema:

| Schema | From |
| --- | --- |
| `trades`, `ohlcv-*`, `cbbo-1m`, `definition`, `statistics` | 2013-04-01 |
| `cmbp-1`, `tcbbo` | 2023-03-28 |
| `status` | 2024-07-17 |
| `cbbo-1s` | 2025-02-20 |

`cbbo-1m` is the only quote-based schema reaching back to 2013.

## Storage format

Sessions are stored as parquet + zstd. Measured against the alternatives on one
518,369-row session:

| Format | Size | Write | Read |
| --- | --- | --- | --- |
| csv (plain) | 43.0 MB | 1.19s | 0.51s |
| csv.gz | 4.1 MB | 4.01s | 0.53s |
| **parquet zstd** | **3.8 MB** | **0.15s** | **0.02s** |
| feather lz4 | 23.0 MB | 0.03s | 0.01s |

Feather is marginally faster to read but 6x the disk — untenable across 3,478
sessions. Parquet is the only format where the full backfill fits in ~30 GB.

## Note on data files

`OPRA_instruments/` and all `.parquet` / `.csv` / `.dbn.zst` output is gitignored.
It's large, regenerable from the API, and subject to Databento's licensing terms.
