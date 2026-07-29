# Global markets historical data download

Tooling for pulling historical market data from [Databento](https://databento.com),
organised one folder per venue.

| Folder | Venue | Coverage |
| --- | --- | --- |
| [`OPRA.PILLAR/`](OPRA.PILLAR/) | OPRA | US equity options, consolidated across all 18 exchanges. Since 2013-04-01. |

Each folder is self-contained: its own README, `requirements.txt`, and scripts.
Start with the venue README for setup and usage.

## Adding a venue

Databento exposes 47 datasets across 11 segments. Candidates to add alongside OPRA:

| Dataset | Venue | History from |
| --- | --- | --- |
| `GLBX.MDP3` | CME futures + options on futures | 2010-06-06 |
| `EQUS.SUMMARY` | US equities, consolidated | 2024-07-01 |
| `XNAS.ITCH` | Nasdaq TotalView-ITCH | 2018-05-01 |
| `XEUR.EOBI` | Eurex | 2025-03-10 |
| `IFEU.IMPACT` | ICE Europe Commodities | 2018-12-23 |

## Credentials

Every venue folder reads `DATABENTO_API_KEY` from a local `.env`. Those files are
gitignored repo-wide — copy `.env.example` and fill in your own key from
<https://databento.com/portal/keys>.

## Data output

All market data output (`*.parquet`, `*.csv`, `*.dbn.zst`, and per-venue data
folders) is gitignored. It's large, regenerable from the API, and subject to
Databento's licensing terms.
