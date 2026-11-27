# Kalshi's published trade reports, and what they revealed

## The source

Kalshi publishes every trade on the exchange, daily, in a public and anonymous
S3 bucket:

```
https://kalshi-public-docs.s3.amazonaws.com/reporting/trade_data_<YYYY-MM-DD>.json
https://kalshi-public-docs.s3.amazonaws.com/reporting/market_data_<YYYY-MM-DD>.json
```

1,978 trade files and 2,157 market files, 2021-06-28 to the present. No key, no
account, no rate limit encountered at 8 concurrent streams.

| file | one row per | carries |
|---|---|---|
| `trade_data` | trade | `ticker_name`, `create_ts`, `contracts_traded`, `price` |
| `market_data` | market-day | `daily_volume`, `block_volume`, `open_interest`, `high`, `low`, `status` |

Two format details, both of which broke a first attempt:

- **`create_ts` is New York local time WITH DST** -- the 2024-10-31 file reads
  `-04:00`, the 2024-11-05 file `-05:00`. A fixed `-05:00` assumption stayed
  self-consistent (it was applied to both sides, so trade counts were
  unaffected) but mislabelled every summer day by an hour. The US rule is now
  computed directly in `ny_offset_seconds`, with tests either side of both
  2024 transitions.
- **The JSON is compact through mid-2025 and PRETTY-PRINTED after.** A pattern
  assuming one space after the colon, and a writer caching the matched bytes
  verbatim, produced cache lines that were a bare `{`. Both fixed and tested.

## Finding 1: the trading API omits trades

`notes/completeness_audit.md` concluded that if `/historical/trades` itself
omitted trades, "no check available here would reveal it, because Kalshi
exposes no second source". **That was wrong on both counts.**

For `PRES-2024-DJT` on 2024-10-31:

| | trades | contracts |
|---|---|---|
| `/historical/trades`, re-walked today (`min_ts`/`max_ts` honoured) | 9,509 | 10,604,350 |
| our tape, collected from that endpoint | **9,509** | **10,604,350** |
| published `trade_data_2024-10-31.json` | **10,816** | **11,477,949** |
| published `market_data_2024-10-31.json` `daily_volume` | — | **11,477,949** |

Two independently published Kalshi files agree with each other **exactly** and
disagree with the API. Our collection was faithful to the endpoint; the
endpoint is short. No re-walk of that endpoint could ever show this, which is
exactly what the earlier audit did.

The gap hits **every market we hold on that one date and no other date through
2025** -- an exchange-side reporting gap on 2024-10-31, not anything about our
fetch. Total recovered: **4,245 trades** across 16 events.

## Finding 2: the reports have a one-hour hole on each autumn DST day

Five events had the opposite problem -- trades in our API tape that the reports
do not list, all on **2025-11-02**:

| event | trades only we had |
|---|---|
| `mamdani-nyc-mayor` | 201 |
| `best-ai-model-2025` | 15 |
| `texas-d-senate-primary` | 9 |
| `game-of-the-year-2025` | 2 |
| `us-recession-2025` | 1 |

Every one falls in a single hour: 23:00-24:00 EST on 2025-11-02. The autumn
DST day is 25 hours long and Kalshi's report covers 24 from midnight EDT,
so the final local hour is dropped. The spring-forward day shows no such
effect.

**So neither source is a superset of the other, and the correct tape is the
union.** `build-kalshi-report` produces exactly that: report rows first, plus
any API row the reports do not list, kept rather than discarded -- a trade only
one source has is a finding, not noise.

## What it does to the numbers

2024-10-31 falls inside the matched window of the core election events:

| event | trades added | Net before | Net after | delta |
|---|---|---|---|---|
| `presidential-2024` | 1,307 | 3,049,167.70 | 3,085,248.76 | **+36,081.06** |
| `presidential-2024-v2` | 1,307 | 3,049,252.66 | 3,085,333.43 | **+36,080.77** |
| `presidential-2024-harris` | 1,006 | 2,758,285.17 | 2,791,340.46 | **+33,055.30** |
| `popvote-2024` | 103 | 490,525.99 | 491,265.87 | +739.88 |
| `popvote-2024-v2` | 103 | 490,149.97 | 490,889.95 | +739.99 |
| `pennsylvania-2024` | 93 | 81,788.68 | 81,852.13 | +63.45 |
| `michigan-2024` | 51 | 67,015.93 | 67,041.22 | +25.29 |
| `georgia-2024` | 50 | 47,690.84 | 47,705.15 | +14.31 |
| `arizona-senate-2024` | 21 | 63,141.06 | 63,142.42 | +1.36 |
| `nevada-2024` | 44 | 52,035.55 | 52,035.86 | +0.31 |
| `virginia-2024` | 32 | 34,895.69 | 34,895.84 | +0.15 |

**+$69,981 across distinct market pairs** (the table's +$106,802 double-counts
`presidential-2024`/`-v2` and `popvote-2024`/`-v2`, which are the same market
pair collected twice). Eight further events gained trades but no Net change --
their added trades found no new cross-venue partner.

`presidential-2024` and `presidential-2024-v2` hold the same Kalshi data
against two independently collected Polymarket tapes, and their deltas agree to
**30 cents in $36,081** -- a cross-source check on the repair itself.

## Method

`arb.py verify-kalshi-report` streams each day's report once, keeps only rows
for our tickers with a single compiled regex, and caches them gzipped. One pass
serves every event, a re-run is free, and 100 GB streamed reduces to a 9 MB
cache. Then it compares, per event:

1. **daily volume** per report-day,
2. the multiset of **(timestamp, contracts)**,
3. the multiset of **(timestamp, contracts, price)**.

Level 3 is reported separately so a price-rounding difference cannot look like
a missing trade.

**The date range comes from the market, not from the tape.** Days run from the
market's own `open_time` to `close_time`, backfilled into each `event.json` by
`scripts/add_kalshi_windows.py`. A range derived from the tape being checked
could never reveal a tape missing whole days at either end. (`/historical/markets`
silently **ignores** a `?ticker=` filter and returns unrelated markets -- the
same failure mode as Gamma's singular `condition_id` -- so the only working
path is `?series_ticker=` plus a client-side match.)

`arb.py build-kalshi-report` then writes the tape. A report row matching an API
row on (timestamp, contracts, price) **inherits that row's real `trade_id`,
outcome and side**; only genuinely new rows get a synthetic
`report:<ticker>:<ts>:<n>` id. Since the merge sorts on (timestamp, id), this
keeps existing trades in their existing order, so any change in a Net is
attributable to the added trades alone.

### Three guards against a job that stops early looking like one that passed

1. The tape is written **only if every day of the market's lifetime is
   cached**. Nine events correctly refused to build until the 2026 tier was
   fetched, rather than silently omitting months.
2. The cache records **which tickers it was extracted for**
   (`cache/kalshi_reporting/_tickers.json`). `POPVOTE-24-D` was never in the
   pattern, so the builder first read its silence as "this market never
   traded" and wrote an empty tape. It now reports `TICKER NOT IN CACHE`.
3. That manifest is written as an **intersection, never a union**. Days are
   cached by whatever pattern was current when they were fetched, so unioning
   a newly added ticker in would claim coverage the cache does not have.

## Cost, and why it is tiered

| year | `trade_data` mean/day | all days we need |
|---|---|---|
| ≤2024 | 2.6 MB | **0.8 GB** |
| 2025 | 50 MB | 18.4 GB |
| 2026 | 588 MB | 80.4 GB |

`--tier 2024` verifies every core election event for 0.8 GB; the expensive
tiers are opt-in. Throughput measured at 10-11 MB/s, which is the local
connection, not the bucket. The bucket serves no gzip encoding
(`Accept-Encoding: gzip` is ignored) and the files are not sorted by ticker, so
HTTP Range requests cannot narrow a scan -- each day must be streamed whole.

`scripts/kalshi_market_data_scan.py` sweeps the much smaller `market_data`
files over the cheap pre-2025 era (0.23 GB for all of 2021-2023, 1.1 GB for
2024). That is what rules out trading days BEFORE a tape begins -- the one
failure a newest-first endpoint walk can never detect. Result: **36/36 markets
had no trading at all before 2024**, and in 2024 the only shortfall is
2024-10-31, independently confirming Finding 1 from a different file.

## Limits

- Taker side is not published. It costs nothing here: `arbitrage.match`
  derives `kalshi_side`/`poly_side` from the two venues' **prices**, and the
  tape's own side field is only echoed into `matched_trades` as a label.
- `TIKTOKBAN-25APR30` and `RECSSNBER-25` are absent from **both** market
  endpoints, live and historical, so they have no published window. Their day
  range is tape-derived plus 14 days either side -- a weaker bound -- and the
  output flags them `[tape-derived window]`.
- `POPVOTE-24-D` (`popvote-2024-biden`, `popvote-2024-kamala`) is not covered
  by the current cache. Those two events are deliberate bounded slices with no
  Kalshi leg, so nothing depends on it; covering it means re-extracting the
  cache.
