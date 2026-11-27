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
- **`price` is an integer cent, TRUNCATED.** The API carries the true sub-cent
  price on markets that trade fractional contracts, so API `0.959` publishes
  as `95`, and `0.906` and `0.908` both publish as `90`. See "A bug this
  found in my own tool" below.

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

The gap hits **every market we hold on 2024-10-31**, plus one later day found
once the 2026 tier was fetched: `texas-r-senate-primary` on **2026-03-09**, 14
trades / 252 contracts, corroborated again by that day's `market_data`
`daily_volume`. So the omission is not a one-off date -- it is a property of
the endpoint that happens to be rare. Total recovered: **4,259 trades** across
17 events.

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
| `texas-r-senate-primary` | 14 | 51,648.89 | 51,650.55 | +1.65 |

**+$69,983 across distinct market pairs** (the table's +$106,803 double-counts
`presidential-2024`/`-v2` and `popvote-2024`/`-v2`, which are the same market
pair collected twice). Eight further events gained trades but no Net change --
their added trades found no new cross-venue partner.

Every one of the **38** events now computes on a report-sourced tape. The nine
that correctly refused to build until the 2026 tier was fetched then came back
**8/9 identical to the published reports** on both (timestamp, contracts) and
daily volume; the ninth is `texas-r-senate-primary` above. For the two events
whose tapes were inflated by the price bug, the rebuilt Net is **unchanged to
the cent**, which is the check that the fix recombined the same rows rather
than inventing any.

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

### A bug this found in my own tool

The first build keyed a report row to an API row on **(timestamp, contracts,
rounded cents)**. On three 2026 markets that produced a perfectly symmetric
result -- `fed-chair-confirmed-warsh` 1,694 rows "only in the reports" and
1,694 "only in the API", `hungary-pm-magyar` 575/575 -- which is the signature
of a key that does not match, not of data that disagrees. Each row was then
written **twice**, inflating that tape from 3,627 trades to 5,321.

The verifier's level-2/level-3 split is what named the cause immediately:
level 2 (timestamp, contracts) showed **zero** one-sided rows where level 3
(adding price) showed thousands. So it was price alone, and the reports
truncate where the API does not.

The key is now **(timestamp, contracts)**, with price only choosing which row
inside a bucket -- exact cents first, then the report's own truncation, then
a price-blind fallback that is counted and printed rather than hidden. Across
all 38 events the fallback count is **zero**: every published row was located
at an exact or truncated cent. A matched row keeps the API's finer price,
which is the better of the two.

This is the second time a comparison designed to catch an external defect
caught an internal one instead, and both times the diagnostic that mattered
was having **more than one level of agreement** to look at.

### The builder checks its own output

`build-kalshi-report` re-reads each CSV it just wrote and compares it, as a
multiset on (timestamp, contracts), against every published report row plus
every API row the reports do not list. Comparing the in-memory row list to the
structures it was built from would be a tautology; re-reading off disk is not,
and catches a field-name mismatch, `DictWriter` dropping a column, a quoting
or encoding fault, or a short write. All **38** tapes pass.

The check is itself tested by tampering with the writer -- it must report
failure for a lost row and for a duplicated one, and success otherwise. A
check that cannot fail is decoration.

### Three guards against a job that stops early looking like one that passed

1. The tape is written **only if every day of the market's lifetime is
   cached**. Nine events correctly refused to build until the 2026 tier was
   fetched, rather than silently omitting months.
2. The cache records **which tickers it was extracted for**
   (`cache/kalshi_reporting/_tickers.json`). `POPVOTE-24-D` was never in the
   pattern, so the builder first read its silence as "this market never
   traded" and wrote an empty tape. It now reports `TICKER NOT IN CACHE`.
3. That manifest is recorded **per day**, and coverage is asked of a market's
   **own days**. Days are cached by whatever pattern was current when they
   were fetched, so coverage is a property of the day. A single global set can
   only ever answer with the intersection over every day on disk, which hides
   a ticker even for the days it *was* extracted for -- and the only fix would
   be re-streaming the expensive tiers. Per day, one market's window can be
   topped up alone. A day with no manifest entry covers nothing, so silence
   can never read as coverage.

## Cost, and why it is tiered

| year | `trade_data` mean/day | all days we need |
|---|---|---|
| ≤2024 | 2.6 MB | **0.8 GB** |
| 2025 | 50 MB | 18.4 GB |
| 2026 | 588 MB | 80.4 GB |

The 2026 tier has since been fetched in full: **146 days, 80.38 GB measured**,
at 12.4 MB/s, which matches the estimate. 776 days are now cached in total,
and the whole cache is **9 MB**.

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
- `POPVOTE-24-D` is now covered. It was the thing the per-day manifest was
  built for: its market window (2024-10-07..2025-01-06) is 92 days, so those
  92 were re-streamed with it in the pattern for about 0.5 GB instead of
  re-extracting the 100 GB cache. The re-extraction was then checked against
  the files it replaced -- all 92 days reproduce the other 34 tickers as an
  exact multiset, so the top-up added data without disturbing any.

  What it establishes: Kalshi's first `POPVOTE-24-D` trade is
  **2024-10-07 08:22:48 EDT**, 42,839 trades through 2025-01-05. The
  `popvote-2024-biden` / `-kamala` slices end **2024-09-01**, five weeks
  earlier. Their notes asserted "there is NO Kalshi data in this window"; that
  is now measured. Both events were run end to end against the full
  report-sourced Kalshi leg and returned **zero matches, Net 0.00** -- the two
  legs provably do not overlap, which is why `arb.py reliability` grades them
  `NO OVERLAP` rather than cautioning that their basis is unmeasured.
