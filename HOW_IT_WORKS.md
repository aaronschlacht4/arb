# How it works

*A walkthrough of the whole system: what it collects, where each number comes
from, and how the pieces fit. If you want the evidence that the numbers are
right rather than the mechanism that produces them, read
[`ACCURACY.md`](ACCURACY.md) instead.*

---

## 1. The question the project answers

Kalshi and Polymarket both list contracts on the same real-world events —
"will Trump win the presidency", "will Mamdani win the NYC mayoral race". Each
sells a YES and a NO that settle to exactly $1 between them, so a YES price of
0.71 on one venue and 0.68 on the other is, on paper, a risk-free 3¢.

This repo collects **every trade on both venues for 36 such markets**, aligns
them on one timeline, and runs a matcher that executes every such gap it can
find. The output is a per-event **Net**: how much mispricing existed and was in
principle capturable.

**It is an upper bound, not realised P&L.** The single biggest reason is in
§7 and in `docs/arbitrage_matching_methodology.md`; read one of them before
quoting a figure.

Scale, as of 2026-12-01:

| | |
|---|---|
| markets | 36 (in 38 event directories — two markets are collected twice) |
| Kalshi trades | 1,072,719 |
| Polymarket on-chain fill logs held | 7,874,175 across 37 tapes |
| raw + clean data on disk | 9.1 GB |
| Net, SOLID-graded events | $7,626,260.00 |

---

## 2. Everything is an event directory

There is no database and no global state. One market pair is one directory:

```
events/<slug>/
  event.json    market ids, exchange, window, resolution, notes   [versioned]
  raw/          verbatim API/chain records, never modified         [gitignored]
  clean/        trade-level CSVs, one shared cross-venue schema    [gitignored]
  results/      arb pairs, matched trades, results.txt, charts     [versioned]
  reference/    the reference run's outputs, to compare against    [versioned]
```

`event.json` is the only thing a stage is configured by: the Kalshi ticker, the
Polymarket condition id and token ids, which exchange contract the market
trades on, the matching window, and the `start_ts`/`end_ts` that bound every
computation. `src/arbpipe/eventlib.py` owns **every** path and every source
preference, so no stage invents a filename and no two stages can disagree about
where a tape lives.

`raw/` and `clean/` are gitignored because they are large and fully
regenerable; `results/` and `event.json` are versioned, so the repo always
carries the numbers and the configuration that produced them.

---

## 3. One entry point

`arb.py` is the only thing you run. It puts `src/` on `sys.path`, so nothing
needs installing first.

```bash
# collect and compute a brand-new market pair, end to end
python arb.py run \
  --kalshi KXMAYORNYCPARTY-25-D \
  --poly   https://polymarket.com/event/nyc-mayor/will-zohran-mamdani-win-the-2025-nyc-mayoral-election

python arb.py run <slug>      # re-run a known event
python arb.py run --all       # every event
python arb.py                 # list every stage
```

A stage whose output already exists is skipped, so a re-run is cheap and an
interrupted run resumes. `--force` re-runs the derived stages but never
re-downloads or deletes raw data.

| stage | module | does |
|---|---|---|
| `resolve` | `arbpipe.resolve` | market ids → `events/<slug>/event.json` |
| `fetch-kalshi` | `arbpipe.fetch.kalshi` | Kalshi historical trades → `raw/` |
| `fetch-poly` | `arbpipe.fetch.polymarket_dataapi` | Polymarket Data API v2 trades → `raw/` |
| `fetch-poly-rpc` | `arbpipe.fetch.polymarket_rpc` | **chain** `OrderFilled` logs → `raw/` |
| `build-kalshi-report` | `arbpipe.clean.kalshi_reporting` | Kalshi clean tape from the **published reports** |
| `clean-*` | `arbpipe.clean.*` | raw → `clean/*.csv`, one shared schema |
| `validate` | `arbpipe.verify.validate` | reconcile both tapes against independent counters |
| `verify-kalshi-report` | `arbpipe.verify.kalshi_reporting` | our Kalshi tape vs Kalshi's published reports |
| `verify-poly-onchain` | `arbpipe.verify.polymarket_onchain` | a Polymarket tape vs the chain |
| `merge` | `arbpipe.arbitrage.merge` | clean tapes → the sorted-for-arb CSVs |
| `match` | `arbpipe.arbitrage.match` | → `arbitrage_final.csv`, `matched_trades.csv` |
| `summary` | `arbpipe.arbitrage.summary` | per-venue P&L → `results.txt` |
| `charts` | `arbpipe.report.charts` | `charts.html` + 3 PNGs |
| `reliability` | `arbpipe.report.reliability` | per-event grade: how established each Net is |
| `sync` | `arbpipe.report.sync` | cross-venue lead-lag timing (diagnostic) |

Both fetchers **checkpoint after every page**, and on resume prime a dedupe set
from the tail of the existing tape — a process killed mid-page leaves rows on
disk that no checkpoint knows about, and without that the resumed run writes
every one of them twice.

---

## 4. Where the Kalshi numbers come from

Not from the trading API — or rather, not from it alone.

`/historical/trades` **omits trades**. On 2024-10-31 it serves 9,509 trades for
`PRES-2024-DJT`; Kalshi's own published `trade_data_2024-10-31.json` carries
10,816, and that count is corroborated to the contract by a second published
file (`market_data`'s `daily_volume`). Our tapes matched the endpoint exactly,
so the collection was faithful — the endpoint is short.

So the source of record is `kalshi-public-docs.s3.amazonaws.com/reporting/`,
and `build-kalshi-report` builds the clean tape from it. All 36 markets now
have a report-built tape, and `eventlib` prefers it over the API tape wherever
one exists.

**Neither source is a superset**, which is why the tape is a *union* rather
than a replacement. The published reports drop the final local hour of each
autumn DST day — the day is 25 hours long and the report covers 24 from
midnight EDT — which cost 201 trades on `mamdani-nyc-mayor` on 2025-11-02. The
builder therefore takes report rows first, then adds any API row the reports do
not list. A trade only one source has is a finding, not noise.

Details, cost and the bug this found in the builder itself:
`notes/kalshi_published_reports.md`.

---

## 5. Where the Polymarket numbers come from

Three sources exist, in increasing order of authority:

| source | what it is | status |
|---|---|---|
| Goldsky orderbook subgraph | an index over the chain, maker-fill granularity | **retired** by Polymarket's V2 migration (2026-11-04); kept only so pre-migration tapes reproduce |
| Data API v2 (`data-api.polymarket.com/v2/trades`) | the venue's own API, taker-aggregate granularity | the default; no key needed |
| Polygon `OrderFilled` logs | **the settlement record itself** | ground truth; needs an archive RPC endpoint |

The third is the point. There is no Polymarket equivalent of Kalshi's published
reports (seven candidate URLs were probed; none exists) — but Polymarket does
not need one, because its trades settle on chain. The CTF-Exchange
`OrderFilled` logs *are* the settlement, not an index built over it, and they
are the only source carrying a true `logIndex`, which fixes consumption order
**within a single second**.

`eventlib.poly_clean_csv()` picks the source per event, and the order is
deliberate: a chain tape first, **unless the verification ledger explicitly
refutes it**, then the Data API, then the subgraph. Existence of a file is not
evidence that it is any good — §6.6.

---

## 6. The on-chain sweep

This is the largest piece of engineering in the repo, and it exists to turn
"check this one market against the chain" into "check every market against the
chain in one pass, overnight, unattended, and prove afterwards that it
covered what it claims".

### 6.1 Why it is expensive, and the lever that made it affordable

`OrderFilled` does not index the token id. A scan must therefore pull **every**
such log in a block range and filter client-side. At the measured ~850
blocks/s, the whole-lifetime ranges on file — 12.1M blocks for
`presidential-2024`, ~31.6M across all markets — are a multi-day job.

But a Net is only ever computed over an event's **matched window**.
`presidential-2024`'s tape spans 306 days; its matched window is 31.
`fetch-poly-rpc --window` derives block bounds from those timestamps by
**binary search on block timestamps** (~25 `eth_getBlockByNumber` calls, about
a second, exact). That turned presidential-2024 from 12.1M blocks into 1.26M —
25 minutes.

Interpolating from an average block time would not do: 5% drift over 12M
blocks is 600k blocks, which is either hours of waste or a silently truncated
window.

### 6.2 One pass, many markets

The expensive part of a scan — pulling every `OrderFilled` log in a range — is
the *same work* whichever market you want, and the per-event windows overlap
heavily (every 2024 state market is largely the same blocks). So
`fetch-poly-rpc` takes **several slugs** and scans them in one pass, fanning
each log out to whichever market claims its token id.

| | blocks | hours at 850 blocks/s |
|---|---|---|
| scanned per event, 38 events | 229,169,244 | 74.9 |
| one pass over the union | **55,862,974** | **18.3** |

It splits into two passes rather than one because `eth_getLogs` filters by
contract address, and the markets sit on two different exchanges:

* main CTF Exchange `0xc5d563a36ae78145c45a50134d48a1215220f80a` — 30 markets, one contiguous span
* neg-risk exchange `0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e` — 5 markets, two disjoint spans

A mixed set of slugs is **refused** rather than scanned against the wrong
contract for some of them.

### 6.3 Balance by work, not by blocks

Splitting a sweep by block count is wrong, and badly so. Probing 40 windows
across the main exchange shows `OrderFilled` density varying **3,500x** — 0.01
logs/block in early 2024 against 34.65 in 2026. Four equal-block workers ran at
9,600 / 986 / 363 / 147 blocks/s: one owned about half the work and was headed
for 16.7 h alone while the others idled.

**More workers do not fix that.** 4 unbalanced workers sustained ~5,900 logs/s;
14 balanced ones ~5,743. The endpoint caps on **data volume, not request
rate**, so parallelism saturates at about four. The entire gain is in balance.

So `probe_density.py` measures density, and `split_by_work.py` cuts the spans
into N ranges of equal *work*. `matchable_ranges.py` goes further and splits the
neg phase into the blocks where a Kalshi trade falls within `window_seconds`
(5.9x less data, so 5.9x less time) and everything else — the saving is in the
**order**, not in dropping anything, so the matching result lands in hours and
the completeness pass takes as long as it likes.

### 6.4 Running it unattended

`supervise_poly_sweep.py` keeps it alive. It relaunches any worker that is not
running and has not finished (RPC timeouts, transient 429s and the machine
sleeping are all normal over a 24-hour scan), chains the phases, and is safe to
re-run — a pidfile stops two supervisors racing.

It also warns about **foreign workers**, which is not a theoretical concern: an
`orchestrate.py` from an earlier run stayed alive for three days relaunching
eleven workers against a manifest that had been replaced. They wrote valid
logs, so nothing looked broken — but since the endpoint caps aggregate
throughput, they took roughly half of it the whole time. Every rate measured
before that was found was measured against the handicap. Nothing detected it
because every process enumeration tried matched on **image name**, and the
Windows Store Python runs as `python3.11.exe`, so `tasklist` and `Get-Process`
both answered "no python processes" while eleven workers were demonstrably
advancing their checkpoints. The supervisor now enumerates unfiltered and
matches `arb.py fetch-poly-rpc` adjacently on the command line.

`sweep_status.py` reports where the sweep is from any session — it reads
checkpoints and logs and holds no state of its own. It measures **work units,
not blocks**, for the same density reason as §6.3.

### 6.5 Assembling it safely

`finish_poly_sweep.py` merges the per-worker parts into one raw file per event
and checks the two things that could quietly go wrong:

1. **Coverage.** The parts must tile the swept span. A gap is indistinguishable
   later from a market that simply did not trade, so it is checked against the
   launch manifest rather than inferred from the data. Any gap is **refused** —
   the one legitimate exception (4,378,354 empty blocks between the neg-risk
   market's two spans) must be *declared* in the manifest as
   `#gap <lo> <hi> <reason>`, and only a declaration covering a hole in full
   excuses it. `declare_uncovered.py` writes those declarations and classifies
   each hole against the five on-chain condition lifetimes, so "nothing was
   live here" and "a pass has not reached here" cannot be confused.
2. **Truncation.** A gzip stream being appended to carries no end-of-stream
   marker, and a killed worker leaves one that way permanently. The merge keeps
   everything that was flushed and proves the part reached what it claims from
   the worker's **checkpoint** — written only after every handle flushes, so it
   is sparsity-independent. (The earlier version used the highest recovered
   log, which failed two perfectly sound ranges: a quiet market simply has no
   log near a boundary.)

It also deduplicates on `(transactionHash, logIndex)`. Ranges are disjoint so
that should be impossible — but a worker killed between its flush and its
checkpoint write leaves logs the checkpoint does not know about, which a resume
then writes again.

Raw logs are gzipped, and that is a hard constraint rather than tidiness: one
market-month (presidential-2024's 4.38M logs) is **4.3 GB** of plain JSONL on a
machine with 16 GB free. These logs are hex and compress 11x — 89 bytes per
log — so that file is 385 MB instead. gzip members concatenate, so an appending
scan stays resumable and a reader still sees one continuous stream.

### 6.6 Verification is recorded, not inferred

`verify-poly-onchain` writes its verdicts to `events/_poly_onchain.json`, and
both `arb.py reliability` and the source preference in `eventlib` read that
ledger. Neither infers verification from whether a chain tape file happens to
sit in an event directory. That distinction has already paid for itself twice:
`presidential-2024-v2` is verified against a *borrowed* tape and owns no file
of its own (inference would under-report it), and `trump-visit-china` owns a
chain tape that the ledger refutes (inference promoted it, and took that
event's Net to 0.00 — see `ACCURACY.md` §5.7).

### 6.7 The sweep as it actually ran

| phase | what | from | to | elapsed |
|---|---|---|---|---|
| `main` | 30 markets on the main CTF Exchange, 14 equal-work ranges | 2026-11-29 07:18 | 2026-11-29 17:15 | 9 h 58 m |
| `neg` | 5 neg-risk markets, matchable blocks only, 24 ranges | 2026-11-29 17:15 | 2026-11-30 04:10 | 10 h 55 m |
| `negfull` | the deferred blocks the matchable pass skipped, 18 ranges | 2026-11-30 04:10 | 2026-11-30 19:49 | 15 h 39 m |
| `repair` | 9,224,719 blocks re-fetched inside 8 damaged spans, 20 ranges | 2026-11-30 23:09 | 2026-12-01 00:49 | 1 h 40 m |

About 38 hours of scanning, ~503M logs pulled, against a pre-run estimate of
~24.5 h — the difference is largely the three days of orphan workers competing
for the same data cap (§6.4) and the repair pass.

The `repair` phase exists because of a real data loss, and it is worth knowing
the shape of it: part files are *appended to*, so when the supervisor relaunched
a killed worker, the replacement added gzip members to the file the dead one
left mid-write — leaving a corrupt member in the **middle**, with intact
members after it that `gzip.open` can never reach, because it stops at the
first error. Eight parts were affected, the merge kept only each one's prefix,
and then deleted the parts. The reader now resyncs to the next member header
after a bad member, never deletes a damaged part, and reports UNPROVEN with the
range to re-scan. The repair pass recovered **8,069 transactions** and closed
every hole. Full account: `ACCURACY.md` §5.4.

---

## 7. From tapes to a Net

### 7.1 One schema

Both venues' cleaners emit the same columns, so everything downstream is
venue-agnostic: `unix_ts`, `yes_price`, `quantity`, `side`, `outcome`,
`notional_usd`, `tx_hash`/`trade_id`. Three decode traps live here, and each
was a real bug in this repo (`notes/data_dictionary_polymarket.md`):

* Polymarket `size` is **USDC, not shares** → `quantity = (size/1e6)/price`.
* The subgraph's `side` on a maker-fill row is the **maker's**; flip it for the
  taker (aggressor) convention.
* Kalshi has **no buy/sell field at all**; `side` is always `BUY` and
  `outcome` carries the direction.

### 7.2 The matcher

`merge` interleaves the two clean tapes into one timeline. `match` then walks it
with two pointers, and for each cross-venue pair within `window_seconds`:

```python
abs(poly_yes - kalshi_yes) >= 1e-4      # any gap is an arbitrage
```

You buy the cheap YES on one venue and the cheap NO on the other, so the
combined cost is below $1 and the profit is exactly the price gap. Size is the
smaller of the two trades; both trades are then partially or fully consumed, so
no share is spent twice.

**The assumption that matters.** A recorded trade happened on *one* side only.
The matcher treats every trade as a **two-sided quote** — a YES print at 0.715
is taken to mean NO was takeable at 0.285 — and therefore checks only the price
gap, never the trade's actual direction. That roughly doubles the matchable
liquidity. It is an inference, not evidence, and it is the single largest
optimism in the model. It is also why the Nets are **upper bounds**.

`arbpipe.portfolio` carries the (y, z) cash/position model;
`arbpipe.verify.reference_matcher` is a faithful port of the original study's
matcher, verified to reproduce all 122,635 rows of its `matched_trades.csv`
exactly, and exists purely so the reproduction can be demonstrated rather than
asserted.

### 7.3 Outputs

All under `events/<slug>/results/`:

| file | what it is |
|---|---|
| `kalshi_sorted_for_arb.csv`, `poly_sorted_for_arb.csv` | each venue's tape, pre-arb |
| `merged_sorted_for_arb.csv` | both venues interleaved — the matcher's input |
| `matched_trades.csv` | every trade the matcher consumed |
| `arbitrage_final.csv` | one row per matched arb pair |
| `results.txt` | per-venue P&L and the Net |
| `charts.html`, `prices.png`, `positions.png`, `locked_in.png` | the visualisations |

`events/last_run_manifest.json` indexes the last run.

---

## 8. The reliability roll-up

`python arb.py reliability` grades every event on how well established its Net
is, and writes `events/_reliability.json` plus `notes/reliability.md`. It is a
separate stage on purpose: the matcher's job is to compute a number, and this
stage's job is to say what that number rests on.

Grades, thresholds and the asymmetry between the venues are in
[`ACCURACY.md`](ACCURACY.md) §3–4. Two details belong here because they are
about mechanism:

* It **groups by condition id**, read from `event.json`, not by slug. Four
  directories are really two markets (`presidential-2024` and `-v2` share a
  condition id, as do the two `popvote-2024`s), and summing Net over
  directories overstated the SOLID total by $3.58M — about a third of the
  headline was one market counted twice. A `-v2` in a slug is a naming
  convention, not evidence.
* Which copy survives is chosen **by evidence**: the one with the on-chain tape
  and the more complete Kalshi tape, because the grade is a claim about how well
  established a result is. Dropped rows are named in the output, never silently
  absent — a missing market reads as one that was never collected.

---

## 9. Layout

```
arb.py                  single entry point — run this
src/arbpipe/            the pipeline, as an importable package
  cli.py                orchestrator: every stage in order
  eventlib.py           event config + EVERY output path + source preference
  portfolio.py          the (y, z) cash/position model
  fetch/                kalshi  polymarket_dataapi  polymarket_rpc
  clean/                kalshi  kalshi_reporting  polymarket_dataapi  polymarket_rpc
  arbitrage/            merge  match  summary
  verify/               validate  compare  basis  kalshi_reporting  polymarket_onchain
  report/               charts  sync  reliability
  legacy/               DEAD sources, kept as provenance (see its README)

scripts/                the sweep's infrastructure, and the audits
  probe_density.py      OrderFilled density across a span
  split_by_work.py      cut spans into equal-WORK ranges
  matchable_ranges.py   split a phase into matchable vs deferred blocks
  supervise_poly_sweep.py  keep the sweep alive, unattended
  sweep_status.py       where the sweep is, from any session
  finish_poly_sweep.py  merge the parts; prove coverage and no truncation
  declare_uncovered.py  state which blocks a tape does NOT hold, and why
  verify_routing.py     prove each log landed in the right market's file
  check_scan_windows.py measure the scan-window circularity
  audit_events.py, basis_check.py, kalshi_market_data_scan.py  the audits

tests/                  114 tests, no network required
docs/                   the matcher methodology, in detail
notes/                  one note per investigation (read these)
```

Why `src/`: it keeps importable code out of the project root, so `events/`,
`docs/` and `notes/` can never shadow a module.

---

## 10. Reproducing it

```bash
cp .env.example .env     # only needed for the on-chain path; see below
python -m pytest -q      # 114 tests, no network
python arb.py run --all  # collect and compute every event
python arb.py reliability --json-out events/_reliability.json \
                         --md-out notes/reliability.md
```

The Kalshi side and Polymarket's Data API are both **anonymous** — no key, no
account. Only the on-chain path needs credentials: one
`ALCHEMY_POLYGON_URL` in `.env`, pointing at any **archive-capable** Polygon
endpoint. Every free public endpoint refuses historical logs, and
`.env.example` records each measured failure. `.env` is gitignored; the full
git history has been scanned and contains no key.

Read before trusting a number:

* [`ACCURACY.md`](ACCURACY.md) — the evidence, and the limits
* `docs/arbitrage_matching_methodology.md` — the matcher and its assumptions
* `notes/sync_timing.md` — dislocations decay with a **~97s half-life** while
  `window_seconds` is **300**. Inside 300s a single leg can move 3–6¢ when the
  whole edge is ~3¢. Run a sensitivity sweep over the window before quoting a
  profit.
