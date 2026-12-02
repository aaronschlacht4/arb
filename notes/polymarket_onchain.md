# Polymarket against the chain, and what it showed

## Why this check and not another API

Kalshi's published reports showed that an exchange's own trading API can serve
fewer trades than the exchange matched, and that re-walking that same API can
never reveal it (`notes/kalshi_published_reports.md`). The obvious next
question is whether Polymarket's API has the same problem.

There is no Polymarket equivalent of Kalshi's published-report bucket — seven
candidate URLs were probed and none exists. But Polymarket does not need one:
its trades settle on Polygon, so the **CTF-Exchange `OrderFilled` logs are the
settlement record itself**, not an index built over it. That is a stronger
source than any second API would be.

It needs an archive-capable RPC endpoint. Every free public endpoint refuses
(`.env.example` records each measured failure), so this check was impossible
until a key was supplied.

## Endpoint, measured

| check | result |
|---|---|
| `eth_chainId` | `0x89` (Polygon mainnet 137) |
| archive state read at block 3,000,000 | served in 0.10 s |
| `eth_getLogs` over 10,000 blocks | 4,723 logs in 0.86 s |
| scan throughput, 1 worker, busiest stretch | **527 blocks/s** |
| scan throughput, 4 workers | **~850 blocks/s** |
| scan throughput, 8 workers | ~851 blocks/s |

Parallelism buys 1.6x and then saturates, so the endpoint is the limit, not the
client. Four workers is the right number; more is waste.

## The lever that made this affordable

`OrderFilled` does not index the token id, so a scan must pull **every** such
log in the range and filter client-side. At 850 blocks/s the ranges on file —
7.3M blocks for mamdani, 12.1M for presidential, ~31.6M across all markets —
are a multi-day job.

But those ranges are whole market lifetimes, and a Net is only ever computed
over an event's **matched window**. `presidential-2024`'s tape spans 306 days;
its matched window is **31 days**. Only 3 of 38 events carried hand-computed
block bounds at all.

So `fetch-poly-rpc` grew a `--window` flag that derives block bounds from the
timestamps the result actually depends on, by binary search on block
timestamps (~25 `eth_getBlockByNumber` calls, about a second, exact).
Interpolating from an average block time would not do: a 5% drift over 12M
blocks is 600k blocks, which is either hours of waste or a silently truncated
window.

That turned presidential-2024 from 12.1M blocks into **1.26M — 25 minutes**.
Derivation sanity-checks against the three hand-computed ranges: each derived
window sits strictly inside its market's lifetime, as it must.

## One pass serves many markets

`OrderFilled` does not index the token id, so the expensive part of a scan is
pulling **every** such log in the range -- and those are the *same* logs
whichever market you want. Scanning per event re-pays that cost each time, and
the windows overlap heavily (every 2024 state market is largely the same
blocks). So `fetch-poly-rpc` takes several slugs and scans them in ONE pass,
fanning each log out to whichever markets claim its token. The same lesson as
the Kalshi report cache.

What that is worth, over all 38 events, derived windows, at the measured
850 blocks/s:

| | blocks | hours |
|---|---|---|
| scanned per event | 229,169,244 | 74.9 |
| one pass over the union | **55,862,974** | **18.3** |

4.1x less work. It splits into two passes and not one because `eth_getLogs`
filters by contract address: 33 events sit on the main CTF Exchange
(one contiguous span, 52.1M..87.5M, 35.4M blocks) and 5 on the neg-risk
exchange (two spans, 20.5M blocks). A mixed set is **refused** rather than
scanned against the wrong contract for some of them.

Two events can be the same market (`presidential-2024` and `-v2` share both
token ids), so a token maps to a *list* of events and such a log is written to
both tapes. The fan-out stops at the first matching token on purpose: a log
has one USDC side and one market token, so at most one market token can appear
in it.

Equivalence was proven, not assumed: a one-pass scan of three markets over
blocks 63,200,000..63,202,000 produced output **byte-identical** to three
separate single-market scans (525 / 525 / 346 logs, `cmp -s`). The routing is
also unit-tested without a network.

## The full sweep: balanced by work, and what it costs

Splitting a sweep by block count is wrong, and badly so. Probing 40 windows
across the main exchange's span shows `OrderFilled` density varying **3,500x**
-- 0.01 logs/block in early 2024 against 34.65 in 2026. Four equal-block
workers ran at 9,600 / 986 / 363 / 147 blocks/s; one owned about half the work
and was headed for 16.7 h alone while the others idled.

**More workers do not fix that.** Measured: 4 unbalanced workers sustained
~5,900 logs/s, 14 balanced ones ~5,743. The endpoint caps on **data volume**,
not request rate, so parallelism is already saturated at four. The gain is
entirely in balance -- equal-work ranges put every worker across the line
together.

Total work, from the density profiles:

| pass | events | blocks | logs | at ~5,700 logs/s |
|---|---|---|---|---|
| main CTF Exchange | 30 | 26.2M remaining | ~247M | ~10.4 h |
| neg-risk exchange | 5 | 20.5M | ~256M | ~12.5 h |
| **all 38** | | | **~503M** | **~24.5 h** |

They run in **series**, not parallel: the total is the same either way because
the cap is shared, but in series the 30 main-exchange events finish at ~10 h
instead of every event waiting ~24 h.

Integrating density *within* each span matters -- the neg-risk range is two
disjoint spans, and interpolating across the 4.4M-block gap between them
inflated the estimate from 256M logs to 767M.

### Assembling it safely

`scripts/finish_poly_sweep.py` merges the per-worker parts, and checks the two
things that could quietly go wrong:

1. **Coverage.** The parts must tile the swept span. A gap is
   indistinguishable later from a market that did not trade, so it is checked
   against the launch manifest rather than inferred from the data.
2. **Truncation.** A gzip stream being appended to carries no end-of-stream
   marker, and a worker that is killed leaves one that way permanently. The
   merge keeps everything that was flushed, then proves the part reached what
   it claims **from the worker's checkpoint, not from its highest recovered
   log**. The checkpoint is written only after every handle flushes, so it is
   sparsity-independent. The highest-log version is not, and it failed two
   perfectly sound ranges before being replaced -- a quiet market simply has
   no log near a boundary.

It also deduplicates on `(transactionHash, logIndex)`. Ranges are disjoint so
that should be impossible, but a worker killed between its flush and its
checkpoint write leaves logs the checkpoint does not know about, which a
resume then writes again. The first four workers here were killed mid-flight
to be rebalanced, and the dry run found exactly 4 such overlapping regions.

Verified against the live sweep: the 4 killed workers pass with +282,898 /
+227,657 / +98,000 / +54,000 blocks of margin, and workers still running are
refused as short -- so a sweep in flight cannot be merged as if finished.

## Why the raw logs are gzipped

Disk, and it is a hard limit rather than a tidiness preference. One
market-month -- presidential-2024's 4.38M logs -- is **4.3 GB** of plain
JSONL, and this machine had **16 GB free on a 94%-full disk**. A full sweep of
38 markets could not have run at all.

These logs are hex and compress **11x**: 196 MB of them become 17.8 MB, 89
bytes per log. presidential-2024's raw file is **385 MB** gzipped instead of
4.3 GB, and the clean tape it produces is byte-identical (md5 verified). gzip
members concatenate, so an appending scan stays resumable and a reader still
sees one continuous stream. Scans taken before this are still read
uncompressed, so nothing needs re-fetching.

## Granularity, which had to be settled before any comparison

One economic trade emits several `OrderFilled` logs: one per matched **maker**
order, plus one **aggregate** log for the taker's whole order (its `taker`
topic is the Exchange address). The sources therefore disagree on row count
*by design*:

| source | granularity | rows for presidential-2024 |
|---|---|---|
| chain (aggregate dropped) | maker fills | 2,329,398 |
| Goldsky subgraph | maker fills | 2,329,398 |
| Polymarket Data API | taker aggregates | 2,033,864 |

Over the whole tape the first two hold 2,749,706 rows and the Data API
2,359,913 — a 390,000-row gap that is **not** a defect. The first trade of
both is the same transaction at the same second and price: 200 shares / $84 in
one, 238.095237 shares / $100 in the other, each internally consistent.

A verifier comparing row counts would have reported a 390k-trade omission that
does not exist. So the comparison runs on three measures that survive the
difference:

1. **Transaction sets.** Every `tx_hash` appears in all sources however finely
   each splits the trade inside it. A transaction on-chain but absent from a
   tape is an omission, full stop.
2. **Share volume per day.** Aggregation-invariant.
3. **Yes-priced volume per day** (`quantity * yes_price`). Aggregation-invariant
   *and* invariant to which of the two complementary outcomes a source labels a
   fill with. This is the measure the arbitrage depends on, because
   `arbitrage.match` prices everything off `yes_price`.

## Result 1: the subgraph tape is exactly complete

`presidential-2024`, matched window, against the chain:

| | rows | txs | shares | yes-notional | usdc |
|---|---|---|---|---|---|
| chain | 2,329,398 | 2,033,864 | 1,044,459,312.30 | $615,134,564.83 | $549,571,727.20 |
| subgraph | 2,329,398 | 2,033,864 | 1,044,459,312.33 | $615,134,564.85 | $549,571,727.20 |

Zero transactions on one side only, in either direction. Share volume differs
by **0.03 of a share in 1.04 billion** and yes-notional by 2 cents in $615M —
float accumulation, not data. USDC agrees to the cent. 0 of 32 days outside a
1% tolerance. **The tape is the settlement record.**

That is the opposite of the Kalshi finding, and it matters that it came out
that way: the Kalshi result was a measurement about one endpoint, not a
general assumption that APIs are short.

## Result 2: the Data API is complete, and its `notional_usd` is a convention

`presidential-2024-v2` holds the same market (same condition id, token ids,
exchange and window) with a **Data API** tape. The chain tape was *borrowed*
rather than copied into it — copying would have overwritten the independently
collected tape the check exists to examine, and collapsed two cross-checking
events into duplicates. The borrow is refused unless all four keys match.

| measure | chain vs dataapi |
|---|---|
| transactions | **identical**, 0 one-sided either way |
| shares | **identical**, -0.00 |
| yes-notional | **-$1.10 in ~$615M**, worst day 3.4e-08 |
| raw USDC | **+$2,209,869.69**, worst day 7.7%, swinging both directions |

Same trades and same shares but different dollars means price, not missing
data. The cause is visible in any multi-fill transaction:

```
tx 0x9e5933485b37aae0...   chain: 3 fills
      YES    367.8300 sh @ 0.497 = $182.8115
      YES     52.3400 sh @ 0.497 = $26.0130
      NO     558.2002 sh @ 0.503 = $280.7747
   chain TOTAL   978.3702 sh  $489.5992
   dataapi row   978.3702 sh  $486.2500   price 0.497  outcome YES
```

A taker order can match makers holding **both** complementary tokens — YES at
0.497 and NO at 0.503, summing to 1.000. The chain prices each leg at its own
price. The Data API collapses the transaction into one row, labels it with one
outcome, and prices every share at that outcome's price: 978.3702 x 0.497 =
$486.25 exactly, against $489.5992 of USDC that actually moved.

**It does not touch `yes_price`.** A NO fill at 0.503 has `yes_price`
1 - 0.503 = 0.497 — the same number. So the $2.21M is confined to
`notional_usd`, a reporting convention (YES-equivalent notional rather than
dollars moved), and **no Net is affected**. 22,279 of 2,033,864 transactions
have 3+ fills at 2+ distinct prices, which is where the whole difference
lives.

The verifier reports this as `COMPLETE (notional_usd convention differs)`
rather than `DIFFERS`, because calling it a difference would imply a doubt the
measurement has already settled.

## What it did to the numbers

`presidential-2024` now computes on the chain tape, which is the only source
carrying a true `logIndex` and therefore the only one that fixes consumption
order **within a single second**:

| | Net |
|---|---|
| on the subgraph tape | 3,085,248.76 |
| on the chain tape | **3,085,158.12** |
| delta | **-90.64** (-0.003%) |

Small, and that is the point: the ordering was already nearly right, and now
it is exactly right rather than approximately right.

## Recorded, not inferred

`verify-poly-onchain` writes its verdicts to `events/_poly_onchain.json`, and
`arb.py reliability` reads that ledger for its `chain` column. It does **not**
infer verification from whether a chain tape file sits in an event directory:
`presidential-2024-v2` is verified against a borrowed tape and owns no file, so
inference would under-report it, and a leftover file would over-report. The
ledger is merged on write, so verifying one event never drops another's record.

## Why chain verification is reported and not graded on

An unverified Polymarket tape does **not** earn a CAUTION, while an API-only
Kalshi tape does. That asymmetry is deliberate and evidential:

* Kalshi's `/historical/trades` was **measured to omit trades**. An API-only
  Kalshi tape therefore carries a known defect.
* Polymarket's Data API was **measured to be complete** against the chain.
  "Not yet chain-verified" is a limit on what has been measured, not a defect.

Grading on it would downgrade 35 events on identical evidence, equate a scope
limit with a real defect, and bury the two events that genuinely are
unreliable among them. It is a column instead.

## Limits

- Chain-verified as of 2026-12-01: **6 of 36 markets**
  (`presidential-2024`, `-v2`, `presidential-2024-harris`,
  `maduro-out-jan2026`, `tiktok-ban-may2025`, `dni-gabbard`,
  `us-recession-2025`), with `trump-visit-china` recorded **UNPROVEN** because
  its trading moved to an exchange contract this project does not scan. The
  ledger `events/_poly_onchain.json` is the record; `ACCURACY.md` §3 tabulates
  it. The other 30 markets' Polymarket legs come from the Data API.
- The scan covers the **matched window**, so it cannot detect a tape missing
  whole days outside that window. That does not affect a Net, which is
  computed only inside it.
- `popvote-2024` has no `start_ts`/`end_ts`, so a scan of it would fall back to
  the tape's own extent — a weaker bound, which cannot prove its own edges. The
  verifier labels that case rather than hiding it.
- Raw logs are large even gzipped: 385 MB for one month of one market, and the
  clean tape it yields is 1.7 GB. `raw/` and `clean/` are gitignored, and the
  scan is resumable from a checkpoint. Disk, not API cost or rate limit, is
  the binding constraint on a full sweep.
- The full sweep **has** now been run (2026-11-29 07:18 → 2026-12-01 00:49,
  four phases, ~503M logs): see `HOW_IT_WORKS.md` §6.7 for the per-phase
  timings. The 18.3 h estimate above was the pre-run figure; the actual cost
  was higher, largely because of the three days of orphan workers competing for
  the same data cap and the `repair` phase that followed a gzip corruption
  (`ACCURACY.md` §5.2, §5.4).

## Does the sweep cover everywhere a missing trade could matter?

For 35 of 38 events the per-event scan window comes from the extent of the
Polymarket API tape, padded 2,000 blocks (~70 min). That is CIRCULAR: a scan
bounded by the tape can find a fill the tape dropped in the middle, but not a
missing first or last day, because the tape's own first and last trade set the
edges.

`scripts/check_scan_windows.py` measures the exposure against an independent
bound. A Polymarket trade can only move a Net if it pairs with a Kalshi trade
within `window_seconds`, and the Kalshi tape owes nothing to Polymarket's API,
so the region that must be covered is

    [first Kalshi trade - window_seconds, last Kalshi trade + window_seconds]

intersected with the market's own on-chain lifetime -- nothing can be missing
from a period when the condition did not exist. That lifetime is read from
ConditionalTokens (`0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`) filtered on
the INDEXED conditionId, so no event signature needs hashing and the first and
last log bracket it. Using first-to-last log is an OUTER bound, which makes
the exposure conservative -- the right direction for a check meant not to
understate a hole.

Measured, in order, because the first three numbers were all wrong and the
reasons are worth keeping:

| compared against | events exposed | why that number was wrong |
|---|---|---|
| per-event window, no lifetime | 31 | counted periods when the market did not exist |
| per-event window + lifetime | 12 | the sweep does not scan per-event windows |
| swept span (parsing bug) | 33 | read only the first of two manifests |
| **swept span** | **0** | -- |

The per-event window is the wrong thing to compare against, and that is the
main lesson. ONE PASS SCANS A WHOLE SPAN FOR EVERY MARKET ON ITS EXCHANGE AT
ONCE and fans each log out to whichever market owns its token, so a narrow
per-event window does not narrow what was looked at: every event on the
exchange gets the union. Those unions are

    main  ts 1,704,849,522..1,779,873,247   (contiguous)
    neg   ts 1,726,617,034..1,767,446,419
          ts 1,776,203,914..1,778,696,288

and every event's matchable region falls inside them. The circularity is real
but the union pass is what defuses it -- so a single-event scan, if anyone
runs one, still cannot prove its own edges.

### The declared gap

The neg-risk markets trade in two spans with 4,378,354 empty blocks between
them. `finish_poly_sweep.py` refuses ANY gap, because an undeclared gap is
indistinguishable from a worker that never ran and both read later as "this
market did not trade". The exception is therefore declared in the manifest
(`#gap <lo> <hi> <reason>`) rather than inferred, and only a declaration
covering a hole IN FULL excuses it -- a partial one leaves the remainder
unexplained, which is tested. The declaration for this gap records the five
condition lifetimes that prove nothing was live inside it.
