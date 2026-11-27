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

- Only `presidential-2024` / `-v2` are chain-verified so far: one market, one
  month, 2.3M fills. It is the largest market in the set and the one carrying
  the largest Net, but it is one market.
- The scan covers the **matched window**, so it cannot detect a tape missing
  whole days outside that window. That does not affect a Net, which is
  computed only inside it.
- `popvote-2024` has no `start_ts`/`end_ts`, so a scan of it would fall back to
  the tape's own extent — a weaker bound, which cannot prove its own edges. The
  verifier labels that case rather than hiding it.
- Raw logs are large: 4.3 GB of JSONL for one month of one market. `raw/` and
  `clean/` are gitignored; the scan is resumable from a checkpoint.
