# How we know the results are accurate

*This document is the evidence, not the mechanism. For how the system works,
read [`HOW_IT_WORKS.md`](HOW_IT_WORKS.md). Everything below is measured; where
a number is an estimate or an assumption, it says so.*

---

## 0. The short version

| claim | how it is established |
|---|---|
| The Kalshi tapes hold every trade Kalshi matched | built from Kalshi's **published report bucket**, not its trading API, which was measured to omit trades; the tape is the *union* of both because neither is a superset |
| The Polymarket tapes hold every fill Polymarket settled | checked against **Polygon's `OrderFilled` logs**, which are the settlement record itself, not an index over it |
| The matcher reproduces the reference implementation | reproduces all **122,635 rows** of the reference `matched_trades.csv` exactly |
| The totals are not double-counted | grouped by **condition id**; four directories are two markets, and summing directories overstated the total by $3.58M |
| Every Net states what it rests on | `arb.py reliability` grades all 36 markets and names the specific caution for each |
| The chain tapes on disk are intact | re-read today: **37 tapes, 7,874,175 lines, zero damaged gzip members, zero unparseable lines** |
| The code behaves as described | **114 tests**, no network required |

And the honest headline: **the Nets are upper bounds.** §6.1.

---

## 1. Kalshi: the exchange's own API is short, and we measured it

The starting assumption was that an exchange's trading API is authoritative for
its own trades. It is not.

On 2024-10-31, for `PRES-2024-DJT`:

| source | trades | contracts |
|---|---|---|
| `/historical/trades` | 9,509 | 10,604,350 |
| Kalshi's published `trade_data_2024-10-31.json` | **10,816** | **11,477,949** |

Our tape matched the endpoint exactly, so the collection was faithful — the
endpoint is short. The report's count is corroborated independently by a
*second* published file, `market_data`'s `daily_volume`, which agrees to the
contract. Two published files agreeing against the API is what moved this from
"an anomaly" to "a property of the endpoint".

It is not a one-off date. The gap hits every market we hold on 2024-10-31, plus
`texas-r-senate-primary` on 2026-03-09 (14 trades / 252 contracts, corroborated
the same way). The investigation found **4,259 trades the API omits across 17
events**; recovering them moved `presidential-2024`'s Net by **+$36,081**.

**Neither source is a superset**, which is the part that stops this being a
simple replacement. The published reports drop the final local hour of each
autumn DST day — the day is 25 hours long, the report covers 24 from midnight
EDT — costing 201 trades on `mamdani-nyc-mayor` on 2025-11-02 alone. So the
tape is the **union**: report rows first, plus any API row the reports do not
list, kept rather than discarded.

All **36** markets now have a report-built tape. The roll-up shows a net
**+2,849 rows across 15** of them (net, because the DST hole runs the other
way), on 1,072,719 Kalshi trades in total.

Full method, cost, and the bug this found in the report builder itself:
`notes/kalshi_published_reports.md`.

---

## 2. Polymarket: checked against the settlement record

### 2.1 Why the chain and not a second API

Having found that one venue's API was short, the obvious next question was
whether Polymarket's was too. Seven candidate URLs were probed for a
Polymarket equivalent of Kalshi's report bucket; none exists. But Polymarket
does not need one: its trades settle on Polygon, so the CTF-Exchange
`OrderFilled` logs **are** the settlement — not an index built over it. That is
a stronger source than a second API would have been.

### 2.2 Granularity had to be settled before any comparison

One economic trade emits several `OrderFilled` logs: one per matched **maker**
order, plus one **aggregate** log for the taker's whole order. So the sources
disagree on row count *by design*:

| source | granularity | rows, presidential-2024 matched window |
|---|---|---|
| chain (aggregate dropped) | maker fills | 2,329,398 |
| Goldsky subgraph | maker fills | 2,329,398 |
| Polymarket Data API | taker aggregates | 2,033,864 |

Over the whole tape that is a 390,000-row gap. A verifier comparing row counts
would have reported a 390k-trade omission that **does not exist**. So the
comparison runs on three measures that survive the difference:

1. **Transaction sets.** Every `tx_hash` appears in every source, however
   finely each splits the trade inside it. A transaction on chain but absent
   from a tape is an omission, full stop.
2. **Share volume per day.** Aggregation-invariant.
3. **Yes-priced volume per day** (`quantity * yes_price`). Aggregation-invariant
   *and* invariant to which of the two complementary outcomes a source labels a
   fill with. This is the measure the arbitrage actually depends on, because
   `arbitrage.match` prices everything off `yes_price`.

### 2.3 Result: the tapes are the settlement record

`presidential-2024`, matched window, 2.3M fills:

| | rows | txs | shares | yes-notional | usdc |
|---|---|---|---|---|---|
| chain | 2,329,398 | 2,033,864 | 1,044,459,312.30 | $615,134,564.83 | $549,571,727.20 |
| subgraph | 2,329,398 | 2,033,864 | 1,044,459,312.33 | $615,134,564.85 | $549,571,727.20 |

Zero transactions on one side only, in either direction. Share volume differs by
**0.03 of a share in 1.04 billion**, yes-notional by **2 cents in $615M** —
float accumulation, not data. USDC agrees to the cent. 0 of 32 days outside a
1% tolerance.

The same market's independently collected **Data API** tape
(`presidential-2024-v2`): identical transaction set, identical shares,
yes-notional **−$1.10 in ~$615M**.

That the result came out this way matters: the Kalshi finding was a measurement
about one endpoint, not a general licence to assume APIs are short.

### 2.4 The one disagreement, and why it cannot move a Net

The Data API's raw `notional_usd` differs from the chain by **+$2,209,869.69**,
worst day 7.7%, swinging both directions. Same trades, same shares, different
dollars — so this is price, not missing data. The cause is visible in any
multi-fill transaction:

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
price; the Data API collapses the transaction into one row, labels it with one
outcome, and prices every share at that outcome's price (978.3702 × 0.497 =
$486.25 exactly).

It does not touch `yes_price`: a NO fill at 0.503 has `yes_price` = 1 − 0.503 =
0.497, the same number. So the $2.21M is confined to `notional_usd` — a
reporting convention, YES-equivalent notional rather than dollars moved — and
**no Net is affected**. 22,279 of 2,033,864 transactions have 3+ fills at 2+
distinct prices, which is where the whole difference lives. The verifier
reports this as `COMPLETE (notional_usd convention differs)` rather than
`DIFFERS`, because calling it a difference would imply a doubt the measurement
has already settled.

### 2.5 A second, independent corroboration

Two event directories hold the same market collected through **different
sources**: `presidential-2024` (chain) and `presidential-2024-v2` (Data API).
Their Nets differ by **$175.31 on $3,085,158 — 0.006%**. Two pipelines sharing
no upstream do not converge to that precision on a wrong number.

The same pair settled an older open question. Both presidential tapes sit
**2.43% above Gamma's `volumeNum`**, and that is *Gamma's* error: two fully
independent sources produced the same 1,568,716,366.5 shares, agreeing
transaction-by-transaction, while Gamma reports 1,531,479,285. `validate_event`
therefore **warns** when a tape exceeds Gamma and still **fails** when it falls
short — only a short tape indicates the truncation that check exists to catch.

---

## 3. What is verified right now

6 of 36 markets compute their Net directly from the chain or are explicitly
verified against it. The ledger (`events/_poly_onchain.json`) is the record:

| event | verdict |
|---|---|
| `presidential-2024` | COMPLETE |
| `presidential-2024-harris` | COMPLETE (notional_usd convention differs) |
| `presidential-2024-v2` | COMPLETE (notional_usd convention differs) |
| `maduro-out-jan2026` | COMPLETE (notional_usd convention differs) |
| `tiktok-ban-may2025` | COMPLETE (notional_usd convention differs) |
| `dni-gabbard` | COMPLETE (notional_usd convention differs) |
| `us-recession-2025` | COMPLETE (notional_usd convention differs) |
| `trump-visit-china` | **UNPROVEN** (12,757 API trades lie outside the chain's own extent) |

The remaining 30 markets' Polymarket legs come from the Data API, reconciled
against Gamma and independently re-walked. "Not chain-verified" is a limit on
what has been measured, not a known defect — §4 explains why that distinction
is graded the way it is.

### The chain tapes are intact, measured today

| | |
|---|---|
| tapes | 37 |
| log lines | 7,874,175 |
| damaged gzip members | **0** |
| blank or unparseable lines | **0** |

That check matters because both failure modes actually happened — §5.4 and
§5.5.

### Every log is in the right market's file

One pass pulls every `OrderFilled` log on an exchange and fans it out to
whichever market owns its token id, so a routing bug would put real logs in the
wrong market's tape — which reads later as neither an omission nor an error.
Re-run today: **497,608 logs checked across 38 events, every one belonging to
the market whose file holds it and to that market's exchange, zero
misrouted.** The routing is also unit-tested without a network, and
equivalence was proven rather than assumed: a one-pass scan of three markets
over blocks 63,200,000..63,202,000 produced output **byte-identical** to three
separate single-market scans (525 / 525 / 346 logs, `cmp -s`).

---

## 4. Every Net carries its own grade

`python arb.py reliability` grades all 36 markets. The thresholds are fixed in
code, not chosen per event:

| | |
|---|---|
| a day is **liquid** if both venues traded ≥ 20 times | `MIN_TRADES = 20` |
| a cross-venue gap on a liquid day is **basis**, not noise, above | `BASIS = 0.12` |
| basis that makes the Net meaningless | `SEVERE_BASIS = 0.25` |
| overlap below this is too thin to generalise from | `THIN_OVERLAP = 10` days |

| grade | meaning | count | Net |
|---|---|---|---|
| **SOLID** | both tapes from the most complete source available, and no liquid day shows a material cross-venue gap | 25 | **$7,626,260.00** |
| **NO OVERLAP** | merged and matched, zero pairs — a measured result, not an ungraded one | 2 | $0.00 |
| **CAUTION** | something unverified, or a mild basis is present | 7 | $214,442.15 |
| **UNRELIABLE** | the Net should not be read as an arbitrage estimate | 2 | $30,383.99 |

The two UNRELIABLE events are named and the reason is specific:
`nobel-peace-2025` has only 4 overlapping days, `trump-visit-china` only 5 plus
two liquid days with a gap over 0.12 (worst 0.357). Per-event detail:
`notes/reliability.md`.

### Separating liquidity artifacts from genuine basis

A large daily price gap means one of two very different things: a day where one
venue traded twice, so its "daily price" is not a price at all — harmless to
the dataset but alarming in a min/max — or a gap that persists on days when
*both* venues traded properly, which means the two contracts are not answering
the same question and no Net across those days is an arbitrage estimate. Only
the second is a problem. `arbpipe.verify.basis` keeps them apart, and that is
what lets a window cutoff be applied for a stated reason rather than to make a
number look better.

### Why chain verification is a column, not a grade

An API-only Kalshi tape earns a CAUTION; an unverified Polymarket tape does
not. That asymmetry is deliberate and evidential:

* Kalshi's `/historical/trades` was **measured to omit trades**, so an API-only
  Kalshi tape carries a known defect.
* Polymarket's Data API was **measured to be complete** against the chain
  wherever that has been measured. "Not yet chain-verified" is a scope limit.

Grading on it would downgrade 30 markets on identical evidence, equate a scope
limit with a real defect, and bury the two events that genuinely are unreliable
among them.

---

## 5. What was wrong, and what it cost

This section is the real reason to trust the rest. Every defect below was found
after the number it affected had already been reported, and each is in the git
history with the measurement that caught it.

### 5.1 The totals were double-counted — $3.58M

Four event directories were really two markets: `popvote-2024` and
`popvote-2024-v2` share a condition id, as do `presidential-2024` and `-v2`.
Not near-duplicates — the same chain data read twice under two names, which is
why their merged tapes come out identical (48,942 logs, 12,410 duplicates, same
block span).

Summing Net over directories put the SOLID total at **$11,202,849**. It is
**$7,626,626**. About a third of the headline was one market counted twice.

A note already warned that the totals double-counted "any market pair collected
twice, e.g. presidential-2024 and -v2". That is not the same as not doing it: a
reader who sums the column still gets the wrong number, and the note named its
examples *by hand*, so a third duplicate would never have appeared in it.
Grouping is now by condition id read from `event.json`.

### 5.2 Three days of orphan workers, taking half the throughput

An `orchestrate.py` from an earlier run stayed alive from 2026-11-27,
relaunching eleven workers against a manifest replaced hours earlier. They
wrote valid logs, so nothing looked broken — but the endpoint caps **aggregate**
throughput, so they took roughly half of it for three days. Every rate measured
in this sweep was measured against that handicap, and it is why raising the
worker count from 11 to 24 bought only 8%: the real count was about 20 to 33.

Nothing detected it because every process enumeration matched on **image
name**, and the Windows Store Python runs as `python3.11.exe` — `tasklist` and
`Get-Process` both answered "no python processes" while eleven workers were
demonstrably advancing their checkpoints. An enumeration that answers "none"
when the truth is "nine" is worse than no check at all.

It surfaced only because those workers' part files held file locks that blocked
a merge.

### 5.3 Two assembler bugs that would each have destroyed data

* `check_coverage` compared adjacent pairs instead of the furthest end seen, so
  a long range sorted ahead of short ones nested inside it made every boundary
  look like a hole. It invented 14 gaps and refused a sound merge. One-directional
  — it cannot hide a real gap — but the tempting way out is to declare the
  phantoms, which switches the check off exactly where it works.
* `parts_for` excluded the already-merged file, so a second merge read only the
  new parts and then renamed over the first merge's output. The sweep merges
  twice by design, so this would have silently discarded every log the matchable
  pass produced.

### 5.4 A corrupt gzip member hid 256 logs the sweep had already fetched

The most instructive failure in the project.

The merged neg tape was missing transactions the Data API had, **in blocks the
sweep demonstrably scanned**. `verify-poly-onchain` said INCOMPLETE on four of
five markets, and the cause was not the scan.

Part files are *appended to*. The supervisor relaunches a killed worker and the
replacement adds gzip members to the file the dead one left mid-write — so a
corrupt member sits in the **middle**, with good members after it.
`gzip.open` stops at the first error, so the merge kept each part's prefix and
dropped the rest: 256 `OrderFilled` logs carrying our own token ids on
`dni-gabbard` alone. Then the merge **deleted the parts**, turning a recoverable
problem into a re-scan.

It was invisible because the check meant to catch it argued the wrong way. A
truncated part passed if the worker's **checkpoint** had gone past its range, on
the grounds that the fetcher flushes before checkpointing — so a checkpoint at
N proves every log below N is on disk. True, and beside the point: **on disk is
not readable.** Eight parts were stamped "OK (+0 margin)".

Fixes, in order of importance: the reader resyncs to the next gzip member
header after a bad member, so good members behind the damage are recovered and
every undecodable member is reported; a damaged part is **never** unlinked, its
bytes being the only copy; and the verdict is UNPROVEN for any part with a
damaged member, naming the range to re-scan. The rule keys on **damage**, not
on distance — reach alone cannot replace the checkpoint either, because a quiet
market has no log near its range end.

**What it cost, measured:** a `repair` phase re-fetched the 9,224,719 deferred
blocks inside the eight damaged spans and recovered **8,069 transactions**, with
`dni-gabbard` regaining exactly the 256 logs that had been measured
independently on chain. Four markets went from those 8,069 transactions missing
to **zero**. Chain-verified events went **2 → 6**.

**No Net moved.** Every recovered log sits in a *deferred* interval — outside
`window_seconds` of every Kalshi trade — so none could form a matched pair. The
loss was lifetime volume and fill counts, not arbitrage. The four markets' Nets
shifted −$42.16 to −$484.72 only as a side effect of moving onto the chain tape,
which carries a true `logIndex`.

### 5.5 A fix of mine that doubled every line in all 37 tapes

The new reader split raw bytes on `\n`, leaving the `\r` that Windows
text-mode part files carry. The merge wrote `}\r` + `\n`, text mode expanded
that to `}\r\r\n`, and **every record in all 37 tapes was followed by a blank
line** — which the cleaner handed straight to `json.loads`.

Worse, it was self-perpetuating: normalising only `\r\n` leaves `}\r`, which
text mode re-expands, so a complete re-merge of all 37 tapes reproduced the
fault exactly. Lone CRs are normalised too and the tape is written with
`newline=""`. The 7,874,175-line count in §3 is exactly half the doubled
15,748,350.

The same reader also decompressed each member whole, which is a `MemoryError` on
presidential-2024's 4.38M logs — one of only two events whose Net comes from the
chain. It streams in 256 KiB chunks now.

### 5.6 Progress was measured in the flattering unit

`blocks/min` reported 21,401/min over 377 minutes and 4,615/min over the 24
minutes after the orphan workers were killed — which reads as a 4.6x *slowdown*
from removing competition. It is an artifact: the long window spanned the
declared 4,378,354-block dead zone where no neg-risk market was ever live, and
scanning empty blocks is nearly free. Density varies by three orders of
magnitude, so blocks are the wrong unit; both progress reports now count work.
The supervisor had the same bug in a second place, reporting 14.2M blocks
outstanding against a true 6.3M.

### 5.7 Circular verification, and a Net that went to zero

The most serious defect, because it made a wrong number look checked.

`verify-poly-onchain`, for an event with no matched window, used the chain
tape's **own extent** as the comparison window. That is circular: a chain tape
that stops early is only ever checked inside its own span, so it cannot fail.
The code even said "edges unprovable" and then recorded `COMPLETE`.

`trump-visit-china` passed that way. Its chain tape ends at block 86,126,856,
where that market's trading moved to
`0xe111180000d2663c0091e4f400237545b87b996b` — an exchange contract this
project does not scan, found by following the 12,757 absent transactions. And
`poly_clean_csv` ranked the chain tape **first on existence alone**, with no
reference to whether anything had vouched for it. So the clean verdict promoted
a tape covering the wrong fortnight: Net **$9,135.81 → 0.00 on zero matches**,
with nothing in the output saying so.

The verdict now counts what the API tape holds outside that extent and returns
**UNPROVEN** when anything is there, and `poly_clean_csv` skips a chain tape the
ledger explicitly refutes, printing why. A missing ledger entry changes nothing:
unverified is not refuted. `trump-visit-china` is back to $9,135.81 on its API
tape and is graded UNRELIABLE for independent reasons.

### 5.8 A claim of mine that was wrong, and is withdrawn here

While investigating the above I reported that ~23% of `trump-visit-china`'s
missing transactions fell inside *matchable* intervals, so its Net might be
wrong. **That was wrong.** `neg_matchable_ivals.txt` is a union built from all
five neg-risk markets' Kalshi trades, so a block matchable for `us-recession` is
not matchable for `trump-visit-china`. On its own window the chain tape matches
the Data API exactly: 3,395 transactions both sides, 469,661.24 shares both
sides. The unscanned venue costs **verifiability**, not the number.

---

## 6. What is not established

### 6.1 The Nets are upper bounds

A recorded trade happened on **one** side. The matcher treats every trade as a
two-sided quote — a YES print at 0.715 is taken to mean NO was takeable at
0.285 — and checks only the price gap, never the trade's actual direction. That
roughly doubles the matchable liquidity, which is defensible for a liquid
two-sided book and indefensible for a thin one. **It is an inference, not
evidence, and it is the largest optimism in the model.**

Also absent: fees, slippage, capital constraints, borrow, and any limit on how
much of a recorded trade a hypothetical taker could actually have hit.

### 6.2 The matching window is wider than the dislocations last

Cross-venue dislocations decay with a **~97s half-life** while the market is
active; `window_seconds` is **300**. Inside 300s a single leg can move 3–6¢
when the whole edge is ~3¢. Run a sensitivity sweep over the window before
quoting a profit (`notes/sync_timing.md`).

### 6.3 Two exchange contracts are not scanned

Following `trump-visit-china`'s absent transactions turned up two contracts
this project does not scan:

| contract | where it appears |
|---|---|
| `0xe111180000d2663c0091e4f400237545b87b996b` | `trump-visit-china` after block 86,126,856 (20/20 of sampled missing txs) |
| `0xe2222d279d744050d28e00520010520000310f59` | `fed-chair-confirmed-warsh` (5/20), `eurovision-2026-bulgaria` (9/20), `texas-r-senate-primary` (6/20) |

Their fill-event layout was derived and spot-verified (makerAmount 5,672,800 /
takerAmount 20,260,000 = 0.28, matching the Data API's price, size 20.26), but
the decode is reverse-engineered and has not been validated against a full
tape.

**No Net depends on this.** Every affected market takes its Polymarket leg from
the Data API, and all but `trump-visit-china` have no chain tape at all. The
effect is confined to how much of these markets *can* be chain-verified, and
`trump-visit-china` is now marked UNPROVEN rather than silently wrong. That is
the state this stops at deliberately.

### 6.4 The scan window is circular — and that was measured, not argued

For 35 of 38 events the per-event scan window comes from the extent of the
Polymarket API tape, padded 2,000 blocks. **That is circular**: a scan bounded
by the tape can find a fill the tape dropped in the middle, but not a missing
first or last day, because the tape's own first and last trade set the edges.

`scripts/check_scan_windows.py` measures the exposure against an independent
bound. A Polymarket trade can only move a Net if it pairs with a Kalshi trade
within `window_seconds`, and the Kalshi tape owes nothing to Polymarket's API,
so the region that *must* be covered is

```
[first Kalshi trade − window_seconds, last Kalshi trade + window_seconds]
```

intersected with the market's own on-chain lifetime — nothing can be missing
from a period when the condition did not exist. That lifetime is read from
ConditionalTokens (`0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`) filtered on
the **indexed** `conditionId`, and first-to-last log is an **outer** bound,
which makes the exposure conservative — the right direction for a check meant
not to understate a hole.

Measured in order, because the first three answers were all wrong and the
reasons are the lesson:

| compared against | events exposed | why that number was wrong |
|---|---|---|
| per-event window, no lifetime | 31 | counted periods when the market did not exist |
| per-event window + lifetime | 12 | the sweep does not scan per-event windows |
| swept span (parsing bug) | 33 | read only the first of two manifests |
| **swept span** | **0** | — |

The per-event window is the wrong thing to compare against, and that is the
main result. One pass scans a whole span for every market on its exchange and
fans each log out to whichever market owns its token, so a narrow per-event
window does not narrow what was looked at. The circularity is real; the union
pass is what defuses it — so a *single-event* scan, if anyone runs one, still
cannot prove its own edges.

### 6.5 Scope limits worth stating plainly

* The chain scan covers each market's **matched window**, so it cannot detect a
  tape missing whole days *outside* that window. That cannot affect a Net, which
  is computed only inside it.
* `popvote-2024` has no `start_ts`/`end_ts`, so a scan of it falls back to the
  tape's own extent — a weaker bound that cannot prove its own edges. The
  verifier labels that case rather than hiding it.
* `verify_routing.py` caps its sampling per event, so for the largest markets
  its verdict is about every log **checked**, not every log held.
* 30 of 36 markets are not chain-verified (§3).

---

## 7. The checks, and how to re-run them

Everything in this document is reproducible. None of these needs network access
except the two that read the chain.

```bash
# 114 tests, no network
python -m pytest -q

# per-event grades, Nets and the roll-up totals
python arb.py reliability --json-out events/_reliability.json \
                          --md-out notes/reliability.md

# each venue's tape against independent counters
python arb.py validate <slug>

# our Kalshi tape vs Kalshi's published reports
python arb.py verify-kalshi-report <slug>

# a Polymarket tape vs the chain            [needs an archive RPC endpoint]
python arb.py verify-poly-onchain <slug>

# did the one-pass sweep route every log to the right market's file?
python scripts/verify_routing.py

# does the scan cover every region where a missing trade could matter?
python scripts/check_scan_windows.py --swept    [needs an archive RPC endpoint]

# which events have genuine basis rather than a thin-day artifact
python scripts/basis_check.py

# completeness and accuracy audit across every event
python scripts/audit_events.py

# re-demonstrate that our matcher reproduces the reference run
python arb.py reference-match <slug>
```

Two further guarantees are structural rather than a command:

* **The assembler refuses to merge a tape it cannot prove complete.** Any
  coverage gap is refused; the one legitimate exception must be *declared* in
  the manifest with its reason, and only a declaration covering a hole in full
  excuses it (which is tested). An undeclared gap is indistinguishable later
  from a market that did not trade.
* **Verification is read from a ledger, never inferred from a file's
  existence.** §5.7 is what that rule costs when it is missing.

---

## 8. Where the detail lives

| document | what is in it |
|---|---|
| `notes/kalshi_published_reports.md` | the API-omission finding, the DST hole, the union builder |
| `notes/polymarket_onchain.md` | the chain method, throughput, granularity, the circularity measurement |
| `notes/polymarket_v2_migration.md` | the subgraph retirement, four traps that silently return wrong data |
| `notes/polymarket_validation.md` | the Gamma reconciliation and its tolerance |
| `notes/completeness_audit.md` | the cross-event completeness audit |
| `notes/reliability.md` | the per-event grade table, regenerated by `arb.py reliability` |
| `notes/sync_timing.md` | lead-lag timing and the 97s half-life |
| `notes/data_dictionary_polymarket.md` | the shared clean schema and three decode traps |
| `notes/catalog_pairing.md` | how market pairs were chosen, and the mismatch flags |
| `docs/arbitrage_matching_methodology.md` | the matcher, step by step, with worked examples |
