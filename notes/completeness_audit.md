# Completeness and accuracy audit

Run 2026-11-26 across all 38 events, after a request to confirm every possible
trade was collected and everything double-checked. Reproduce with:

```
python scripts/audit_events.py --deep --max-refetch 1500000
python scripts/basis_check.py
```

## The hole this closes

`arbpipe.verify.validate` reconciles **Polymarket** share volume against Gamma,
an independent oracle. Its **Kalshi** checks were structural only: duplicate
ids, timestamp ordering, price bounds, and "newest trade matches the API head".

Kalshi pages **newest → oldest**. A fetch truncated at the OLD end therefore
still has a matching newest trade and passes every one of those checks. There
was no independent completeness test on the Kalshi side at all.

> **CORRECTED 2026-11-27.** The claim below -- that Kalshi exposes no second
> source -- was **wrong**, and the conclusion it supported ("If
> `/historical/trades` itself omitted trades, no check available here would
> reveal it") was wrong with it. Kalshi publishes every trade on the exchange
> daily in a public S3 bucket, and that source shows
> `/historical/trades` **does** omit trades. See
> `kalshi_published_reports.md`. The two endpoints below are still dead ends;
> the mistake was concluding from them that nothing else existed.

Two things were tried as a second Kalshi source and **do not work**:

- `/markets/trades?ticker=…` returns HTTP 200 with an **empty** trade list for
  settled markets. It serves live markets only. It is not a second source.
- `/series/{s}/markets/{t}/candlesticks` returns 404 for settled markets, and
  the `historical/markets` object carries `volume: null` and
  `open_interest: null`. There is no independent Kalshi volume figure to
  reconcile against.

So the check used instead is a **full independent re-walk**: page
`/historical/trades` from scratch and compare the resulting *trade set* —
every `trade_id`, with its contract count and price — against the tape on disk.
That catches truncation at either end, dropped pages, and silently altered
values.

## Result: Kalshi

| | |
|---|---|
| events re-paged | 36 |
| trade sets identical to a fresh API walk | **36 / 36** |
| trades on disk | **1,309,166** |
| trades re-paged from the API | **1,309,166** |
| difference | **0** |

Zero trades missing, zero extra, zero shared ids disagreeing on count or price.

## Result: Polymarket

Checks per event: raw line count equals the checkpoint's `written`; the
checkpoint says `done: true`; clean rows reconcile against raw; clean shares
against Gamma's `volumeNum`; and a flag for a raw tape that is an exact
multiple of the 1000-row page size, which is the signature of the v2 cursor
silently dropping the market filter.

- **34 / 34** checkpoints say `done: true`; **0** Kalshi checkpoints remain
  (that fetcher deletes its own on clean completion, so a leftover would mean a
  partial tape).
- Gamma ratio is **1.0000 ± 0.001 on every event but two**. The exceptions are
  `presidential-2024-harris` (1.0338) and `presidential-2024-v2` (1.0243) —
  our tapes *exceed* Gamma. A short fetch cannot add volume, and the
  presidential excess was already settled as Gamma under-reporting by
  collecting that market twice from independent sources (agreement to 0.01 of
  a share in 1.57 billion). See `polymarket_v2_migration.md`.
- **Independent re-fetch, trade-set comparison: every one of the
  34 Data-API tapes was re-walked from scratch and compared trade by
  trade — 4,648,166 raw rows, 0 trades on the API missing from our tapes.**
  The largest were done individually: `presidential-2024-v2` (2,359,913 rows),
  `presidential-2024-harris` (1,282,869) and `mamdani-nyc-mayor` (240,993) all
  matched exactly.

### A bug this audit had, and what it would have hidden

The first deep pass reported `presidential-2024-harris` as verified when it was
not. `poly_refetch` carried a hardcoded 400,000-row ceiling, so the comparison
stopped at 401,000 of that tape's 1,282,869 rows — and because the walk ended
without finding a discrepancy, the caller recorded a pass. A truncated check
reported success.

Fixed: the ceiling is now passed in explicitly, and a walk that hits it can no
longer report a pass — it raises a note saying the comparison covered only the
newest rows. Harris was then re-verified in full. The lesson is the same one
the fetchers already encode: **a check that stops early must never be allowed
to look like a check that passed.**

## Accuracy: telling liquidity artifacts apart from basis

`scripts/basis_check.py` splits each event's daily cross-venue price gap into
days where **both** venues traded at least 20 times ("liquid") and days where
one traded a handful ("thin"). A daily mean built from one trade is not a
price, and it makes the validator's min/max gap look alarming for no reason.

**Three events whose alarming gap is entirely a thin-day artifact** — the data
is fine and no cutoff is warranted:

| event | worst gap | caused by |
|---|---|---|
| `speaker-house-johnson` | +0.781 | a **single** Polymarket trade on 2024-11-06 |
| `texas-r-senate-primary` | −0.398 | a **single** Polymarket trade on 2025-07-10 |
| `texas-d-senate-primary` | −0.145 | a **single** Polymarket trade on 2025-11-13 |

**One event with genuine basis big enough to distrust its Net:**

`trump-visit-china` — gaps of **−0.357 and −0.351 on liquid days** (hundreds of
Kalshi and ~1,000 Polymarket trades), and only **5 overlapping days** in total,
so those two days dominate the match. This compounds a contract difference
already flagged in `catalog_pairing.md`: Kalshi resolves "before May 14 2026",
Polymarket "by May 15". **Treat its $9,136 as unreliable.**

Seven further events have 1-5 liquid days between 0.12 and 0.22
(`best-ai-model-2025` the most persistent at five days near −0.13, then
`tiktok-ban-may2025`, `best-ai-model-feb2026`, `treasury-sec-bessent`,
`eurovision-2026-bulgaria`, `next-pope-2025`, `tipping-point-2024`). Gaps that
size around a resolution are ordinary for these venues; they are recorded here
rather than cut, because choosing a window to improve a number is curve-fitting.

**Every core 2024 election event is clean** — worst liquid-day gap: Pennsylvania
0.053, Georgia 0.063, Nevada 0.076, Arizona 0.061, Wisconsin 0.040, Michigan
0.033, Virginia 0.034, Iowa 0.035, popvote 0.069, presidential 0.044.

## What is NOT independently verified

Honest limits of the above:

- `popvote-2024` and `presidential-2024` hold **subgraph** tapes, so the
  Polymarket half of this audit skips them. Both were reconciled when
  collected, and each has a `-v2` sibling collected from Data API v2 that
  agrees on share volume to 0.0004% and 0.0000% respectively — which is
  stronger evidence than this audit provides for any other event.
- `popvote-2024-biden` and `popvote-2024-kamala` are deliberate bounded slices
  with no Kalshi leg. Incompleteness is their design, not a defect.
- The Kalshi re-walk proves our tape equals **what the endpoint serves** --
  and that is all it proves. It does NOT prove the endpoint is complete.
  **It is not:** Kalshi's published trade reports carry trades
  `/historical/trades` never returns. This bullet originally went on to claim
  no check could reveal that, "because Kalshi exposes no second source". That
  was false. See `kalshi_published_reports.md` for the source, the method and
  the measured shortfall.
