# Pairing the supplied market list

A list of ~54 Polymarket/Kalshi market pairs was supplied on 2026-11-26. This
records what became an event, what did not, and **why** — because the "why" is
the part that matters: a pair whose two legs do not settle on the same question
will still produce a confident-looking Net, and that number is worthless.

Working files (all derived, regenerable, not part of the pipeline):

```
events/_catalog.json    the supplied list, transcribed
events/_discovery.json  API lookups for each row
events/_pairs.json      the rows that resolved to a (ticker, condition id) pair
scripts/run_catalog.py  creates and runs an event per pair; idempotent
```

## How a row becomes an event

1. **Kalshi**: `/historical/markets?tickers=<T>` for an explicit ticker.
   Where the list gave none, `/series?category=…` builds a title index, then
   `/historical/markets?series_ticker=<S>` lists that series' settled markets.
   **Settled markets are only on the `historical` tier** — plain `/markets`
   returns 0 for almost all of these, which is the single biggest trap here.
2. **Polymarket**: `/events?slug=<s>&closed=true` for a known slug, else
   `/public-search?q=…`. `closed=true` is required or a settled market looks
   like it does not exist.
3. **Pick the right side.** For a multi-market event the correct market is
   routinely **not** the highest-volume one. Pennsylvania's *Democrat* market
   outtraded the *Republican* market we needed to match `PRESPARTYPA-24-R`.
   Selection is therefore by explicit substring per row, never by volume.
4. **Cross-check the resolutions.** Kalshi's `result` must equal Polymarket's
   `outcomePrices`. `arbpipe.resolve` refuses the pair on a mismatch, so this
   is enforced twice.

## Rejected: the two legs are not the same question

These were deliberately **not** run. Each would have produced a plausible Net
built on a false premise.

| row | why it is not a pair |
|---|---|
| `gop-house-seats` | Polymarket markets are **exact** seat counts (220, 224, 227…) resolved from the 2024 election; Kalshi `RHOUSESEATS-25-*` are **5-wide buckets** (215-219, 225-229…) measured on **Feb 1 2025**, after vacancies. Different quantity, different date. |
| `popvote-margin` | The list pairs Polymarket's 1%-2% bucket with a Kalshi 0.00-0.99% bucket. Adjacent, non-overlapping buckets. |
| `starmer-out` | Polymarket window is 2025; the supplied Kalshi ticket is `26JUN23`. Different horizons. |
| `khamenei-out-feb2026` | Polymarket resolves on Feb 28 2026; the only settled Kalshi market is `KXLEAVESUPREMELEADER-26JAN` (before Jan 2026). |
| `epstein-files-dec2025` | Polymarket asks whether files are **released** by a date; Kalshi's settled `KXEPSTEINFILES-28-*` horizons are 2027/2028, and its other Epstein series ask who is **named**. No common question. |
| `canada-pm-carney` | Polymarket names the **person** (Carney); the supplied Kalshi contract resolves on the **Liberal party**. (The party-level pair is run separately as `canada-next-govt`.) |
| `trump-pardons-100d` | The supplied Kalshi ticker is "any Jan 6th protestor"; Polymarket's markets are per-named-person (Ulbricht, SBF, …). No Polymarket market for the Kalshi question. |

## Rejected: no counterpart market exists

| row | what was searched |
|---|---|
| `pennsylvania-margin`, `electoral-college-margin`, `swing-states-count`, `presidency-plus-popvote` | No Kalshi series for these 2024 derived quantities, under any name tried. Polymarket carried them; Kalshi appears not to have listed them. |
| `romania-pres-dan` | Kalshi has Romanian **PM** series (`KXNEXTROMANIAPM`, `KXBOLOJANOUT`), not a presidential one. |
| `iran-next-supreme-leader` | No Kalshi successor series found. |
| `xi-out-2025` | Kalshi has Xi *visit* and *successor* series, nothing on leaving office in 2025. |
| `google-top-search-2025` | No Kalshi "Year in Search" series. |
| `spotify-top-artist-2025` | `KXSPOTIFYTOP-25-*` resolves on **dates** ("Before September"), not on which artist. Polymarket's markets are per-artist. Not comparable. |
| `leave-trump-admin-2025` | A roster on both venues. Would need one event per person, not one event. |
| `bitcoin-100k-2025` | No single Kalshi $100k-in-2025 market found in the series index; the near matches are MicroStrategy/Treasury/reserve questions. |

## A pairing worth noting

`treasury-sec-bessent` pairs Kalshi `KXSECTREASURY-26DEC31-SB` ("Next Secretary
of the Treasury") with Polymarket "Will Trump **nominate** Scott Bessent for
Treasury Secretary?". Nomination and confirmation are not the same event, even
though both resolved YES here. The Net is reported but treat it as the weakest
pair in the set.

`trump-visit-china` pairs Kalshi "before May 14 2026" with Polymarket "by May
15" — one day apart. `iowa-2024` and `nevada-2024` were supplied in the list as
*margin* markets but both links point at the *winner* market, which is what was
actually run.

## Adding more

```
python scripts/run_catalog.py --only <id>        # one row
python scripts/run_catalog.py --include-mismatch # run the rejected ones anyway
```

`--include-mismatch` exists for inspection only. Any Net it produces is not a
cross-venue arbitrage estimate, because the two legs do not settle together.

## Results

29 events built, validated and matched. Every Net is an UPPER BOUND
(see `docs/arbitrage_matching_methodology.md`); `non-pol` marks the rows from
the list that are not political.

| event | Kalshi ticker | poly shares | matches | Net | |
|---|---|---:|---:|---:|---|
| `maduro-out-jan2026` | `KXMADUROOUT-NMAD-26FEB01` | 10,966,929 | 7,695 | $101,383 |  |
| `pennsylvania-2024` | `PRESPARTYPA-24-R` | 12,519,682 | 16,334 | $81,789 |  |
| `tiktok-ban-may2025` | `TIKTOKBAN-25APR30` | 119,653,358 | 14,504 | $76,271 |  |
| `canada-next-govt` | `KXCANCOALITION-30-LMINOR` | 4,811,448 | 5,030 | $68,889 |  |
| `michigan-2024` | `PRESPARTYMI-24-R` | 8,427,215 | 14,845 | $67,016 |  |
| `arizona-senate-2024` | `SENATEAZ-24-D` | 6,754,634 | 7,816 | $63,141 |  |
| `iowa-2024` | `PRESPARTYIA-24-R` | 3,302,883 | 6,891 | $54,746 |  |
| `nevada-2024` | `PRESPARTYNV-24-R` | 6,181,382 | 8,443 | $52,036 |  |
| `texas-r-senate-primary` | `KXSENATETXR-26-KP` | 5,465,464 | 26,302 | $51,649 |  |
| `georgia-2024` | `PRESPARTYGA-24-R` | 6,457,569 | 8,734 | $47,691 |  |
| `dni-gabbard` | `KXDNI-26DEC31-TG` | 5,257,374 | 11,557 | $47,527 |  |
| `honduras-pres-2025` | `KXHONDURASPRES-25-NASF` | 7,902,410 | 20,179 | $47,151 |  |
| `virginia-2024` | `PRESPARTYVA-24-D` | 4,684,337 | 3,562 | $34,896 |  |
| `eurovision-2026-bulgaria` | `KXEUROVISION-26-BUL` | 6,729,770 | 5,160 | $33,065 | non-pol |
| `best-ai-model-2025` | `KXLLM1-25DEC31-GOOG` | 4,201,493 | 20,970 | $27,059 | non-pol |
| `us-recession-2025` | `RECSSNBER-25` | 11,734,512 | 8,215 | $25,938 | non-pol |
| `next-pope-2025` | `KXNEXTPOPE-35-RPRE` | 1,415,174 | 827 | $23,437 |  |
| `wisconsin-2024` | `PRESPARTYWI-24-R` | 4,183,199 | 5,015 | $23,413 |  |
| `best-ai-model-feb2026` | `KXLLM1-26FEB28-A` | 3,765,478 | 8,266 | $21,972 | non-pol |
| `nobel-peace-2025` | `KXNOBELPEACE-25-MARI` | 2,243,006 | 3,276 | $21,248 |  |
| `treasury-sec-bessent` | `KXSECTREASURY-26DEC31-SB` | 982,379 | 4,954 | $20,605 |  |
| `texas-d-senate-primary` | `KXSENATETXD-26-JTAL` | 3,532,610 | 13,532 | $18,971 |  |
| `wisconsin-closest` | `CLOSESTSTATE-24-WI` | 495,098 | 2,364 | $18,498 |  |
| `hungary-pm-magyar` | `KXNEXTHUNGARYPM-26MAY01-PMAG` | 24,555,476 | 8,897 | $12,993 |  |
| `speaker-house-johnson` | `KXSPEAKER-MJ` | 2,104,865 | 6,112 | $12,667 |  |
| `tipping-point-2024` | `TIPPINGPOINT-24-PA` | 1,458,524 | 2,224 | $12,517 |  |
| `trump-visit-china` | `KXTRUMPCHINA-26MAY09-MAY14` | 15,068,494 | 1,891 | $9,136 |  |
| `game-of-the-year-2025` | `KXGAMEAWARDS-2025-COB` | 1,578,160 | 4,867 | $5,099 | non-pol |
| `fed-chair-confirmed-warsh` | `KXFEDCHAIRCONFIRM-KWAR` | 14,412,258 | 4,094 | $2,726 |  |

All validations passed. These are small, thin markets next to the presidential
pair, so the Nets are correspondingly small and the matcher has far fewer
trades to work with - `next-pope-2025` has only 416 Kalshi rows. Treat the
thinnest of them as indicative rather than measured.
