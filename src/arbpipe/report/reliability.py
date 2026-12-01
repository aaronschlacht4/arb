#!/usr/bin/env python
"""Grade every event's result by how much of it is independently established.

The point is to put the caveats NEXT TO the number instead of in a note
someone has to find. Each event gets a grade and the reasons for it, so a Net
is never quoted without its provenance.

What feeds a grade:

  * **Kalshi source.** A tape built from Kalshi's PUBLISHED trade reports --
    the exchange's own record, and demonstrably more complete than
    `/historical/trades`, which omits trades (see
    `notes/kalshi_published_reports.md`) -- counts as established. An
    API-only tape does not: it is faithful to an endpoint known to be short.
  * **Polymarket source.** A tape reconciled against Gamma and independently
    re-walked. Two of the presidential markets additionally have a second,
    independently collected tape agreeing to 0.01 of a share in 1.57 billion.
  * **Basis.** Whether the two contracts actually answer the same question on
    days both venues traded properly (`arbpipe.verify.basis`). A persistent
    liquid-day gap means the Net is not an arbitrage estimate, however clean
    the data is.
  * **Overlap.** A result resting on a handful of overlapping days is
    dominated by those days, whatever its gap looks like.

    python arb.py reliability
    python arb.py reliability --json-out events/_reliability.json
"""

import argparse
import csv
import json
import sys
from pathlib import Path

from arbpipe.eventlib import EVENTS_DIR, ROOT, load_event
from arbpipe.verify.basis import BASIS, analyse

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

# A liquid-day gap this wide is not basis to be noted, it is two different
# questions; the Net stops being an arbitrage estimate at all.
SEVERE_BASIS = 0.25
# Below this many overlapping days, whichever days are present dominate.
THIN_OVERLAP = 10


def net_of(ev):
    p = ev.results_dir / "results.txt"
    if not p.exists():
        return None
    for line in p.read_text(encoding="utf-8").splitlines():
        if line.startswith("Net:"):
            return float(line.split()[1])
    return None


def count_rows(path):
    if path is None or not path.exists():
        return 0
    with path.open(encoding="utf-8") as f:
        return sum(1 for _ in csv.reader(f)) - 1


_CHAIN = {}


def chain_ledger():
    """Events whose Polymarket tape has been CHECKED against the chain.

    Read from the ledger `arb.py verify-poly-onchain` writes, not inferred
    from whether a chain tape file exists: presidential-2024-v2 is verified
    against a borrowed tape and owns no file, and a leftover file would
    over-report. Only events recorded COMPLETE are counted.
    """
    if not _CHAIN:
        p = EVENTS_DIR / "_poly_onchain.json"
        try:
            rows = json.loads(p.read_text(encoding="utf-8"))
        except Exception:
            rows = {}
        _CHAIN["v"] = {k for k, v in rows.items() if v.get("complete")}
    return _CHAIN["v"]


def catalog_flags():
    """Contract-mismatch notes recorded when the pairs were built."""
    p = EVENTS_DIR / "_catalog.json"
    if not p.exists():
        return {}
    try:
        rows = json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        return {}
    out = {}
    if isinstance(rows, dict):
        rows = rows.get("rows", []) or rows.get("markets", [])
    for r in rows if isinstance(rows, list) else []:
        if not isinstance(r, dict):
            continue
        slug = r.get("slug") or r.get("event")
        if slug and (r.get("mismatch") or r.get("note")):
            out[slug] = r.get("note") or "contract mismatch flagged"
    return out


def grade(slug, flags):
    ev = load_event(slug)
    net = net_of(ev)
    if net is None:
        return None

    report_tape = ev.kalshi_report_clean_csv
    api_tape = ev.kalshi_clean_csv
    n_report = count_rows(report_tape) if report_tape.exists() else 0
    n_api = count_rows(api_tape) if api_tape.exists() else 0
    poly = ev.poly_clean_csv()
    poly_src = ("none" if poly is None else
                ("rpc" if "rpc" in poly.name else
                 ("dataapi" if "dataapi" in poly.name else "subgraph")))

    b = analyse(slug)
    reasons, caution, severe = [], [], []

    if report_tape.exists() and not n_api:
        # No API tape to compare against, so none of this was "recovered"
        # from an omission -- the whole leg comes from the reports.
        reasons.append(f"Kalshi entirely from the published reports "
                       f"({n_report:,} trades; no API tape to compare)")
    elif report_tape.exists():
        recovered = n_report - n_api
        if recovered > 0:
            reasons.append(f"Kalshi from published reports "
                           f"(+{recovered:,} trades the API omits)")
        else:
            reasons.append("Kalshi matches the published reports exactly")
    else:
        caution.append("Kalshi is API-only; not checked against the published "
                       "reports, which are known to contain trades the API "
                       "omits")

    # CHAIN VERIFICATION IS REPORTED, NOT GRADED ON -- deliberately, and the
    # asymmetry with Kalshi is the point. Kalshi's `/historical/trades` was
    # MEASURED to omit trades, so an API-only Kalshi tape carries a known
    # defect and earns a caution. Polymarket's Data API was measured against
    # the chain on presidential-2024 and came back COMPLETE: same transaction
    # set, same shares, same yes-priced volume. Treating "not yet
    # chain-verified" as a caution would equate a scope limit with a defect,
    # downgrade every event on identical evidence, and bury the events that
    # really are unreliable among them.
    chain_verified = slug in chain_ledger()
    if poly_src == "none":
        severe.append("no Polymarket tape")
    elif poly_src == "rpc":
        reasons.append("Polymarket from the CHAIN itself (CTF-Exchange "
                       "OrderFilled logs), the settlement record, with a true "
                       "logIndex fixing within-second order")
    elif chain_verified:
        reasons.append(f"Polymarket from {poly_src}, checked against the "
                       f"chain over the matched window")
    else:
        reasons.append(f"Polymarket from {poly_src}, reconciled against Gamma "
                       f"and independently re-walked; the Data API is complete "
                       f"against the chain where that has been measured, but "
                       f"not measured for this market")

    if b is None and net == 0:
        # Not an ungraded result: a MEASURED one. The two legs were merged
        # and matched and produced zero pairs, so the venues provably never
        # traded the same question at the same time. Grading that CAUTION
        # would imply a doubt that the run has already resolved.
        reasons.append("the two legs provably do not overlap in time: merged "
                       "and matched, zero pairs, Net 0")
    elif b is None:
        caution.append("no overlapping days to measure basis on")
    else:
        if b["days"] < THIN_OVERLAP:
            severe.append(f"only {b['days']} overlapping days, so those days "
                          f"dominate the whole result")
        worst = b["worst_gap_liquid"]
        if b["big_liquid"]:
            msg = (f"{len(b['big_liquid'])} liquid day(s) with a cross-venue "
                   f"gap over {BASIS} (worst {worst:.3f})")
            (severe if worst > SEVERE_BASIS else caution).append(msg)
        elif b["big_thin"]:
            reasons.append("worst gap is a thin-day artifact only; no liquid "
                           "day exceeds the basis threshold")
        else:
            reasons.append(f"no liquid day exceeds {BASIS} "
                           f"(worst {worst:.3f})")

    if slug in flags:
        severe.append(f"contract mismatch: {flags[slug]}")

    if severe:
        g = "UNRELIABLE"
    elif caution:
        g = "CAUTION"
    elif b is None:
        g = "NO OVERLAP"
    else:
        g = "SOLID"
    return {"slug": slug, "grade": g, "net": net,
            "kalshi_source": "published reports" if report_tape.exists() else "api",
            "kalshi_trades": n_report or n_api,
            "kalshi_recovered": (max(n_report - n_api, 0)
                                 if report_tape.exists() and n_api else 0),
            "kalshi_api_tape": bool(n_api),
            "poly_source": poly_src,
            "poly_chain_verified": chain_verified or poly_src == "rpc",
            "overlap_days": None if b is None else b["days"],
            "worst_liquid_gap": None if b is None else round(b["worst_gap_liquid"], 4),
            "established": reasons, "caution": caution, "severe": severe}


def dedupe(rows):
    """(kept, dropped) -- one row per DISTINCT MARKET, not per directory.

    Four event directories are really two markets: popvote-2024 and
    popvote-2024-v2 share a condition id, as do presidential-2024 and
    presidential-2024-v2. They are not near-duplicates; the merged tapes come
    out byte-identical in count (48,942 logs, 12,410 dups, same block span),
    because they are the same chain data read twice under two names.

    Summing Net over directories therefore counted those two markets twice
    and presented the total as if it rested on 38 independent results. There
    WAS a note saying so, which is not the same as not doing it: a reader who
    sums the column still gets the wrong number, and the note names its
    examples by hand so a third duplicate would not appear in it.

    Grouping is by condition id, read from event.json rather than guessed
    from the '-v2' in a slug -- a naming convention is not evidence, and the
    next duplicate may not be named that way.

    WHICH COPY SURVIVES IS CHOSEN BY EVIDENCE, not by name. The copy with an
    on-chain tape and the more complete Kalshi tape is kept, because the
    grade is a statement about how well established the result is and the
    richer copy is the one that claim is true of: presidential-2024 holds the
    RPC tape, presidential-2024-v2 only a Data API one.
    """
    groups = {}
    for r in rows:
        try:
            cid = (load_event(r["slug"]).poly_condition_id or "").lower()
        except Exception:
            cid = ""
        groups.setdefault(cid or f"__{r['slug']}", []).append(r)

    def evidence(r):
        return (bool(r["poly_chain_verified"]),
                r["poly_source"] == "rpc",
                r["kalshi_source"] == "published reports",
                r["kalshi_trades"] or 0,
                r["overlap_days"] or 0)

    kept, dropped = [], []
    for cid, g in groups.items():
        if len(g) == 1:
            kept.append(g[0])
            continue
        best = max(sorted(g, key=lambda r: r["slug"]), key=evidence)
        kept.append(best)
        for r in g:
            if r is not best:
                dropped.append((r, best["slug"], cid))
    return kept, dropped


def main():
    ap = argparse.ArgumentParser(description="per-event reliability grade")
    ap.add_argument("slugs", nargs="*")
    ap.add_argument("--json-out", type=Path)
    ap.add_argument("--md-out", type=Path)
    args = ap.parse_args()

    slugs = args.slugs or sorted(
        p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    flags = catalog_flags()
    rows = [r for r in (grade(s, flags) for s in slugs) if r]
    order = {"SOLID": 0, "NO OVERLAP": 1, "CAUTION": 2,
             "UNRELIABLE": 3}
    # One row per distinct market before anything is summed or counted.
    rows, dropped = dedupe(rows)
    rows.sort(key=lambda r: (order[r["grade"]], -abs(r["net"])))

    hdr = (f"{'event':<28}{'grade':<11}{'Net':>15}  {'kalshi source':<26}"
           f"{'poly':<9}{'chain':<7}{'days':>5}{'worst':>8}")
    print(hdr)
    print("-" * len(hdr))
    for r in rows:
        rec = f" +{r['kalshi_recovered']:,}" if r["kalshi_recovered"] else ""
        print(f"{r['slug']:<28}{r['grade']:<11}{r['net']:>15,.2f}  "
              f"{r['kalshi_source'] + rec:<26}{r['poly_source']:<9}"
              f"{('yes' if r['poly_chain_verified'] else '-'):<7}"
              f"{(r['overlap_days'] if r['overlap_days'] is not None else 0):>5}"
              f"{(r['worst_liquid_gap'] or 0):>8.3f}")

    by = {g: [r for r in rows if r["grade"] == g] for g in order}
    print()
    for g in order:
        tot = sum(r["net"] for r in by[g])
        print(f"{g:<12} {len(by[g]):>3} events   Net {tot:>16,.2f}")
    if dropped:
        # Named, not silently absent. A duplicate dropped without a word
        # looks like a market that was never collected at all.
        plural = "y" if len(dropped) == 1 else "ies"
        print(f"\n{len(dropped)} duplicate director{plural} excluded from the "
              f"totals above -- same condition id, so the same market "
              f"collected twice under two names:")
        for r, keeper, cid in sorted(dropped, key=lambda d: d[0]["slug"]):
            print(f"  {r['slug']:<28} duplicate of {keeper:<22}"
                  f"condition {cid[:12]}...")
        print(f"  {len(rows)} distinct market(s) in the totals, from "
              f"{len(rows) + len(dropped)} directories.")

    for g in ("UNRELIABLE", "CAUTION"):
        for r in by[g]:
            print(f"\n{r['grade']}  {r['slug']}  (Net {r['net']:,.2f})")
            for m in r["severe"] + r["caution"]:
                print(f"    - {m}")

    if args.json_out:
        args.json_out.write_text(json.dumps(rows, indent=2), encoding="utf-8")
        print(f"\nwrote {args.json_out}")
    if args.md_out:
        lines = ["# Per-event reliability", "",
                 "Generated by `arb.py reliability`. Grades: **SOLID** means "
                 "both tapes come from the most complete source available and "
                 "no liquid day shows a material cross-venue gap; **CAUTION** "
                 "means something is unverified or a mild basis is present; "
                 "**UNRELIABLE** means the Net should not be read as an "
                 "arbitrage estimate; **NO OVERLAP** means the two legs were "
                 "matched and produced zero pairs, so there is no arbitrage "
                 "to estimate rather than an unverified one.", "",
                 "| event | grade | Net | Kalshi source | Polymarket | overlap days | worst liquid gap |",
                 "|---|---|---|---|---|---|---|"]
        for r in rows:
            rec = f" (+{r['kalshi_recovered']:,})" if r["kalshi_recovered"] else ""
            lines.append(
                f"| `{r['slug']}` | **{r['grade']}** | {r['net']:,.2f} | "
                f"{r['kalshi_source']}{rec} | {r['poly_source']} | "
                f"{r['overlap_days']} | {r['worst_liquid_gap']} |")
        for g in ("UNRELIABLE", "CAUTION"):
            if not by[g]:
                continue
            lines += ["", f"## {g}", ""]
            for r in by[g]:
                lines.append(f"**`{r['slug']}`** (Net {r['net']:,.2f})")
                lines += [f"- {m}" for m in r["severe"] + r["caution"]]
                lines.append("")
        args.md_out.write_text("\n".join(lines) + "\n", encoding="utf-8")
        print(f"wrote {args.md_out}")


if __name__ == "__main__":
    main()
