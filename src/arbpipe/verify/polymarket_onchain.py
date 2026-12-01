#!/usr/bin/env python
"""Check Polymarket's API-derived tapes against the CHAIN, the settlement record.

WHY THIS IS THE ONLY REAL CHECK. Kalshi's published reports showed that an
exchange's own trading API can quietly serve fewer trades than the exchange
actually matched, and that re-walking that same API can never reveal it. The
Polymarket equivalent of "a second source" is not another API: it is the
CTF-Exchange `OrderFilled` logs on Polygon, which are the settlement itself
rather than an index built over it.

GRANULARITY, WHICH MUST BE HANDLED BEFORE ANYTHING ELSE. One economic trade
emits several `OrderFilled` logs -- one per matched MAKER order, plus one
AGGREGATE log for the taker's whole order (its `taker` topic is the Exchange
address). The three sources therefore disagree on ROW COUNT by design:

  * on-chain tape       -- maker fills (the cleaner drops the aggregate)
  * Goldsky subgraph    -- maker fills, so row-comparable with the chain
  * Polymarket Data API -- taker aggregates, so NOT row-comparable

Measured on presidential-2024: the subgraph holds 2,749,706 rows and the Data
API 2,359,913 for the same market, and the first trade of both is the same
transaction at the same second and price -- 200 shares / $84 in one,
238.095237 shares / $100 in the other. Neither is wrong. A verifier comparing
row counts would report a 390k-trade "defect" that does not exist.

So the comparison runs on keys that survive the difference:

  1. TRANSACTION SETS. Every `tx_hash` is present in all three sources
     regardless of how finely each splits the trade inside it. A transaction
     on-chain but absent from a tape is an omission, full stop.
  2. SHARE AND USDC VOLUME PER DAY. Aggregation-invariant: splitting a trade
     into fills cannot change either total.

THE WINDOW. A scan covers an event's matched window, not the whole tape, so
the comparison is confined to [start_ts, end_ts] -- the interval the scan was
padded to cover completely. Comparing over the whole tape would report every
unscanned day as missing from the chain.

WHICH TAPES. Deliberately NOT `ev.poly_clean_csv()`: that now PREFERS the
on-chain tape, so it would hand back the chain and compare it with itself.
The Data API and subgraph tapes are addressed directly.

    python arb.py verify-poly-onchain presidential-2024
"""

import argparse
import csv
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from arbpipe.eventlib import EVENTS_DIR, load_event

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

csv.field_size_limit(10_000_000)


def day(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")


def read_tape(path, lo, hi):
    """Transactions and per-day share, YES-notional and USDC volume.

    THREE volume measures, because they fail independently:

      * shares -- aggregation-invariant.
      * yes_notional (quantity * yes_price) -- aggregation-invariant AND
        invariant to how a source labels the two complementary outcomes. This
        is the one the arbitrage depends on, because `arbitrage.match` prices
        everything off `yes_price`.
      * usdc (notional_usd) -- the actual dollars, and the one measure the
        sources genuinely disagree on, for a reason that is a convention and
        not an error. See the module docstring.
    """
    txs = set()
    shares = defaultdict(float)
    yes_notional = defaultdict(float)
    usdc = defaultdict(float)
    rows = 0
    with path.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            ts = int(r["unix_ts"])
            if ts < lo or ts > hi:
                continue
            rows += 1
            txs.add(r["tx_hash"].lower())
            d = day(ts)
            q = float(r["quantity"])
            shares[d] += q
            yes_notional[d] += q * float(r["yes_price"])
            usdc[d] += float(r["notional_usd"])
    return {"txs": txs, "shares": shares, "yes_notional": yes_notional,
            "usdc": usdc, "rows": rows}


def source_of(path):
    if "rpc" in path.name:
        return "chain"
    if "dataapi" in path.name:
        return "dataapi"
    if "subgraph" in path.name:
        return "subgraph"
    return path.name


def one(chain, path, lo, hi, tol, edges_unprovable=False):
    """Compare one API-derived tape against the already-read chain tape.

    `edges_unprovable` says the window IS the chain tape's own extent, because
    the event has no matched window. That comparison is circular: a chain tape
    that stops early is then only ever checked inside its own span, so it
    cannot fail, and the verdict it earns is meaningless where it matters
    most. trump-visit-china passed COMPLETE this way while its chain tape
    ended at block 86,126,856 -- the point where that market's trading moved
    to an exchange this project does not scan -- and the clean verdict then
    promoted the chain tape to the Net's source and took the event from
    $9,135.81 to a Net of 0.00 on zero matches.

    So in that case, count what the API tape holds OUTSIDE the chain's extent
    and refuse to call the tape complete when there is anything there.
    """
    tape = read_tape(path, lo, hi)
    outside_rows = outside_txs = 0
    if edges_unprovable:
        full = read_tape(path, 0, 1 << 62)
        outside_rows = full["rows"] - tape["rows"]
        outside_txs = len(full["txs"] - tape["txs"])
    only_chain = chain["txs"] - tape["txs"]
    only_tape = tape["txs"] - chain["txs"]

    def rel(a, b):
        return abs(a - b) / max(a, b, 1.0)

    days = sorted(set(chain["shares"]) | set(tape["shares"]))
    off_sh, off_yn, off_usdc = [], [], []
    for d in days:
        cs, ts_ = chain["shares"].get(d, 0.0), tape["shares"].get(d, 0.0)
        cy, ty = chain["yes_notional"].get(d, 0.0), tape["yes_notional"].get(d, 0.0)
        cu, tu = chain["usdc"].get(d, 0.0), tape["usdc"].get(d, 0.0)
        if rel(cs, ts_) > tol:
            off_sh.append((d, cs, ts_))
        if rel(cy, ty) > tol:
            off_yn.append((d, cy, ty))
        if rel(cu, tu) > tol:
            off_usdc.append((d, cu, tu))

    # A tape is COMPLETE when it holds the same trades and the same priced
    # volume the chain does. A notional_usd convention difference is reported
    # separately and does NOT make a tape incomplete: it cannot move a Net,
    # because the arbitrage prices everything off yes_price.
    complete = not (only_chain or only_tape or off_sh or off_yn)
    verdict = "COMPLETE" if complete else "INCOMPLETE"
    if complete and off_usdc:
        verdict = "COMPLETE (notional_usd convention differs)"
    if outside_rows and verdict.startswith("COMPLETE"):
        verdict = (f"UNPROVEN ({outside_rows:,} API trades lie outside the "
                   f"chain's own extent, which is the only window available)")
    return {
        "source": source_of(path),
        "outside_rows": outside_rows, "outside_txs": outside_txs,
        "rows": tape["rows"], "txs": len(tape["txs"]),
        "txs_only_chain": len(only_chain), "txs_only_tape": len(only_tape),
        "sample_only_chain": sorted(only_chain)[:5],
        "sample_only_tape": sorted(only_tape)[:5],
        "shares": sum(tape["shares"].values()),
        "yes_notional": sum(tape["yes_notional"].values()),
        "usdc": sum(tape["usdc"].values()),
        "days": len(days),
        "days_off_shares": len(off_sh),
        "days_off_yes_notional": len(off_yn),
        "days_off_usdc": len(off_usdc),
        "worst_shares": sorted(off_sh, key=lambda r: -abs(r[1] - r[2]))[:3],
        "worst_yes_notional": sorted(off_yn, key=lambda r: -abs(r[1] - r[2]))[:3],
        "worst_usdc": sorted(off_usdc, key=lambda r: -abs(r[1] - r[2]))[:3],
        "verdict": verdict,
    }


def chain_tape_for(ev, donor_slug):
    """The chain tape for this event, possibly borrowed from another event.

    Two events can be the SAME Polymarket market held twice -- e.g.
    presidential-2024 and -v2 share a condition id, token ids, exchange and
    window, differing only in which API the tape came from. One scan is
    therefore ground truth for both, and copying the chain tape into the
    second event is the wrong way to use it: that would overwrite the
    independently collected tape this check exists to examine, and collapse
    two cross-checking events into duplicates.

    So the tape is borrowed, and only after the markets are proven identical.
    """
    if donor_slug is None:
        return ev.poly_rpc_clean_csv, None
    donor = load_event(donor_slug)
    keys = ("polymarket_condition_id", "polymarket_token_ids",
            "polymarket_exchange")
    for k in keys:
        if ev.cfg.get(k) != donor.cfg.get(k):
            raise SystemExit(f"refusing to borrow a chain tape from "
                             f"{donor_slug}: {k} differs")
    if (ev.start_ts, ev.end_ts) != (donor.start_ts, donor.end_ts):
        raise SystemExit(f"refusing to borrow a chain tape from "
                         f"{donor_slug}: the matched windows differ")
    return donor.poly_rpc_clean_csv, donor_slug


def compare(slug, tol=0.01, chain_from=None):
    ev = load_event(slug)
    chain_path, borrowed = chain_tape_for(ev, chain_from)
    if not chain_path.exists():
        return {"slug": slug, "status": "NO ON-CHAIN TAPE"}

    others = [p for p in (ev.poly_dataapi_clean_csv, ev.poly_subgraph_clean_csv)
              if p.exists()]
    if not others:
        return {"slug": slug, "status": "NO API TAPE TO CHECK AGAINST"}

    lo, hi = ev.start_ts, ev.end_ts
    if not (lo and hi):
        # No matched window: fall back to what the scan actually covered, and
        # say so -- that cannot detect truncation at the scan's own edges.
        with chain_path.open(encoding="utf-8") as fh:
            ts = [int(r["unix_ts"]) for r in csv.DictReader(fh)]
        lo, hi = min(ts), max(ts)
        window = "chain extent (no matched window; edges unprovable)"
    else:
        window = "event matched window"

    chain = read_tape(chain_path, lo, hi)
    return {
        "slug": slug, "status": "ok", "window": window,
        "chain_borrowed_from": borrowed,
        "from": day(lo), "to": day(hi),
        "rows_chain": chain["rows"], "txs_chain": len(chain["txs"]),
        "shares_chain": sum(chain["shares"].values()),
        "yes_notional_chain": sum(chain["yes_notional"].values()),
        "usdc_chain": sum(chain["usdc"].values()),
        "against": [one(chain, p, lo, hi, tol,
                        edges_unprovable=window.startswith("chain extent"))
                    for p in others],
    }


def main():
    ap = argparse.ArgumentParser(description="check Polymarket's API-derived "
                                             "tapes against the chain")
    ap.add_argument("slugs", nargs="*")
    ap.add_argument("--tol", type=float, default=0.01,
                    help="per-day relative tolerance (default 0.01 = 1 pct)")
    ap.add_argument("--chain-from", metavar="SLUG",
                    help="borrow the on-chain tape from another event that "
                         "holds the SAME market (same condition id, token "
                         "ids, exchange and window; refused otherwise)")
    ap.add_argument("--json-out", type=Path)
    args = ap.parse_args()

    slugs = args.slugs or sorted(
        p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    res = [compare(s, args.tol, args.chain_from) for s in slugs]
    res = [r for r in res if r["status"] != "NO ON-CHAIN TAPE"]
    if not res:
        raise SystemExit("no event has an on-chain tape yet "
                         "(arb.py fetch-poly-rpc <slug> --window, then "
                         "arb.py clean-poly-rpc <slug>)")

    for r in res:
        print()
        print(f"=== {r['slug']}")
        if r["status"] != "ok":
            print(f"    {r['status']}")
            continue
        print(f"    window  {r['from']}..{r['to']}  ({r['window']})")
        if r.get("chain_borrowed_from"):
            print(f"    chain tape borrowed from {r['chain_borrowed_from']} "
                  f"(same condition id, tokens, exchange and window)")
        print(f"    {'CHAIN':<9}{r['rows_chain']:>12,} rows  "
              f"{r['txs_chain']:>10,} txs  "
              f"{r['shares_chain']:>18,.2f} shares  "
              f"yes-notional ${r['yes_notional_chain']:>15,.2f}  "
              f"usdc ${r['usdc_chain']:>15,.2f}")
        for a in r["against"]:
            print(f"    {a['source']:<9}{a['rows']:>12,} rows  "
                  f"{a['txs']:>10,} txs  {a['shares']:>18,.2f} shares  "
                  f"yes-notional ${a['yes_notional']:>15,.2f}  "
                  f"usdc ${a['usdc']:>15,.2f}")
            print(f"        txs only on chain (tape omissions): "
                  f"{a['txs_only_chain']:,}")
            for t in a["sample_only_chain"]:
                print(f"            {t}")
            print(f"        txs only in tape (not on chain)   : "
                  f"{a['txs_only_tape']:,}")
            for t in a["sample_only_tape"]:
                print(f"            {t}")
            print(f"        of {a['days']} days, outside tolerance: "
                  f"shares {a['days_off_shares']}, "
                  f"yes-notional {a['days_off_yes_notional']}, "
                  f"usdc {a['days_off_usdc']}")
            for label, key in (("shares", "worst_shares"),
                               ("yes-notional", "worst_yes_notional"),
                               ("usdc", "worst_usdc")):
                for d, c, t in a[key]:
                    print(f"            {label:<13}{d}  chain {c:>16,.2f}  "
                          f"tape {t:>16,.2f}  ({c - t:>+14,.2f})")
            if a.get("outside_rows"):
                print(f"        OUTSIDE the chain's extent: "
                      f"{a['outside_rows']:,} API trade(s) in "
                      f"{a['outside_txs']:,} tx(s) -- the chain tape stops "
                      f"before the API tape does, and with no matched window "
                      f"there is nothing independent to prove it should")
            print(f"        verdict: {a['verdict']}")

    # RECORD the verdicts, rather than let a later reader infer verification
    # from whether a chain tape file happens to sit in the event directory.
    # presidential-2024-v2 is verified by a BORROWED tape and has no file of
    # its own, so inference would under-report it; and a stale file would
    # over-report. Merged, so verifying one event never drops another's record.
    ledger = EVENTS_DIR / "_poly_onchain.json"
    try:
        known = json.loads(ledger.read_text(encoding="utf-8"))
    except Exception:
        known = {}
    for r in res:
        if r["status"] != "ok":
            continue
        known[r["slug"]] = {
            "window": f"{r['from']}..{r['to']}",
            "window_kind": r["window"],
            "chain_borrowed_from": r.get("chain_borrowed_from"),
            "verdicts": {a["source"]: a["verdict"] for a in r["against"]},
            "complete": all(a["verdict"].startswith("COMPLETE")
                            for a in r["against"]),
        }
    ledger.write_text(json.dumps(known, indent=2, sort_keys=True),
                      encoding="utf-8")
    print()
    print(f"recorded {len(res)} verdict(s) in {ledger}")

    if args.json_out:
        args.json_out.write_text(json.dumps(res, indent=2, default=list),
                                 encoding="utf-8")
        print(f"wrote {args.json_out}")


if __name__ == "__main__":
    main()
