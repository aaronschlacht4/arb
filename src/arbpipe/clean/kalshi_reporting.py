#!/usr/bin/env python
"""Build a Kalshi clean tape from Kalshi's PUBLISHED TRADE REPORTS.

WHY THIS EXISTS. `/historical/trades` omits trades. Measured, not suspected:
on 2024-10-31 the endpoint serves 9,509 trades / 10,604,350 contracts for
PRES-2024-DJT, while Kalshi's own published `trade_data_2024-10-31.json`
carries 10,816 / 11,477,949 -- and that higher figure is corroborated exactly
by `market_data_2024-10-31.json`'s `daily_volume`, a separate file. Two
published Kalshi files agree with each other and disagree with the API. Our
API-sourced tape matches the API to the trade, so the collection was faithful;
the endpoint is the thing that is short. Re-walking the API, as the earlier
audit did, cannot reveal this.

So the published reports are the source of record, and this builds the tape
from them.

WHAT THE REPORTS DO NOT CARRY: no `trade_id`, and no taker side. Both are
handled rather than papered over:

  * trade ids   -- a report row that MATCHES an API row on
                   (timestamp, contracts, price) inherits that row's real
                   trade_id and its outcome/side. Only genuinely new rows get
                   a synthetic `report:<ticker>:<epoch>:<n>` id. The merge
                   sorts on (timestamp, id), so reusing real ids keeps the
                   ordering of existing trades intact and leaves any change in
                   a Net attributable to the added trades alone.
  * taker side  -- left empty on added rows. This costs nothing in the
                   arbitrage: `arbitrage.match` derives `kalshi_side` and
                   `poly_side` from the two venues' PRICES
                   (`ps, ks = ("NO","YES") if p["yes"] > k["yes"] else ...`).
                   The tape's own side field is echoed into matched_trades as
                   a label and never steers a match.

SAFETY. The tape is written only if EVERY day of the market's lifetime is
present in the report cache. A partially cached market would otherwise yield
a tape that looks complete and silently omits months -- the same failure the
audit bug taught: a job that stops early must never look like one that
finished.

    python arb.py build-kalshi-report <slug> [...]
    python arb.py build-kalshi-report --all
"""

import argparse
import csv
import gzip
import json
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

from arbpipe.clean.kalshi import FIELDS
from arbpipe.eventlib import EVENTS_DIR, load_event
from arbpipe.verify.kalshi_reporting import (cache_path, cache_tickers,
                                             day_span)

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass


def read_api_tape(path):
    """{(ts, qty, price_cents): [row, ...]} from the API-sourced clean tape."""
    idx = defaultdict(list)
    if not path.exists():
        return idx
    with path.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            key = (int(r["unix_ts"]), float(r["quantity"]),
                   round(float(r["yes_price"]) * 100))
            idx[key].append(r)
    return idx


def read_reports(ticker, days):
    """Every published report row for one ticker, over the given days."""
    out = []
    missing = []
    for day in days:
        p = cache_path(day)
        if not p.exists():
            missing.append(day)
            continue
        with gzip.open(p, "rt", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                o = json.loads(line)
                if o.get("ticker_name") != ticker:
                    continue
                out.append((int(datetime.fromisoformat(o["create_ts"]).timestamp()),
                            float(o["contracts_traded"]), int(o["price"])))
    return out, missing


def build(slug, dry_run=False):
    ev = load_event(slug)
    cfg = json.loads((EVENTS_DIR / slug / "event.json").read_text(encoding="utf-8"))
    if not ev.kalshi_ticker:
        return None
    days, derived = day_span(ev, cfg)
    rep, missing = read_reports(ev.kalshi_ticker, days)
    if missing:
        return {"slug": slug, "status": "INCOMPLETE CACHE",
                "missing_days": len(missing),
                "first_missing": missing[0], "last_missing": missing[-1],
                "n_report": len(rep), "n_api": 0, "n_added": 0,
                "window_from_tape": derived}

    covered = cache_tickers()
    if covered is not None and ev.kalshi_ticker not in covered:
        # "no rows" here would mean "never extracted", not "never traded"
        return {"slug": slug, "status": "TICKER NOT IN CACHE",
                "n_report": len(rep), "n_api": 0, "n_added": 0,
                "window_from_tape": derived}

    api = read_api_tape(ev.kalshi_clean_csv)
    n_api = sum(len(v) for v in api.values())
    if not rep and not n_api:
        return {"slug": slug, "status": "NO TRADES IN EITHER SOURCE",
                "n_report": 0, "n_api": 0, "n_added": 0,
                "window_from_tape": derived}

    rows, added, per_ts = [], 0, defaultdict(int)
    for ts, qty, px in sorted(rep):
        bucket = api.get((ts, qty, px))
        if bucket:
            rows.append(bucket.pop())          # inherit the real trade_id
            continue
        per_ts[ts] += 1
        added += 1
        yes = px / 100.0
        rows.append({
            "venue": "kalshi",
            "timestamp": datetime.fromtimestamp(ts, timezone.utc).isoformat(),
            "unix_ts": ts,
            "trade_id": f"report:{ev.kalshi_ticker}:{ts}:{per_ts[ts]}",
            "outcome": "",                     # reports carry no taker side
            "side": "",
            "price": f"{yes:.2f}",
            "quantity": qty,
            "notional_usd": f"{yes * qty:.2f}",
            "yes_price": f"{yes:.2f}",
            "tx_hash": "", "maker": "", "taker": "", "is_block_trade": "",
        })

    # Anything the API knew that the published reports do not list. Kept, not
    # dropped: a trade only one source has is a finding, not noise.
    leftover = [r for v in api.values() for r in v]
    rows.extend(leftover)
    rows.sort(key=lambda r: (int(r["unix_ts"]), str(r["trade_id"])))

    out = ev.kalshi_report_clean_csv
    if not dry_run:
        out.parent.mkdir(parents=True, exist_ok=True)
        with out.open("w", newline="", encoding="utf-8") as fh:
            w = csv.DictWriter(fh, fieldnames=FIELDS, extrasaction="ignore")
            w.writeheader()
            w.writerows(rows)
    return {"slug": slug, "status": "ok", "days": len(days),
            "n_report": len(rep), "n_api": n_api, "n_added": added,
            "n_api_only": len(leftover), "n_out": len(rows),
            "contracts": sum(float(r["quantity"]) for r in rows),
            "window_from_tape": derived, "path": str(out)}


def main():
    ap = argparse.ArgumentParser(description="Build Kalshi clean tapes from "
                                             "Kalshi's published trade reports.")
    ap.add_argument("slugs", nargs="*")
    ap.add_argument("--all", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    slugs = args.slugs
    if args.all or not slugs:
        slugs = sorted(p.parent.name for p in EVENTS_DIR.glob("*/event.json"))

    res = []
    for s in slugs:
        try:
            r = build(s, args.dry_run)
        except Exception as e:
            r = {"slug": s, "status": f"ERROR {type(e).__name__}: {e}"}
        if r:
            res.append(r)

    hdr = (f"{'event':<28}{'report':>9}{'api':>9}{'added':>8}"
           f"{'api-only':>10}{'out':>9}  status")
    print(hdr)
    print("-" * len(hdr))
    built = 0
    for r in res:
        if r["status"] != "ok":
            extra = ""
            if r.get("missing_days"):
                extra = (f" ({r['missing_days']} days uncached, "
                         f"{r['first_missing']}..{r['last_missing']})")
            print(f"{r['slug']:<28}{r.get('n_report', 0):>9,}{'':>9}{'':>8}"
                  f"{'':>10}{'':>9}  {r['status']}{extra}")
            continue
        built += 1
        print(f"{r['slug']:<28}{r['n_report']:>9,}{r['n_api']:>9,}"
              f"{r['n_added']:>8,}{r['n_api_only']:>10,}{r['n_out']:>9,}  ok")
    print(f"\n{built}/{len(res)} report-sourced tapes written")
    tot_add = sum(r.get("n_added", 0) for r in res if r["status"] == "ok")
    print(f"trades recovered that the trading API never served: {tot_add:,}")


if __name__ == "__main__":
    main()
