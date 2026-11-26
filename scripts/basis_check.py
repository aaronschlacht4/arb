#!/usr/bin/env python
"""Separate LIQUIDITY ARTIFACTS from genuine BASIS in each event's price gap.

A large cross-venue price gap means one of two very different things:

  * a day where one venue traded once or twice, so its "daily price" is not a
    price at all. Harmless to the dataset, but it makes the validator's
    min/max gap look alarming.
  * a gap that persists on days when BOTH venues traded properly. That is
    basis: the two contracts are not answering the same question, and any Net
    computed across those days is not an arbitrage estimate.
    See notes/polymarket_v2_migration.md, "start_ts is not optional".

Only the second kind is a problem. This reports them apart, so a window cutoff
is applied for a stated reason instead of to make a number look better.

    python scripts/basis_check.py              # all events
    python scripts/basis_check.py <slug> ...
"""
import csv
import sys
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8", errors="replace")

MIN_TRADES = 20      # below this, a daily mean is not a price
BASIS = 0.12         # gap we would not accept as noise on a liquid day


def day(ts):
    return datetime.fromtimestamp(int(ts), timezone.utc).strftime("%Y-%m-%d")


def series(path, lo=None, hi=None):
    out = defaultdict(list)
    with path.open(encoding="utf-8") as f:
        for r in csv.DictReader(f):
            ts = int(r["unix_ts"])
            if lo is not None and ts < lo:
                continue
            if hi is not None and ts >= hi:
                continue
            out[day(ts)].append(float(r["yes_price"]))
    return out


def run(slug):
    ev = load_event(slug)
    pc = ev.poly_clean_csv()
    if pc is None or not ev.kalshi_clean_csv.exists():
        return None
    lo, hi = ev.start_ts, ev.end_ts
    k = series(ev.kalshi_clean_csv, lo, hi)
    p = series(pc, lo, hi)
    days = sorted(set(k) & set(p))
    if not days:
        return None

    thin, liquid = [], []
    for d in days:
        gap = sum(k[d]) / len(k[d]) - sum(p[d]) / len(p[d])
        rec = (d, gap, len(k[d]), len(p[d]))
        (liquid if min(len(k[d]), len(p[d])) >= MIN_TRADES else thin).append(rec)

    big_liquid = [r for r in liquid if abs(r[1]) > BASIS]
    big_thin = [r for r in thin if abs(r[1]) > BASIS]
    worst_all = max((abs(r[1]) for r in liquid + thin), default=0.0)
    return {
        "slug": slug, "days": len(days),
        "liquid_days": len(liquid), "thin_days": len(thin),
        "worst_gap_any": worst_all,
        "worst_gap_liquid": max((abs(r[1]) for r in liquid), default=0.0),
        "big_liquid": big_liquid, "big_thin": big_thin,
        "first_liquid_day": liquid[0][0] if liquid else None,
    }


def main():
    slugs = sys.argv[1:] or sorted(
        p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    rows = [r for r in (run(s) for s in slugs) if r]
    rows.sort(key=lambda r: -r["worst_gap_liquid"])

    print(f"liquid day = both venues >= {MIN_TRADES} trades; "
          f"basis threshold = {BASIS}\n")
    print(f"{'event':<26}{'days':>5}{'liq':>5}{'thin':>5}"
          f"{'worst(any)':>11}{'worst(liquid)':>14}{'liq days>thr':>13}  verdict")
    print("-" * 100)
    for r in rows:
        v = ("BASIS" if r["big_liquid"] else
             ("thin-only outlier" if r["big_thin"] else "clean"))
        print(f"{r['slug']:<26}{r['days']:>5}{r['liquid_days']:>5}"
              f"{r['thin_days']:>5}{r['worst_gap_any']:>11.3f}"
              f"{r['worst_gap_liquid']:>14.3f}{len(r['big_liquid']):>13}  {v}")

    bad = [r for r in rows if r["big_liquid"]]
    print(f"\n{len(rows)} events; {len(bad)} with genuine basis on liquid days")
    for r in bad:
        print(f"\n  {r['slug']}: {len(r['big_liquid'])} liquid day(s) over "
              f"{BASIS}")
        for d, g, nk, np_ in r["big_liquid"][:8]:
            print(f"      {d}  gap {g:+.3f}   kalshi n={nk:,}  poly n={np_:,}")
    thinonly = [r for r in rows if r["big_thin"] and not r["big_liquid"]]
    if thinonly:
        print(f"\n{len(thinonly)} event(s) whose alarming gap is THIN-DAY ONLY "
              f"(a daily mean from a handful of trades):")
        for r in thinonly:
            d, g, nk, np_ = max(r["big_thin"], key=lambda x: abs(x[1]))
            print(f"      {r['slug']:<26} worst {g:+.3f} on {d} "
                  f"(kalshi n={nk}, poly n={np_})")


if __name__ == "__main__":
    main()
