"""Separate LIQUIDITY ARTIFACTS from genuine BASIS in an event's price gap.

A large cross-venue daily price gap means one of two very different things:

  * a day where one venue traded once or twice, so its "daily price" is not a
    price at all. Harmless to the dataset, but it makes a min/max gap look
    alarming.
  * a gap that persists on days when BOTH venues traded properly. That is
    basis: the two contracts are not answering the same question, and any Net
    computed across those days is not an arbitrage estimate.

Only the second kind is a problem. Keeping them apart is what lets a window
cutoff be applied for a stated reason instead of to make a number look better.

The core lives here so that `scripts/basis_check.py` (the drill-down) and
`arbpipe.report.reliability` (the per-event grade) share one implementation.
"""
import csv
from collections import defaultdict
from datetime import datetime, timezone

from arbpipe.eventlib import load_event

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


def analyse(slug):
    """Per-day gap split into liquid and thin days. None if a tape is missing."""
    ev = load_event(slug)
    pc = ev.poly_clean_csv()
    kc = ev.kalshi_clean_tape()
    if pc is None or kc is None:
        return None
    lo, hi = ev.start_ts, ev.end_ts
    k = series(kc, lo, hi)
    p = series(pc, lo, hi)
    days = sorted(set(k) & set(p))
    if not days:
        return None

    thin, liquid = [], []
    for d in days:
        gap = sum(k[d]) / len(k[d]) - sum(p[d]) / len(p[d])
        rec = (d, gap, len(k[d]), len(p[d]))
        (liquid if min(len(k[d]), len(p[d])) >= MIN_TRADES
         else thin).append(rec)

    big_liquid = [r for r in liquid if abs(r[1]) > BASIS]
    big_thin = [r for r in thin if abs(r[1]) > BASIS]
    return {
        "slug": slug,
        "days": len(days),
        "liquid_days": len(liquid),
        "thin_days": len(thin),
        "worst_gap_any": max((abs(r[1]) for r in liquid + thin), default=0.0),
        "worst_gap_liquid": max((abs(r[1]) for r in liquid), default=0.0),
        "big_liquid": big_liquid,
        "big_thin": big_thin,
        "first_liquid_day": liquid[0][0] if liquid else None,
    }
