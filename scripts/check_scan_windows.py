#!/usr/bin/env python
"""Does the chain scan cover every region where a missing trade could matter?

    python scripts/check_scan_windows.py

THE CIRCULARITY THIS EXISTS TO MEASURE. The on-chain sweep is the ground truth
the Polymarket API tape is checked against -- but for 35 of 38 events the
sweep's BLOCK WINDOW is itself derived from that tape's extent, padded by
2,000 blocks (about 70 minutes). A scan bounded by the tape can only find
trades the tape already brackets. It can detect a fill the tape dropped in the
middle; it CANNOT detect a missing first or last day, because the tape's first
and last trade are what defined the edges.

So the sweep needs an independent bound, and the Kalshi tape is one: it comes
from Kalshi, and nothing about it depends on Polymarket's API.

WHAT HAS TO BE COVERED. A Polymarket trade can only move a Net if it pairs
with a Kalshi trade, and the matcher pairs within `window_seconds`. So the
region that matters is

    [first Kalshi trade - window_seconds, last Kalshi trade + window_seconds]

A Polymarket trade outside that cannot be matched to anything and cannot
change a Net, so the scan not covering it costs nothing. Inside it, a trade
the API dropped and the scan never looked for is invisible to both -- which
reads as "this market did not trade then", the same failure mode as a gap in
the sweep.

Without `--chain` this is entirely local and reports an UPPER BOUND, because
a Kalshi market often trades long before and after its Polymarket counterpart
exists at all, and no Polymarket trade can be missing from a period when the
market was not live. `--chain` narrows the bound to the real exposure by
asking the chain when each condition actually existed: one `eth_getLogs` per
event against the ConditionalTokens contract, filtered on the INDEXED
conditionId, so no event signature needs hashing and the first and last log
bracket the market's on-chain lifetime.

    python scripts/check_scan_windows.py --chain
"""
import argparse
import csv
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

# Polygon averages a shade over 2 s/block; 2,000 blocks of padding either side
# is therefore ~70 min. Deliberately rounded DOWN to 2.0 s so the padding is
# not overstated -- an overstated pad would hide a shortfall.
PAD_BLOCKS = 2_000
SEC_PER_BLOCK = 2.0


def ts_extent(path, col="unix_ts"):
    if path is None or not path.exists():
        return None
    lo = hi = None
    with path.open(encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            t = int(r[col])
            lo = t if lo is None or t < lo else lo
            hi = t if hi is None or t > hi else hi
    return None if lo is None else (lo, hi)


def kalshi_extent(ev):
    """The widest Kalshi evidence available, report tape preferred.

    The published-report tape is the more complete of the two -- it is what
    recovered 4,259 trades the API's /historical/trades omitted -- so using
    the API tape alone could understate the region needing cover.
    """
    best = None
    for p in (ev.kalshi_report_clean_csv, ev.kalshi_clean_csv):
        e = ts_extent(p)
        if e is None:
            continue
        best = e if best is None else (min(best[0], e[0]), max(best[1], e[1]))
    return best


# ConditionalTokens on Polygon. Every condition's lifecycle event carries the
# conditionId as topic1, so a query filtered on topic1 alone returns
# preparation, splits, merges, redemptions and resolution without needing any
# event signature hashed.
CONDITIONAL_TOKENS = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"


def chain_lifetime(url, cid, cache):
    """(first_ts, last_ts) the condition existed on chain, or None.

    An OUTER bound: the first log is the condition's preparation and the last
    is its resolution or a final redemption, so trading cannot predate the
    first or outlive the last. Being an outer bound makes the exposure it
    produces conservative, which is the right direction for a check whose
    whole purpose is to avoid understating a hole.
    """
    from arbpipe.fetch.polymarket_rpc import rpc
    if cid in cache:
        return cache[cid]
    try:
        logs = rpc(url, "eth_getLogs", [{
            "fromBlock": "0x0", "toBlock": "latest",
            "address": CONDITIONAL_TOKENS, "topics": [None, cid]}])
    except Exception as e:
        print(f"    (chain lookup failed for {cid}: {type(e).__name__})")
        cache[cid] = None
        return None
    if not logs:
        cache[cid] = None
        return None
    blocks = sorted(int(l["blockNumber"], 16) for l in logs)

    def ts_of(n):
        b = rpc(url, "eth_getBlockByNumber", [hex(n), False])
        return int(b["timestamp"], 16)

    out = (ts_of(blocks[0]), ts_of(blocks[-1]))
    cache[cid] = out
    return out


SWEEP = ROOT / "cache" / "poly_sweep"
# Per exchange, ALTERNATIVE manifest SETS, best first. Each inner list is
# unioned together; the first set whose files all exist is used. The two levels
# are not decoration: the main sweep's coverage is main_covered.txt UNIONED
# with rebal_ranges_r.txt (the ranges finished before the rebalance plus the
# ranges after it), while the neg sweep has a balanced manifest that REPLACES
# the original rather than adding to it. Collapsing them into one flat list
# read only the first file and reported the main exchange's provably
# contiguous coverage as four disjoint spans.
EXCHANGE_MANIFESTS = {
    "0xc5d563a36ae78145c45a50134d48a1215220f80a":
        [["main_covered.txt", "rebal_ranges_r.txt"]],
    "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e":
        [["neg_ranges_bal.txt"], ["neg_ranges.txt"]],
}


def swept_spans(url, gap=1_000_000):
    """{exchange: [(lo_ts, hi_ts), ...]} actually covered by the sweep.

    THIS, not the per-event window, is what the sweep covers. One pass scans
    a whole span for every market on that exchange at once and fans each log
    out to whichever market owns its token, so a narrow per-event window does
    not narrow what was looked at -- every event on the exchange gets the
    union. Comparing against the per-event window understates coverage badly:
    it reported 12 exposed events where the swept span leaves far fewer.
    """
    from arbpipe.fetch.polymarket_rpc import rpc

    def ts_of(n):
        return int(rpc(url, "eth_getBlockByNumber",
                       [hex(n), False])["timestamp"], 16)

    out = {}
    for ex, candidates in EXCHANGE_MANIFESTS.items():
        blocks = []
        for names in candidates:
            paths = [SWEEP / n for n in names]
            if not all(p.exists() for p in paths):
                continue
            for p in paths:
                for line in p.read_text().splitlines():
                    if line.strip():
                        _, a, b = line.split()
                        blocks.append((int(a), int(b)))
            break                  # first complete candidate set wins
        if not blocks:
            continue
        spans = []
        for a, b in sorted(blocks):
            if spans and a - spans[-1][1] <= gap:
                spans[-1][1] = max(spans[-1][1], b)
            else:
                spans.append([a, b])
        out[ex.lower()] = [(ts_of(a), ts_of(b)) for a, b in spans]
    return out


def subtract(need, covered):
    """The parts of `need` that no interval in `covered` covers."""
    gaps = [need]
    for c0, c1 in covered:
        nxt = []
        for g0, g1 in gaps:
            if c1 < g0 or c0 > g1:
                nxt.append((g0, g1))
                continue
            if c0 > g0:
                nxt.append((g0, min(c0 - 1, g1)))
            if c1 < g1:
                nxt.append((max(c1 + 1, g0), g1))
        gaps = nxt
    return [(a, b) for a, b in gaps if b > a]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", action="store_true",
                   help="narrow the bound using each condition's on-chain "
                        "lifetime (one eth_getLogs per event)")
    ap.add_argument("--swept", action="store_true",
                   help="compare against the spans the sweep actually covers "
                        "(the union per exchange), not each event's own "
                        "window; implies --chain")
    args = ap.parse_args()
    if args.swept:
        args.chain = True

    url = None
    cache = {}
    swept = {}
    if args.chain:
        from arbpipe.fetch.polymarket_rpc import load_rpc_url
        url = load_rpc_url()
    if args.swept:
        swept = swept_spans(url)
        print("spans the sweep actually covers, per exchange:")
        for ex, spans in swept.items():
            for a, b in spans:
                print(f"  {ex[:10]}...  {a:,}..{b:,}")
        print()

    slugs = sorted(p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    pad = int(PAD_BLOCKS * SEC_PER_BLOCK)
    rows, problems, skipped = [], [], []

    for s in slugs:
        ev = load_event(s)
        cfg = json.loads((EVENTS_DIR / s / "event.json").read_text())
        kal = kalshi_extent(ev)
        poly = ts_extent(ev.poly_clean_csv()) if ev.poly_clean_csv() else None
        if kal is None or poly is None:
            skipped.append((s, "no Kalshi tape" if kal is None
                            else "no Polymarket tape"))
            continue

        # The scan window, in timestamps, exactly as window_blocks derives it.
        if cfg.get("start_ts") and cfg.get("end_ts"):
            scan = (cfg["start_ts"] - pad, cfg["end_ts"] + pad)
            src = "matched window"
        else:
            scan = (poly[0] - pad, poly[1] + pad)
            src = "tape extent"

        w = int(cfg.get("window_seconds", 300))
        need = (kal[0] - w, kal[1] + w)
        live = None
        if url:
            live = chain_lifetime(url, ev.poly_condition_id, cache)
            if live:
                # Nothing can be missing from a period when the market did not
                # exist, so the region that needs cover is the OVERLAP.
                need = (max(need[0], live[0]), min(need[1], live[1]))
        if need[1] <= need[0]:
            skipped.append((s, "market was never live during Kalshi trading"))
            continue
        covered = swept.get((cfg.get("polymarket_exchange") or "").lower())
        if covered:
            holes = subtract(need, covered)
            src = "swept span"
            scan = covered[0] if len(covered) == 1 else (
                min(a for a, _ in covered), max(b for _, b in covered))
            short_lo = sum(b - a for a, b in holes if b <= need[0] + (need[1] - need[0]) // 2)
            short_hi = sum(b - a for a, b in holes if b > need[0] + (need[1] - need[0]) // 2)
        else:
            holes = subtract(need, [scan])
            short_lo = max(scan[0] - need[0], 0)
            short_hi = max(need[1] - scan[1], 0)
        rows.append((s, src, short_lo, short_hi, need, scan, live))
        if holes:
            problems.append(rows[-1])

    hdr = f"{'event':<28}{'window from':<16}{'short before':>14}{'short after':>14}"
    print(hdr)
    print("-" * len(hdr))
    for s, src, lo, hi, _, _, _ in rows:
        mark = "" if not (lo or hi) else "   <-- NOT COVERED"
        print(f"{s:<28}{src:<16}{lo:>13,}s{hi:>13,}s{mark}")

    print(f"\n{len(rows)} event(s) checked, {len(problems)} with a region the "
          f"chain scan does not cover")
    if skipped:
        print(f"{len(skipped)} skipped: "
              + ", ".join(f"{s} ({why})" for s, why in skipped))

    if problems:
        print("\nIn these windows a Polymarket trade could pair with a real "
              "Kalshi trade, so a trade the API dropped there would be "
              "invisible to the API AND to the chain scan:")
        for s, src, lo, hi, need, scan, live in problems:
            print(f"  {s}")
            print(f"      must cover {need[0]:,}..{need[1]:,}")
            print(f"      scan covers {scan[0]:,}..{scan[1]:,}  ({src})")
            if live:
                print(f"      market live  {live[0]:,}..{live[1]:,}  (on chain)")
            if lo:
                print(f"      {lo:,}s ({lo / 3600:.1f} h) uncovered BEFORE")
            if hi:
                print(f"      {hi:,}s ({hi / 3600:.1f} h) uncovered AFTER")
        raise SystemExit(1)
    print("\nEvery event's matchable region is inside its scan window: no "
          "trade that could move a Net lies outside what the chain was asked "
          "for.")


if __name__ == "__main__":
    main()
