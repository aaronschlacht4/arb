#!/usr/bin/env python
"""Probe OrderFilled density across a block span, and check a split is fair.

    python scripts/probe_density.py --exchange neg --out neg_density.json
    python scripts/probe_density.py --exchange neg --check neg_ranges.txt

WHY THIS EXISTS. The first attempt at splitting the main sweep gave one of 14
workers HALF the total logs, because the ranges were equal in BLOCKS and log
density varies by more than three orders of magnitude. That worker was headed
for 16.7 hours alone while the others idled. The failure is quiet: every
worker reports sensible progress through its own range, and nothing looks
wrong until one is still running long after the rest have finished.

So a split is checked BEFORE it runs, not diagnosed hours in. `--check` prints
each range's share of the probed work; in a fair split those shares are equal,
and the max/min ratio near 1.

The probe counts logs in a narrow window at regular intervals. The counts are
proportional to density, not calibrated to it, which is all that weighting and
balance-checking need. Windows are cheap (one eth_getLogs each), so this can
run alongside a sweep without competing for the endpoint's data budget.

SPANS ARE PROBED SEPARATELY. The neg-risk markets trade in two spans with a
4.4-million-block gap between them. Integrating density across that gap once
inflated its estimate from 256M logs to 767M, because the dense second span's
density was smeared backwards over empty blocks.
"""
import argparse
import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from arbpipe.fetch.polymarket_rpc import (  # noqa: E402
    ORDER_FILLED_TOPIC, _RpcTransportError, load_rpc_url, rpc,
)

SWEEP = ROOT / "cache" / "poly_sweep"
EXCHANGES = {
    "main": "0xc5d563a36ae78145c45a50134d48a1215220f80a",
    "neg": "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e",
}
# A NARROW window on purpose. At 2,000 blocks a sample on the neg-risk
# exchange returned up to 14,500 logs and took ~28 s, because the endpoint
# caps on data volume and a running sweep is already spending that budget --
# the first probe attempt was killed before it finished. Only RATIOS between
# samples matter here, and 250 blocks still carries hundreds of logs per
# sample, so the window buys nothing above the cost it adds.
WINDOW = 250


def spans_from(ranges, gap=1_000_000):
    """Group ranges into contiguous spans, splitting at any large hole."""
    spans = []
    for _, a, b in ranges:
        if spans and a - spans[-1][1] <= gap:
            spans[-1][1] = max(spans[-1][1], b)
        else:
            spans.append([a, b])
    return [tuple(s) for s in spans]


def read_ranges(name):
    out = []
    for line in (SWEEP / name).read_text().splitlines():
        if line.strip():
            i, a, b = line.split()
            out.append((i, int(a), int(b)))
    return out


def probe(url, exchange, spans, per_span, window=WINDOW, floor=5):
    """[[block, LOGS PER BLOCK there], ...] over every span.

    Each sample SHRINKS ITS OWN WINDOW until the endpoint can deliver it, and
    the result is recorded as a RATE rather than a raw count, so samples taken
    at different widths stay comparable. Both were forced by measurement: a
    250-block sample at the top of the neg-risk range returned 38,369 logs --
    153 per block -- and the next one died with
    `IncompleteRead(29834290 bytes read)`. A fixed window cannot span a range
    whose density varies this much, and a raw count from a shrunken window
    would understate it by exactly the shrink factor, which is the kind of
    error that quietly produces a balanced-looking split that is not.
    """
    out = []
    for lo, hi in spans:
        step = max((hi - lo) // per_span, window)
        b = lo
        while b <= hi:
            w = window
            while True:
                end = min(b + w - 1, hi)
                try:
                    logs = rpc(url, "eth_getLogs", [{
                        "fromBlock": hex(b), "toBlock": hex(end),
                        "address": exchange, "topics": [ORDER_FILLED_TOPIC]}])
                    break
                except _RpcTransportError:
                    if w <= floor:
                        raise
                    w = max(w // 4, floor)
            rate = len(logs) / (end - b + 1)
            out.append([b, rate])
            print(f"  {b:,}..{end:,}  {len(logs):>6} logs in {end - b + 1:>4}"
                  f" blocks = {rate:>8.2f}/block", flush=True)
            b += step
    return out


def density_fn(probes):
    def at(b):
        return min(probes, key=lambda e: abs(e[0] - b))[1]
    return at


def work(dens, a, b, step=50_000):
    tot = 0.0
    x = a
    while x < b:
        nx = min(x + step, b)
        tot += dens((x + nx) // 2) * (nx - x)
        x = nx
    return tot


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--exchange", choices=sorted(EXCHANGES), required=True)
    ap.add_argument("--ranges", nargs="+", default=None,
                    help="manifest(s) naming the spans to probe. Several may "
                         "be given and are UNIONED: the main exchange's "
                         "coverage is main_covered.txt plus "
                         "rebal_ranges_r.txt, and probing only one of them "
                         "misses a third of the swept range.")
    ap.add_argument("--samples", type=int, default=40,
                    help="samples per span")
    ap.add_argument("--window", type=int, default=WINDOW,
                    help="blocks per sample (narrower is cheaper)")
    ap.add_argument("--out", default=None, help="write probes to cache/poly_sweep/<name>")
    ap.add_argument("--check", default=None,
                    help="report each range's share of the probed work")
    args = ap.parse_args()

    rfiles = args.ranges or ([args.check] if args.check
                             else [f"{args.exchange}_ranges.txt"])
    ranges = []
    for rf in rfiles:
        ranges.extend(read_ranges(rf))
    ranges.sort(key=lambda r: r[1])
    spans = spans_from(ranges)
    print(f"{len(ranges)} range(s) in {len(spans)} span(s):")
    for lo, hi in spans:
        print(f"  {lo:,}..{hi:,}  ({hi - lo + 1:,} blocks)")

    url = load_rpc_url()
    print(f"\nprobing {args.exchange} in {args.window:,}-block windows")
    probes = probe(url, EXCHANGES[args.exchange], spans,
                   args.samples, args.window)

    if args.out:
        p = SWEEP / args.out
        # SELF-DESCRIBING. The unit has to travel with the numbers. An older
        # probe file holds raw counts over a fixed window; this one holds a
        # rate. A consumer that adds the two gets a figure that looks right
        # and silently ignores whichever phase has the smaller numbers --
        # main's counts reach 17,327 against neg's rates of 194, which made a
        # combined progress figure effectively main-only.
        p.write_text(json.dumps({
            "unit": "logs_per_block",
            "nominal_window": args.window,
            "note": "each sample shrank its own window until the endpoint "
                    "could deliver it; values are logs per block",
            "probes": probes,
        }))
        print(f"\nwrote {len(probes)} probes to {p} (unit: logs_per_block)")

    if args.check:
        dens = density_fn(probes)
        rows = [(i, work(dens, a, b + 1), b - a + 1) for i, a, b in ranges]
        tot = sum(w for _, w, _ in rows) or 1.0
        print(f"\n{'rng':<5}{'share of work':>15}{'blocks':>14}")
        for i, w, nb in sorted(rows, key=lambda r: -r[1]):
            print(f"{i:<5}{100 * w / tot:>14.1f}%{nb:>14,}"
              f"{int(w):>16,}")
        shares = [w / tot for _, w, _ in rows]
        hi, lo = max(shares), min(shares)
        even = 1.0 / len(rows)
        print(f"\nan even split would be {100 * even:.1f}% each")
        print(f"worst/best ratio {hi / lo:.1f}x   "
              f"heaviest {100 * hi:.1f}%   lightest {100 * lo:.1f}%")
        if hi / lo > 2.0:
            print("  *** THIS SPLIT IS NOT BALANCED. The heaviest worker sets "
                  "the finish time while the lightest idles -- re-split by "
                  "equal WORK before launching this phase.")
        else:
            print("  split is acceptable: no worker carries more than twice "
                  "the lightest one's work")


if __name__ == "__main__":
    main()
