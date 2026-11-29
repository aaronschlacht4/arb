#!/usr/bin/env python
"""Cut a sweep's block spans into N ranges of equal WORK, not equal blocks.

    python scripts/split_by_work.py --density neg_density.json \
        --spans neg_ranges.txt --workers 11 --out neg_ranges_bal.txt

Equal blocks is the wrong split and it fails quietly. On the main exchange it
handed one of 14 workers half the total logs, and nothing looked wrong until
that worker was still going long after the other thirteen had finished. The
neg-risk phase inherited the same mistake: its 11 ranges came out 6.6x apart,
because its top span runs at ~150 logs/block against ~4 lower down.

WHAT THE IMBALANCE ACTUALLY COSTS, stated carefully, because the obvious
reading overstates it. The endpoint caps AGGREGATE data throughput (~5,700
logs/s, measured, and unchanged from 4 workers to 14). Total bytes are fixed,
so while enough workers are running to saturate that cap, the finish time is
set by the total, not by the split. Imbalance bites only at the TAIL: when the
light ranges are done and too few workers remain to keep the pipe full, the
last ones crawl. So the cost is a slow tail, NOT a 6.6x longer sweep -- and
the fix is still worth it, because a tail is paid in hours and this costs
nothing to do before the phase starts.

A RANGE NEVER CROSSES A SPAN BOUNDARY. The neg-risk markets trade in two spans
with a 4.4-million-block gap; a range spanning the gap would carry millions of
empty blocks and make the split look even when it is not.
"""
import argparse
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
SWEEP = ROOT / "cache" / "poly_sweep"


def read_ranges(name):
    out = []
    for line in (SWEEP / name).read_text().splitlines():
        if line.strip():
            i, a, b = line.split()
            out.append((i, int(a), int(b)))
    return out


def spans_from(ranges, gap=1_000_000):
    spans = []
    for _, a, b in ranges:
        if spans and a - spans[-1][1] <= gap:
            spans[-1][1] = max(spans[-1][1], b)
        else:
            spans.append([a, b])
    return [tuple(s) for s in spans]


def density_fn(probes):
    def at(b):
        return min(probes, key=lambda e: abs(e[0] - b))[1]
    return at


def work(dens, a, b, step=10_000):
    """Density-weighted size of [a, b)."""
    tot = 0.0
    x = a
    while x < b:
        nx = min(x + step, b)
        tot += dens((x + nx) // 2) * (nx - x)
        x = nx
    return tot


def cut(dens, spans, n, step=10_000):
    """n ranges of equal work, each inside one span.

    Walks every span in `step` slices, accumulating work, and closes a range
    when it has taken its share. Working in slices rather than solving
    analytically keeps this honest about the probes' resolution: a cut is only
    ever placed on a slice boundary, so it never claims to know where inside a
    10,000-block slice the work sits.
    """
    total = sum(work(dens, a, b + 1, step) for a, b in spans)
    target = total / n
    out, acc, lo = [], 0.0, None
    for a, b in spans:
        x = a
        lo = a
        while x <= b:
            nx = min(x + step, b + 1)
            acc += dens((x + nx) // 2) * (nx - x)
            if acc >= target and nx <= b and len(out) < n - 1:
                out.append((lo, nx - 1))
                lo, acc = nx, 0.0
            x = nx
        out.append((lo, b))          # a span always ends a range
        acc = 0.0
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--density", required=True)
    ap.add_argument("--spans", required=True,
                    help="manifest whose ranges define the spans to re-cut")
    ap.add_argument("--workers", type=int, required=True)
    ap.add_argument("--prefix", default="b")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    raw = json.load((SWEEP / args.density).open())
    probes = raw["probes"] if isinstance(raw, dict) else raw
    spans = spans_from(read_ranges(args.spans))
    dens = density_fn(probes)

    ranges = cut(dens, spans, args.workers)
    rows = [(f"{args.prefix}{k + 1}", a, b, work(dens, a, b + 1))
            for k, (a, b) in enumerate(ranges)]
    tot = sum(w for _, _, _, w in rows) or 1.0

    print(f"{len(spans)} span(s) -> {len(rows)} range(s)")
    print(f"{'rng':<5}{'start':>13}{'end':>13}{'blocks':>13}{'work':>9}")
    for i, a, b, w in rows:
        print(f"{i:<5}{a:>13,}{b:>13,}{b - a + 1:>13,}{100 * w / tot:>8.1f}%")
    shares = [w / tot for _, _, _, w in rows]
    even = 1.0 / len(rows)
    print(f"\neven would be {100 * even:.1f}% each; heaviest "
          f"{100 * max(shares):.1f}%, lightest {100 * min(shares):.1f}%, "
          f"ratio {max(shares) / min(shares):.1f}x")
    # Report the figure that actually predicts the tail. The worst/best ratio
    # is the eye-catching number and the misleading one: what sets the finish
    # time is how much more than its fair share the HEAVIEST range carries.
    print(f"tail penalty vs a perfect split: {max(shares) / even:.2f}x on the "
          f"last range")

    if args.out:
        p = SWEEP / args.out
        p.write_text("".join(f"{i} {a} {b}\n" for i, a, b, _ in rows))
        print(f"\nwrote {p}")
        print("the sweep supervisor reads cache/poly_sweep/neg_ranges.txt -- "
              "move this file into place to use it")


if __name__ == "__main__":
    main()
