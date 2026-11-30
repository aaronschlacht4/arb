#!/usr/bin/env python
"""Cut a sweep phase down to the blocks where a match is actually possible.

    python scripts/matchable_ranges.py --phase neg --workers 11 \
        --out neg_matchable.txt --defer neg_deferred.txt

WHY. Phase 2 was going to take 38 more hours to download 218M OrderFilled
logs, of which 10,285 had matched anything. The endpoint caps AGGREGATE DATA
VOLUME -- measured at ~5,700-8,000 logs/s and unchanged from 4 workers to 14 --
so more workers and bigger chunks buy nothing. The only lever is fetching less.

WHAT CAN BE SKIPPED, AND WHY IT IS SOUND. A Polymarket trade can only pair
with a Kalshi trade within `window_seconds` of it (300s here); that is the
matcher's definition, not an approximation of it. So a block whose timestamp
is more than `window_seconds` from EVERY Kalshi trade on this market cannot
contribute a pair, however many logs it holds. The Kalshi tape is independent
of Polymarket, so this does not assume the thing being measured.

Those windows are narrow and clustered. For us-recession-2025, 9,710 Kalshi
trades over 544 days leave 9.1% of the span matchable; for tiktok-ban-may2025,
5.2%. Weighted by density the remaining phase-2 work drops from 217.7M logs to
25.0M -- about 9x.

NOTHING IS DISCARDED, ONLY REORDERED. `--defer` writes the complement as a
second manifest, so the skipped blocks can be swept afterwards for a tape
that is complete over each market's whole life. The matching result arrives in
hours instead of days; completeness still arrives.

PADDING IS THE WHOLE COST. A timestamp has to become a block number, and the
slack allowed for that error is paid 2x per interval across ~900 intervals.
At +/-2,000 blocks the saving is 2.4x; at +/-150 it is 8.7x. So the
timestamp->block map is built properly (a measured anchor grid, with its
interpolation error measured rather than assumed) instead of being guessed at
and padded over.
"""
import argparse
import csv
import json
import pathlib
import random
import sys
import time
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from arbpipe.eventlib import load_event  # noqa: E402
from arbpipe.fetch.polymarket_rpc import load_rpc_url  # noqa: E402

SWEEP = ROOT / "cache" / "poly_sweep"

# Verified on-chain condition lifetimes, read from ConditionalTokens filtered
# on the indexed conditionId. Trading cannot predate the first lifecycle log
# or outlive the last, so these are hard outer bounds per market.
LIFETIMES = {
    "dni-gabbard": (64322278, 67848055),
    "maduro-out-jan2026": (80196549, 81163580),
    "tiktok-ban-may2025": (61953766, 66988877),
    "trump-visit-china": (85541935, 86832331),
    "us-recession-2025": (66430225, 81070967),
}

PHASES = {
    "neg": ("neg_ranges.txt", "neg_events.txt", "neg_density.json"),
    "main": ("rebal_ranges_r.txt", "main_events.txt", "density.json"),
}

ANCHOR_STEP = 2_000     # blocks between measured timestamp anchors
BATCH = 100             # block headers per HTTP round trip


def rpc_batch(url, calls):
    """Several JSON-RPC calls in ONE round trip, results in request order.

    Sequential single calls ran at 1.6/s here -- 621ms of latency each, with
    the sweep saturating the endpoint -- which would make 28,000 header reads
    a five-hour job. Batched 100 at a time it is minutes. Block headers are
    fetched with `False` for the body, so this costs latency, not the data
    budget the sweep is competing for.
    """
    body = json.dumps([
        {"jsonrpc": "2.0", "id": i, "method": m, "params": p}
        for i, (m, p) in enumerate(calls)
    ]).encode()
    req = urllib.request.Request(
        url, data=body, headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=120) as resp:
        out = json.loads(resp.read().decode("utf-8"))
    by_id = {o["id"]: o for o in out}
    res = []
    for i in range(len(calls)):
        o = by_id.get(i)
        if o is None or "error" in o:
            raise RuntimeError(f"batch call {i} failed: {o}")
        res.append(o["result"])
    return res


def timestamps_of(url, blocks, tries=6):
    """{block: timestamp} for `blocks`, shrinking the batch when it fails.

    The same lesson the sweep paid for: a response too big to stream comes
    back as `IncompleteRead`, not as a parseable error, and retrying the
    identical request cannot succeed because the request is the problem. The
    first run of this died on exactly that after 1,000 anchors. So a failed
    batch is halved and retried, down to single calls, and only a single call
    that still fails is a real failure.
    """
    out = {}
    todo = [blocks[i:i + BATCH] for i in range(0, len(blocks), BATCH)]
    done = 0
    while todo:
        chunk = todo.pop(0)
        for attempt in range(tries):
            try:
                got = rpc_batch(url, [("eth_getBlockByNumber", [hex(b), False])
                                      for b in chunk])
                for b, blk in zip(chunk, got):
                    out[b] = int(blk["timestamp"], 16)
                done += len(chunk)
                break
            except Exception:
                if len(chunk) > 1:
                    h = len(chunk) // 2
                    todo[:0] = [chunk[:h], chunk[h:]]
                    break
                if attempt == tries - 1:
                    raise
                time.sleep(1.0 * (attempt + 1))
        print(f"\r  timestamps {done:,}/{len(blocks):,}", end="", flush=True)
    print()
    return out


def anchor_grid(url, lo, hi, step=ANCHOR_STEP, cache=None):
    """[(block, timestamp)] on a regular grid over [lo, hi], inclusive.

    Saved as it goes, because this costs thousands of round trips against an
    endpoint a sweep is already saturating, and losing them to one dropped
    connection means paying for them twice.
    """
    blocks = list(range(lo, hi + 1, step))
    if blocks[-1] != hi:
        blocks.append(hi)
    have = {}
    if cache is not None and cache.exists():
        have = {int(k): v for k, v in json.loads(cache.read_text()).items()}
        print(f"  resuming with {len(have):,} cached anchor(s)")
    missing = [b for b in blocks if b not in have]
    if missing:
        have.update(timestamps_of(url, missing))
        if cache is not None:
            cache.write_text(json.dumps(have))
    return [(b, have[b]) for b in blocks]


def block_of(anchors):
    """timestamp -> block, by interpolating inside the bracketing anchors."""
    ts = [t for _, t in anchors]
    bl = [b for b, _ in anchors]
    import bisect

    def at(want):
        i = bisect.bisect_left(ts, want)
        if i <= 0:
            return bl[0]
        if i >= len(ts):
            return bl[-1]
        t0, t1, b0, b1 = ts[i - 1], ts[i], bl[i - 1], bl[i]
        if t1 == t0:
            return b0
        return int(b0 + (want - t0) * (b1 - b0) / (t1 - t0))

    return at


def measure_error(url, anchors, at, n=120, seed=7):
    """Worst interpolation error, IN BLOCKS, over a random sample.

    The padding is chosen from this, not from a guess about Polygon's block
    time. Interpolating across a 2,000-block anchor gap is only as good as the
    block time's steadiness inside that gap, and the honest way to find out is
    to ask the chain for blocks the grid did not measure and see how far off
    the map lands.
    """
    lo, hi = anchors[0][0], anchors[-1][0]
    rnd = random.Random(seed)
    probe = sorted({rnd.randint(lo, hi) for _ in range(n)})
    worst = 0
    for b, ts in timestamps_of(url, probe).items():
        worst = max(worst, abs(at(ts) - b))
    return worst, len(probe)


def kalshi_stamps(ev):
    """Every Kalshi trade timestamp, both tapes unioned.

    The published-report tape recovered 4,259 trades the API omitted, so
    using one tape alone would narrow the windows on evidence that is known
    to be incomplete -- exactly the error this script must not make.
    """
    out = []
    for p in (ev.kalshi_report_clean_csv, ev.kalshi_clean_csv):
        if not p or not pathlib.Path(p).exists():
            continue
        with open(p, "rt", encoding="utf-8", errors="replace") as fh:
            for row in csv.DictReader(fh):
                v = row.get("unix_ts")
                if v:
                    try:
                        out.append(int(float(v)))
                    except ValueError:
                        pass
    return sorted(set(out))


def merge(ivs):
    ivs = sorted(tuple(v) for v in ivs)
    out = []
    for a, b in ivs:
        if out and a <= out[-1][1] + 1:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [tuple(v) for v in out]


def intersect(A, B):
    """Interval intersection, both inputs sorted and disjoint."""
    out, i, j = [], 0, 0
    while i < len(A) and j < len(B):
        a = max(A[i][0], B[j][0])
        b = min(A[i][1], B[j][1])
        if a <= b:
            out.append((a, b))
        if A[i][1] < B[j][1]:
            i += 1
        else:
            j += 1
    return out


def subtract(need, cover):
    """need minus cover, as intervals."""
    out = []
    for a, b in need:
        cur = [(a, b)]
        for c0, c1 in cover:
            nxt = []
            for x0, x1 in cur:
                if c1 < x0 or c0 > x1:
                    nxt.append((x0, x1))
                    continue
                if x0 < c0:
                    nxt.append((x0, c0 - 1))
                if x1 > c1:
                    nxt.append((c1 + 1, x1))
            cur = nxt
        out.extend(cur)
    return merge(out) if out else []


def read_ranges(name):
    out = []
    for line in (SWEEP / name).read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            i, a, b = line.split()[:3]
            out.append((i, int(a), int(b)))
    return out


def ckpt_next(i):
    for p in ROOT.glob(f"events/*/raw/multiscan_*.{i}.checkpoint.json"):
        try:
            return json.loads(p.read_text())["next_block"]
        except (ValueError, OSError, KeyError):
            pass
    return None


def density(name):
    raw = json.load((SWEEP / name).open())
    probes = raw["probes"] if isinstance(raw, dict) else raw

    def at(b):
        return min(probes, key=lambda e: abs(e[0] - b))[1]
    return at


def work(dens, ivs, step=20_000):
    tot = 0.0
    for a, b in ivs:
        x = a
        while x <= b:
            nx = min(x + step, b + 1)
            tot += dens((x + nx) // 2) * (nx - x)
            x = nx
    return tot


def group_work(dens, ivs, n):
    """n non-overlapping SPANS, each carrying about 1/n of the matchable work.

    Not one range per interval. The matchable set here is 8,048 slivers of a
    few hundred blocks each, and cutting it the way a contiguous phase is cut
    produced 6,655 ranges -- one per interval -- which would mean 6,655
    worker processes. The supervisor runs one worker per manifest line.

    So a worker's assignment is a SPAN that holds many intervals, and the
    worker is given the interval list too (`--only`) and skips the gaps
    between them. The span boundaries fall between intervals, never inside
    one, so the spans tile the range without overlapping and no interval is
    split across two workers.
    """
    shares = [(a, b, work(dens, [(a, b)])) for a, b in ivs]
    total = sum(w for _, _, w in shares)
    target = total / n if n else total
    out, cur, acc = [], None, 0.0
    for a, b, w in shares:
        if cur is None:
            cur = [a, b]
        else:
            cur[1] = b
        acc += w
        if acc >= target and len(out) < n - 1:
            out.append((cur[0], cur[1]))
            cur, acc = None, 0.0
    if cur is not None:
        out.append((cur[0], cur[1]))
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", choices=sorted(PHASES), default="neg")
    ap.add_argument("--workers", type=int, default=11)
    ap.add_argument("--out", default=None, help="manifest of matchable ranges")
    ap.add_argument("--intervals", default=None,
                    help="the matchable intervals themselves, for the "
                         "fetcher's --only. The --out manifest holds the 11 "
                         "worker SPANS; each worker needs this list too, to "
                         "know which blocks inside its span to skip.")
    ap.add_argument("--defer", default=None,
                    help="manifest of the blocks this skips, for a later pass")
    ap.add_argument("--defer-spans", default=None,
                    help="the deferred intervals grouped into --workers "
                         "spans, so the completeness pass can be launched "
                         "the same way as this one")
    ap.add_argument("--prefix", default="m",
                    help="id prefix for the emitted spans. CHANGE IT whenever "
                         "the number of workers changes. A worker resumes from "
                         "the checkpoint named after its id, so reusing 'm' "
                         "for a different cut makes new m2 resume from old "
                         "m2's block -- which is inside a different span, so "
                         "it would start mid-range and the supervisor would "
                         "call it finished with blocks never scanned.")
    ap.add_argument("--pad-factor", type=float, default=3.0,
                    help="padding = this many times the measured worst error")
    ap.add_argument("--anchors", default=None,
                    help="cache file for the block/timestamp grid")
    args = ap.parse_args()

    rfile, efile, dfile = PHASES[args.phase]
    scanned = read_ranges(rfile)
    slugs = (SWEEP / efile).read_text().split()
    lo = min(a for _, a, _ in scanned)
    hi = max(b for _, _, b in scanned)
    url = load_rpc_url()

    cache = SWEEP / (args.anchors or f"{args.phase}_anchors.json")
    print(f"block timestamps every {ANCHOR_STEP:,} blocks over {lo:,}..{hi:,}")
    anchors = anchor_grid(url, lo, hi, cache=cache)
    print(f"{len(anchors):,} anchors ({cache.name})")

    at = block_of(anchors)
    worst, n = measure_error(url, anchors, at)
    pad = max(int(worst * args.pad_factor), 25)
    print(f"interpolation error over {n} unmeasured blocks: worst {worst} "
          f"block(s)  ->  padding {pad} blocks each side")

    # Per market: the union of +/-window_seconds around every Kalshi trade,
    # in blocks, clipped to that market's on-chain lifetime.
    want, rows = [], []
    for s in slugs:
        ev = load_event(s)
        life = LIFETIMES.get(s)
        if life is None:
            raise SystemExit(f"no verified on-chain lifetime for {s} -- refusing "
                             f"to narrow its scan on an assumed bound")
        ts = kalshi_stamps(ev)
        if not ts:
            raise SystemExit(f"{s} has no Kalshi timestamps -- cannot say which "
                             f"blocks are matchable, so nothing may be skipped")
        w = ev.window_seconds
        ivs = []
        for t in ts:
            a = max(at(t - w) - pad, life[0])
            b = min(at(t + w) + pad, life[1])
            if a <= b:
                ivs.append((a, b))
        ivs = merge(ivs)
        rows.append((s, len(ts), w, ivs))
        want.extend(ivs)
    want = merge(want)

    print(f"\n{'market':<22}{'ktrades':>9}{'win':>6}{'intervals':>11}"
          f"{'blocks':>14}")
    for s, k, w, ivs in rows:
        print(f"{s:<22}{k:>9,}{w:>6}{len(ivs):>11,}"
              f"{sum(b - a + 1 for a, b in ivs):>14,}")

    # What is left to scan, from the live checkpoints.
    rem = merge([(max(ckpt_next(i) or a, a), b) for i, a, b in scanned
                 if b >= (max(ckpt_next(i) or a, a))])
    need = intersect(rem, want)
    defer = subtract(rem, want)

    dens = density(dfile)
    wr, wn = work(dens, rem), work(dens, need)
    br = sum(b - a + 1 for a, b in rem)
    bn = sum(b - a + 1 for a, b in need)
    print(f"\nstill unscanned      {br:>12,} blocks  {wr / 1e6:>8.1f}M logs")
    print(f"of that, matchable   {bn:>12,} blocks  {wn / 1e6:>8.1f}M logs")
    print(f"deferred             {br - bn:>12,} blocks  "
          f"{(wr - wn) / 1e6:>8.1f}M logs")
    if wn:
        print(f"\nspeedup on the remaining work: {wr / wn:.1f}x")

    if args.out:
        spans = group_work(dens, need, args.workers)
        rows2 = [(f"{args.prefix}{k + 1}", a, b)
                 for k, (a, b) in enumerate(spans)]
        # A span's work is the work of the INTERVALS inside it, not of the
        # span -- the gaps are skipped, so counting them would make a
        # balanced split look lopsided and vice versa.
        shares = [work(dens, intersect(need, [(a, b)])) for _, a, b in rows2]
        tot = sum(shares) or 1.0
        p = SWEEP / args.out
        p.write_text("".join(f"{i} {a} {b}\n" for i, a, b in rows2))
        even = 1.0 / len(rows2)
        print(f"\nwrote {len(rows2)} range(s) to {p}")
        print(f"  heaviest {100 * max(shares) / tot:.1f}%, lightest "
              f"{100 * min(shares) / tot:.1f}%, even would be "
              f"{100 * even:.1f}%")
        print(f"  tail penalty vs a perfect split: "
              f"{max(shares) / tot / even:.2f}x")

    if args.intervals:
        p = SWEEP / args.intervals
        p.write_text("".join(f"i{k + 1} {a} {b}\n"
                             for k, (a, b) in enumerate(need)))
        print(f"wrote {len(need)} matchable interval(s) to {p}")

    if args.defer:
        p = SWEEP / args.defer
        p.write_text(
            "# Blocks phase 2 SKIPPED because no Kalshi trade on any of this\n"
            "# phase's markets falls within window_seconds of them, so they\n"
            "# cannot contribute a matched pair. Sweep these afterwards for a\n"
            "# tape complete over each market's whole on-chain life.\n"
            + "".join(f"d{k + 1} {a} {b}\n"
                      for k, (a, b) in enumerate(defer)))
        print(f"wrote {len(defer)} deferred range(s) to {p}")

    if args.defer_spans:
        spans = group_work(dens, defer, args.workers)
        p = SWEEP / args.defer_spans
        p.write_text("".join(f"x{k + 1} {a} {b}\n"
                             for k, (a, b) in enumerate(spans)))
        print(f"wrote {len(spans)} deferred span(s) to {p}")


if __name__ == "__main__":
    main()
