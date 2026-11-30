#!/usr/bin/env python
"""Where the on-chain sweep actually is, and when it will finish.

Run it any time, including from a different session than the one that started
the sweep -- it reads checkpoints and logs, and holds no state of its own:

    python scripts/sweep_status.py                 # progress now
    python scripts/sweep_status.py --measure 900   # also measure the rate

WHY NOT JUST COUNT BLOCKS. Blocks are the wrong unit and reporting them
overstates progress. `OrderFilled` density varies by more than three orders of
magnitude across this range -- a near-empty 2024 block against a 2026 block
with dozens of fills -- and the endpoint caps on DATA VOLUME, not on request
rate. So a worker's speed in blocks/min says almost nothing about how much
work is left in its range, and extrapolating from it quietly flatters the
estimate: the sparse ranges finish early and the dense ones are what you wait
for. This weights every block by the measured density around it, so "percent
done" means percent of LOGS, which is the thing that costs time.

Crashes are reported next to progress on purpose. A rate alone looks healthy
while workers die and resume in a loop, because the supervisor keeps them
moving -- the two numbers are only meaningful together.
"""
import argparse
import json
import pathlib
import re
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
SWEEP = ROOT / "cache" / "poly_sweep"

# (label, span manifest, density probes, --only interval list or None).
# A phase with an only-list scans just the intervals inside each span, so its
# work must be measured over those intervals. Measuring the whole span would
# count 12.2M deliberately skipped blocks as outstanding and report a phase
# that is nearly done as barely started.
# The deferred phase is listed so its rate can be measured, but it is NOT
# part of the headline: it sweeps blocks that cannot change a matched pair,
# so folding its 178M logs into "percent done" buried the figure that
# matters. DEFERRED names it; totals() leaves such phases out.
PHASES = [("main", "rebal_ranges_r.txt", "density.json", None),
          ("neg", "neg_matchable.txt", "neg_density.json",
           "neg_matchable_ivals.txt"),
          ("negfull", "neg_deferred_spans.txt", "neg_density.json",
           "neg_deferred.txt")]
DEFERRED = {"negfull"}


def ranges(name):
    out = []
    p = SWEEP / name
    if not p.exists():
        return out
    for line in p.read_text().splitlines():
        if line.strip():
            i, a, b = line.split()
            out.append((i, int(a), int(b)))
    return out


def density_fn(name):
    """(block -> density, unit) from a probe file, or (None, None).

    TWO FORMATS, AND THE UNIT MATTERS. A bare list of [block, count] pairs is
    the old format: counts over a fixed window, proportional to density but
    not calibrated to it. The newer prober writes
    {"unit": "logs_per_block", ...} with an actual rate.

    The unit has to travel with the numbers, because combining the two is
    silently wrong rather than noisily wrong. main's counts run to 17,327 and
    neg's rates to 194, so adding them made the neg phase about 1% of a
    "total" that was really main alone -- a combined progress figure that
    looked fine and ignored a whole phase.
    """
    p = SWEEP / name
    if not p.exists():
        return None, None
    d = json.load(p.open())
    if isinstance(d, dict):
        probes, unit = d.get("probes", []), d.get("unit", "unknown")
    else:
        probes, unit = d, "relative_count"
    if not probes:
        return None, None

    def at(b):
        return min(probes, key=lambda e: abs(e[0] - b))[1]

    return at, unit


def work(dens, a, b, step=50_000):
    """Density-weighted size of [a, b), in arbitrary but consistent units."""
    if b <= a:
        return 0.0
    if dens is None:
        return float(b - a)
    tot = 0.0
    x = a
    while x < b:
        nx = min(x + step, b)
        tot += dens((x + nx) // 2) * (nx - x)
        x = nx
    return tot


def ckpt_next(i, tries=3):
    """A worker's next_block, retried, because a half-written read is a LIE.

    Workers launched before checkpointing became atomic still truncate and
    rewrite the file, so a read can land in the gap and fail to parse. Every
    caller used to treat that as "no checkpoint" and fall back to the range
    start, which counts that worker's whole range as unscanned -- the sweep's
    own progress figure went DOWN from 23.6% to 23.4% between two samples a
    minute apart. Retrying costs microseconds and removes the artifact;
    `None` now means genuinely absent.
    """
    for p in ROOT.glob(f"events/*/raw/multiscan_*.{i}.checkpoint.json"):
        for attempt in range(tries):
            try:
                return json.loads(p.read_text())["next_block"]
            except (ValueError, OSError, KeyError):
                time.sleep(0.05)
    return None


def crashes():
    out = {}
    for p in (SWEEP / "sup.log", SWEEP / "orch.log"):
        if p.exists():
            out[p.name] = len(re.findall(r"relaunching",
                                         p.read_text(errors="replace")))
    return out


def only_intervals(name):
    """The intervals a phase actually scans, or None if it scans everything."""
    if not name:
        return None
    p = SWEEP / name
    if not p.exists():
        return None
    out = []
    for line in p.read_text().splitlines():
        if line.strip() and not line.lstrip().startswith("#"):
            _, a, b = line.split()[:3]
            out.append((int(a), int(b)))
    return sorted(out) or None


def clip(ivs, a, b):
    """The part of `ivs` inside [a, b)."""
    if ivs is None:
        return [(a, b)] if b > a else []
    out = []
    for x, y in ivs:
        x, y = max(x, a), min(y + 1, b)
        if x < y:
            out.append((x, y))
    return out


def snapshot():
    """(per-phase rows, totals) of work done/left and blocks done/left."""
    phases = []
    for label, rfile, dfile, ofile in PHASES:
        rs = ranges(rfile)
        if not rs:
            continue
        dens, unit = density_fn(dfile)
        ivs = only_intervals(ofile)
        rows = []
        for i, a, b in rs:
            nb = min(max(ckpt_next(i) or a, a), b + 1)
            dn = clip(ivs, a, nb)
            lf = clip(ivs, nb, b + 1)
            rows.append({
                "id": i, "lo": a, "hi": b, "at": nb,
                "wdone": sum(work(dens, x, y) for x, y in dn),
                "wleft": sum(work(dens, x, y) for x, y in lf),
                "bdone": sum(y - x for x, y in dn),
                "bleft": sum(y - x for x, y in lf),
                "done": nb > b,
            })
        phases.append({"label": label, "rows": rows, "unit": unit,
                       "calibrated": dens is not None})
    return phases


def totals(phases):
    """Work/block done and left, SUMMED ONLY OVER CALIBRATED PHASES.

    An uncalibrated phase's "work" is a raw block count, and a calibrated
    one's is density-weighted. Adding the two produces a number with no unit
    and a percentage that means nothing, so they are kept apart and the
    uncalibrated phases are reported separately. Blocks are summed across all
    phases because a block is a block.
    """
    # Group by UNIT, not merely by "has probes". Phases measured in
    # different units cannot be added; the largest same-unit group is the
    # most that can honestly be combined.
    byunit = {}
    for p in phases:
        if p["calibrated"] and p["label"] not in DEFERRED:
            byunit.setdefault(p["unit"], []).append(p)
    cal = max(byunit.values(), key=lambda g: len(g)) if byunit else []
    wd = sum(r["wdone"] for p in cal for r in p["rows"])
    wl = sum(r["wleft"] for p in cal for r in p["rows"])
    bd = sum(r["bdone"] for p in phases for r in p["rows"])
    bl = sum(r["bleft"] for p in phases for r in p["rows"])
    return wd, wl, bd, bl


def active(phases):
    """The phase workers are on now: the first with anything left to do."""
    for p in phases:
        if any(not r["done"] for r in p["rows"]):
            return p
    return None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--measure", type=int, metavar="SECONDS",
                    help="sample twice this far apart and report the rate")
    args = ap.parse_args()

    phases = snapshot()
    if not phases:
        raise SystemExit("no range manifests under cache/poly_sweep/")

    for p in phases:
        n = len(p["rows"])
        fin = sum(1 for r in p["rows"] if r["done"])
        wd = sum(r["wdone"] for r in p["rows"])
        wl = sum(r["wleft"] for r in p["rows"])
        note = "" if p["calibrated"] else "   (no density probes: blocks only)"
        print(f"\n{p['label']}: {fin}/{n} range(s) finished"
              f"  {100 * wd / (wd + wl) if wd + wl else 100:.1f}% of work{note}")
        print(f"  {'rng':<5}{'at block':>14}{'work %':>9}{'blocks left':>14}")
        for r in p["rows"]:
            tot = r["wdone"] + r["wleft"]
            pc = 100 * r["wdone"] / tot if tot else 100.0
            mark = "  DONE" if r["done"] else ""
            print(f"  {r['id']:<5}{r['at']:>14,}{pc:>8.1f}%"
                  f"{r['bleft']:>14,}{mark}")

    wd, wl, bd, bl = totals(phases)
    units = {}
    for p in phases:
        if p["label"] in DEFERRED:
            continue
        units.setdefault(p["unit"] if p["calibrated"] else None,
                         []).append(p["label"])
    biggest = max((g for u, g in units.items() if u), key=len, default=[])
    cal = biggest
    unc = [lab for u, g in units.items() for lab in g if u is None
           or g is not biggest]
    if wd + wl:
        print(f"\nWORK ({'+'.join(cal)})  "
              f"{100 * wd / (wd + wl):.1f}% done")
    for u, g in sorted(units.items(), key=lambda kv: str(kv[0])):
        if g is biggest:
            continue
        why = ("no density probes" if u is None
               else f"probed in '{u}', a different unit")
        print(f"  {', '.join(g)}: {why}, so its share of the work is NOT "
              f"folded into the figure above")
    print(f"BLOCKS (all phases)  {100 * bd / (bd + bl):.1f}% done"
          f"   ({bl:,} left)")
    c = crashes()
    if c:
        print("worker relaunches: "
              + ", ".join(f"{k} {v}" for k, v in sorted(c.items()))
              + "   (cumulative, not since last check)")

    if args.measure:
        # The ETA is for the ACTIVE PHASE ONLY. The phases run in series and
        # the later one's rows have not started, so including them would mix
        # a measured rate with ranges no worker has touched.
        ph = active(phases)
        if ph is None:
            print("\nnothing left to measure: every range is finished")
            return
        key = "wdone" if ph["calibrated"] else "bdone"
        rest = "wleft" if ph["calibrated"] else "bleft"
        unit = "work units" if ph["calibrated"] else "blocks"
        d0 = sum(r[key] for r in ph["rows"])
        c0 = sum(crashes().values())
        time.sleep(args.measure)
        ph2 = active(snapshot()) or ph
        d1 = sum(r[key] for r in ph2["rows"])
        left = sum(r[rest] for r in ph2["rows"])
        mins = args.measure / 60.0
        rate = (d1 - d0) / mins
        hurt = sum(crashes().values()) - c0
        print(f"\nMEASURED over {mins:.1f} min on phase '{ph['label']}'")
        print(f"  rate      {rate:,.0f} {unit}/min")
        print(f"  crashes   {hurt} in the window"
              + ("" if hurt else "   (workers are not dying)"))
        if rate > 0:
            print(f"  ETA       {left / rate / 60:.1f} h to finish this phase")
            if not ph["calibrated"]:
                print("  NOTE measured in blocks, not work: this phase has no "
                      "density probes, so the figure is only as good as the "
                      "assumption that its remaining blocks are as dense as "
                      "the ones already swept.")
        else:
            print("  *** NO PROGRESS IN THE WINDOW -- check cache/poly_sweep/"
                  "sup.log and the sw_*.log worker logs")


if __name__ == "__main__":
    main()
