#!/usr/bin/env python
"""Keep the on-chain sweep running to completion, unattended.

This replaces orchestrate.py, which only waited and then launched phase 2. It
was not enough: on 2026-11-27 the machine slept, and every detached worker AND
the orchestrator died with it. Nothing was lost -- the fetcher checkpoints, so
a relaunch resumes -- but 40 hours passed with no progress and no one to notice.

So this supervises instead of waiting:

  * RELAUNCHES any worker that is not running and has not finished. A worker
    dies from an RPC timeout, a transient 429, or the machine sleeping. All
    three are normal over a 24-hour scan and none of them should end the sweep.
  * CHAINS the phases. Phase 1 is the 30 main-exchange markets, phase 2 the 5
    neg-risk ones; they need separate passes because eth_getLogs filters by
    contract address. Phase 2 starts itself.
  * IS SAFE TO RE-RUN. If the machine sleeps again, this process dies too --
    nothing in userspace survives that. Re-running it picks every worker back
    up from its checkpoint. A pidfile stops two supervisors from racing, which
    would double-launch a suffix and write its logs twice.

    python scripts/supervise_poly_sweep.py          # run detached
"""
import json
import os
import pathlib
import subprocess
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parents[1]
SWEEP = ROOT / "cache" / "poly_sweep"
POLL = 60

# (label, span manifest, event list, --only interval list or None).
#
# The neg phase runs in TWO passes. The first scans only blocks where a Kalshi
# trade falls within window_seconds, which is 5.9x less data and therefore
# 5.9x less time, because the endpoint caps data volume and not request rate.
# The second sweeps everything the first skipped, so the tape still ends up
# complete over each market's whole on-chain life -- the saving is in the
# ORDER, not in dropping anything. The matching result lands in hours; the
# completeness pass can take as long as it likes.
PHASES = [
    ("main", "rebal_ranges_r.txt", "main_events.txt", None),
    ("neg", "neg_matchable.txt", "neg_events.txt", "neg_matchable_ivals.txt"),
    ("negfull", "neg_deferred_spans.txt", "neg_events.txt", "neg_deferred.txt"),
]


def log(msg):
    print("[" + time.strftime("%Y-%m-%d %H:%M:%S") + "] " + msg, flush=True)


def ranges(name):
    out = []
    for line in (SWEEP / name).read_text().splitlines():
        # Skip blanks and comments. A manifest may carry a `#gap` declaration
        # for a span deliberately not covered; the assembler reads those, the
        # supervisor only needs the ranges.
        if line.strip() and not line.lstrip().startswith("#"):
            i, a, b = line.split()[:3]
            out.append((i, int(a), int(b)))
    return out


def ckpt_next(suffix):
    """A worker's recorded next_block, or None if it has never checkpointed.

    A multi-market pass writes ONE checkpoint, under the first event of its
    slug list, so search rather than assume where it landed.
    """
    pat = "events/*/raw/multiscan_*." + suffix + ".checkpoint.json"
    for p in ROOT.glob(pat):
        try:
            return json.loads(p.read_text())["next_block"]
        except Exception:
            pass
    return None


def finished(i, end):
    nb = ckpt_next(i)
    return nb is not None and nb > end


def claim_pidfile():
    """One supervisor at a time. A stale pidfile from a killed run is taken."""
    pf = SWEEP / "supervisor.pid"
    if pf.exists():
        try:
            old = int(pf.read_text().strip())
        except Exception:
            old = None
        if old and alive(old):
            log("a supervisor is already running as pid " + str(old)
                + " -- exiting rather than racing it")
            raise SystemExit(0)
        log("taking over a stale pidfile (pid " + str(old) + " is gone)")
    pf.write_text(str(os.getpid()))
    return pf


def alive(pid):
    out = subprocess.run(
        ["tasklist", "/FI", "PID eq " + str(pid), "/NH"],
        capture_output=True, text=True).stdout
    return str(pid) in out


def launch(i, a, b, events, label, only=None):
    cmd = [sys.executable, "arb.py", "fetch-poly-rpc", *events,
           "--start", str(a), "--end", str(b), "--suffix", "." + i]
    if only:
        cmd += ["--only", str(SWEEP / only)]
    # Append, never truncate: a relaunch must not erase the diagnostics that
    # explain why the previous attempt stopped.
    out = (SWEEP / ("sw_" + i + ".log")).open("a", encoding="utf-8")
    p = subprocess.Popen(cmd, cwd=ROOT, stdout=out,
                         stderr=subprocess.STDOUT)
    nb = ckpt_next(i)
    at = format(nb, ",") if nb else format(a, ",")
    log(label + ": launched " + i + " (pid " + str(p.pid) + ") at block " + at
        + " of " + format(a, ",") + ".." + format(b, ","))
    return p


def run_phase(label, range_file, event_file, only=None):
    rs = ranges(range_file)
    events = (SWEEP / event_file).read_text().split()
    log(label + ": " + str(len(rs)) + " range(s) over " + str(len(events))
        + " market(s)")
    procs = {}
    while True:
        todo = [(i, a, b) for i, a, b in rs if not finished(i, b)]
        if not todo:
            for p in procs.values():
                if p.poll() is None:
                    p.terminate()
            log(label + ": ALL " + str(len(rs)) + " RANGES COMPLETE")
            return
        for i, a, b in todo:
            p = procs.get(i)
            if p is None or p.poll() is not None:
                if p is not None:
                    log(label + ": " + i + " exited (rc " + str(p.returncode)
                        + ") short of its end -- relaunching")
                procs[i] = launch(i, a, b, events, label, only)
        swept = sum(min(max((ckpt_next(i) or a) - a, 0), b - a + 1)
                    for i, a, b in rs)
        total = sum(b - a + 1 for i, a, b in rs)
        log(label + ": " + str(len(rs) - len(todo)) + "/" + str(len(rs))
            + " done, " + format(swept, ",") + "/" + format(total, ",")
            + " blocks (" + format(100.0 * swept / total, ".1f") + "%)")
        time.sleep(POLL)


def main():
    pf = claim_pidfile()
    try:
        for label, rf, ef, only in PHASES:
            run_phase(label, rf, ef, only)
            if label == "neg":
                # Say it HERE, not at the very end. After this phase every
                # block that can produce a matched pair has been swept, so
                # the arbitrage results are complete and worth running; the
                # 'negfull' phase that follows only fills in blocks that
                # cannot change a match, and it takes far longer.
                log("MATCHABLE COVERAGE COMPLETE -- every block where a "
                    "Kalshi trade falls within window_seconds is swept. The "
                    "match results are final now; 'negfull' only completes "
                    "the tape outside those windows.")
        log("ALL SWEEPS COMPLETE -- next: "
            "python scripts/finish_poly_sweep.py --ranges "
            "cache/poly_sweep/main_covered.txt "
            "cache/poly_sweep/rebal_ranges_r.txt --apply   "
            "(then the same for the neg manifests), then clean-poly-rpc and "
            "verify-poly-onchain for each event")
    finally:
        try:
            pf.unlink()
        except Exception:
            pass


if __name__ == "__main__":
    main()
