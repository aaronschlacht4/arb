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
import csv
import io
import json
import os
import re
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
    # REPAIR. The 'negfull' parts for x1-x5, x9, x12 and x13 were damaged:
    # each had been written by a killed worker and appended to by its
    # replacement, leaving a corrupt gzip member in the middle of the file.
    # The merge's reader stopped there and the merge then deleted the parts,
    # so the logs behind the damage are gone from disk and have to be fetched
    # again -- 256 `OrderFilled` logs on dni-gabbard alone, all of them in
    # deferred blocks, so no matched pair and no Net moved. New 'y' ids on
    # purpose: a worker resumes from the checkpoint named after its id, and
    # reusing 'x' would make y-work resume inside an x span.
    ("repair", "neg_repair_spans.txt", "neg_events.txt",
     "neg_repair_ivals.txt"),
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


# A worker's command line, as opposed to a command that merely NAMES one.
# `arb.py` and `fetch-poly-rpc` must be adjacent: a shell pipeline grepping
# the sweep's logs quotes the second string but never follows the first with
# it, and that distinction is the whole difference between a warning worth
# reading and one that fires every minute.
WORKER_CMD = re.compile(r"arb\.py[\"\s]+fetch-poly-rpc")


def all_scan_pids():
    """Every fetch-poly-rpc WORKER on this machine, by PID.

    MATCHES ON THE COMMAND LINE, NOT THE IMAGE NAME. Every attempt to find
    these by name failed silently -- `tasklist /FI "IMAGENAME eq python.exe"`
    and `Get-Process python` both reported nothing while eleven workers were
    demonstrably advancing their checkpoints -- because the Windows Store
    Python runs as `python3.11.exe`. An enumeration that answers "none" when
    the truth is "nine" is worse than no check at all.

    BUT THE MATCH MUST BE THE INVOCATION, NOT THE WORDS. Filtering for a
    command line merely CONTAINING "fetch-poly-rpc" reported a foreign worker
    every single poll, with a different pid each time: it was catching the
    shell pipelines inspecting the sweep, and the PowerShell query itself,
    because those command lines quote the string too. A warning that fires
    falsely once a minute is worse than no warning, because it trains you to
    ignore the one that matters. So the enumeration is unfiltered and the
    matching happens HERE, requiring `arb.py fetch-poly-rpc` adjacently --
    which a command that merely talks about the sweep does not have.
    """
    ps = ("Get-CimInstance Win32_Process | "
          "Select-Object ProcessId,CommandLine | "
          "ConvertTo-Csv -NoTypeInformation")
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-NonInteractive", "-Command", ps],
            capture_output=True, text=True, timeout=90).stdout
    except Exception:
        return None                      # cannot tell; say so, do not guess
    pids = set()
    for row in csv.reader(io.StringIO(out)):
        if len(row) < 2 or not row[0].isdigit():
            continue
        if WORKER_CMD.search(row[1] or ""):
            pids.add(int(row[0]))
    return pids


def warn_about_foreign_workers(mine):
    """Report scan processes this supervisor did not launch.

    This cost three days. An `orchestrate.py` from an earlier run stayed
    alive from 2026-11-27 and kept relaunching eleven workers against a
    manifest that had since been replaced. They wrote valid logs, so nothing
    looked broken -- but the endpoint caps AGGREGATE throughput, so they were
    taking roughly half of it the whole time, and every rate measured here
    was measured against that handicap. It is also why raising the worker
    count from 11 to 24 bought only 8%: the real count was about 20 to 33.

    The pidfile cannot catch this. It only stops a second copy of THIS
    script; orchestrate.py predates it and never honoured it.
    """
    pids = all_scan_pids()
    if pids is None:
        log("NOTE could not enumerate scan processes, so foreign workers "
            "cannot be ruled out")
        return
    foreign = pids - set(mine)
    if foreign:
        log("WARNING " + str(len(foreign)) + " fetch-poly-rpc process(es) "
            "this supervisor did not launch are running (pids "
            + ", ".join(str(x) for x in sorted(foreign)) + "). They share the "
            "endpoint's data cap, so this sweep is slower than it reports and "
            "their coverage is tracked by nothing. Stop them unless you "
            "started them deliberately.")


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


def scanned_blocks(a, b, want):
    """Blocks in [a, b) a worker actually fetches, given its --only list."""
    if want is None:
        return max(b - a, 0)
    return sum(max(min(y + 1, b) - max(x, a), 0) for x, y in want)


def run_phase(label, range_file, event_file, only=None):
    rs = ranges(range_file)
    want = None
    if only:
        want = sorted((a, b) for _, a, b in ranges(only))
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
        warn_about_foreign_workers([q.pid for q in procs.values()])
        # Count only blocks a worker will actually FETCH. With --only, the
        # span includes intervals the worker skips, and counting those made
        # this phase report 14.2M blocks outstanding against a true 6.3M --
        # the same mistake the fetcher's own progress line had, where
        # distance travelled was read as work done.
        swept = sum(scanned_blocks(a, min(max(ckpt_next(i) or a, a), b + 1),
                                   want)
                    for i, a, b in rs)
        total = sum(scanned_blocks(a, b + 1, want) for i, a, b in rs)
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
