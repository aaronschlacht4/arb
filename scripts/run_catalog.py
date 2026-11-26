#!/usr/bin/env python
"""Create and run an event for every paired market in events/_pairs.json.

Each row becomes events/<id>/ via `arb.py resolve`, then the whole pipeline
runs via `arb.py run`. Sequential ON PURPOSE: the Polymarket Data API throttles
server-side and shares one budget across concurrent fetches, so running these
in parallel makes the total slower, not faster (see
notes/polymarket_v2_migration.md).

Idempotent: an event whose results.txt already exists is skipped, so re-running
after an interruption picks up where it stopped.

    python scripts/run_catalog.py              # every pair
    python scripts/run_catalog.py --only iowa-2024 georgia-2024
    python scripts/run_catalog.py --skip-nonpolitical
"""
import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PAIRS = ROOT / "events" / "_pairs.json"


def sh(*args: str) -> int:
    """Run `python arb.py ...` from the project root, streaming output."""
    cmd = [sys.executable, str(ROOT / "arb.py"), *args]
    print(f"\n$ arb.py {' '.join(args)}", flush=True)
    return subprocess.run(cmd, cwd=str(ROOT)).returncode


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--only", nargs="*", help="run just these pair ids")
    ap.add_argument("--skip-nonpolitical", action="store_true")
    ap.add_argument("--skip-mismatch", action="store_true", default=True,
                    help="skip pairs flagged as not the same contract "
                         "(default: on)")
    ap.add_argument("--include-mismatch", dest="skip_mismatch",
                    action="store_false")
    args = ap.parse_args()

    pairs = json.loads(PAIRS.read_text(encoding="utf-8"))
    if args.only:
        pairs = [p for p in pairs if p["id"] in set(args.only)]

    ok, failed, skipped = [], [], []
    t_all = time.time()
    for i, p in enumerate(pairs, 1):
        pid = p["id"]
        head = f"[{i}/{len(pairs)}] {pid}"
        if args.skip_nonpolitical and p.get("nonpolitical"):
            print(f"\n=== {head}: SKIP (non-political)", flush=True)
            skipped.append((pid, "non-political"))
            continue
        if args.skip_mismatch and p.get("mismatch"):
            print(f"\n=== {head}: SKIP (mismatch: {p['mismatch'][:60]})",
                  flush=True)
            skipped.append((pid, "mismatch"))
            continue
        if not p.get("resolutions_agree"):
            print(f"\n=== {head}: SKIP (resolutions disagree)", flush=True)
            skipped.append((pid, "resolutions disagree"))
            continue

        results = ROOT / "events" / pid / "results" / "results.txt"
        if results.exists():
            print(f"\n=== {head}: already has results.txt - skipping",
                  flush=True)
            ok.append(pid)
            continue

        print(f"\n{'=' * 70}\n=== {head}\n"
              f"    kalshi {p['kalshi']}  {p['kalshi_title']}\n"
              f"    poly   {p['poly_question']}\n"
              f"    shares {p['poly_shares']:,.0f}   both resolved "
              f"{p['kalshi_result']}\n{'=' * 70}", flush=True)

        t0 = time.time()
        cfg = ROOT / "events" / pid / "event.json"
        if not cfg.exists():
            note = (f"Auto-paired from events/_pairs.json. "
                    f"Kalshi: {p['kalshi_title']} [{p['kalshi_yes_sub']}]. "
                    f"Polymarket: {p['poly_question']}. "
                    f"Polymarket volume {p['poly_shares']:,.0f} shares (Gamma). "
                    f"Both venues resolved {p['kalshi_result']}.")
            if p.get("note"):
                note += f" NOTE: {p['note']}"
            rc = sh("resolve", "--kalshi", p["kalshi"],
                    "--poly", p["condition_id"], "--slug", pid,
                    "--notes", note)
            if rc != 0:
                print(f"!! {pid}: resolve failed rc={rc}", file=sys.stderr)
                failed.append((pid, f"resolve rc={rc}"))
                continue

        rc = sh("run", pid)
        el = time.time() - t0
        if rc == 0:
            print(f"-- {pid} DONE in {el:.0f}s", flush=True)
            ok.append(pid)
        else:
            print(f"!! {pid} FAILED rc={rc} after {el:.0f}s", file=sys.stderr)
            failed.append((pid, f"run rc={rc}"))

    print(f"\n{'=' * 70}\nCATALOG RUN COMPLETE in {time.time() - t_all:.0f}s")
    print(f"  ok      : {len(ok)}  {', '.join(ok)}")
    print(f"  skipped : {len(skipped)}")
    for pid, why in skipped:
        print(f"      {pid}: {why}")
    print(f"  failed  : {len(failed)}")
    for pid, why in failed:
        print(f"      {pid}: {why}")
    print("CATALOG-RUNNER-FINISHED")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
