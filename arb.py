#!/usr/bin/env python
"""
SINGLE ENTRY POINT for the whole project. Run it from anywhere:

    python arb.py                         list the stages
    python arb.py run popvote-2024-v2     the whole pipeline for one event
    python arb.py run --all               every event that has an event.json
    python arb.py validate popvote-2024-v2
    python arb.py compare popvote-2024 popvote-2024-v2

A bare first argument that is not a stage name is taken as an event slug, so

    python arb.py popvote-2024-v2

is shorthand for `run popvote-2024-v2` — the common case stays short.

WHY THIS FILE EXISTS. The pipeline lives in the `arbpipe` package under `src/`,
which is the standard "src layout": it keeps the importable code out of the
project root so `events/`, `docs/` and `notes/` can never shadow a module. The
cost of that layout is that `src/` must be on `sys.path`. This launcher puts it
there, so the package needs NO `pip install` to run. If you do install it
(`pip install -e .`), `python -m arbpipe.cli` works identically from anywhere.

Each stage is also runnable on its own, which is what the orchestrator does
internally and what you want when re-running one step:

    cd src && python -m arbpipe.fetch.kalshi popvote-2024-v2
"""
import runpy
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"

# Friendly name -> module. The orchestrator (`run`) calls most of these itself;
# the individual entries are here for re-running a single stage by hand.
STAGES = {
    "run":             ("arbpipe.cli", "whole pipeline for an event (or --all)"),
    "resolve":         ("arbpipe.resolve", "market ids -> events/<slug>/event.json"),

    "fetch-kalshi":    ("arbpipe.fetch.kalshi", "Kalshi trades -> raw/"),
    "fetch-poly":      ("arbpipe.fetch.polymarket_dataapi",
                        "Polymarket Data API v2 trades -> raw/"),
    "fetch-poly-rpc":  ("arbpipe.fetch.polymarket_rpc",
                        "Polymarket OrderFilled logs -> raw/ (GROUND TRUTH)"),

    "clean-kalshi":    ("arbpipe.clean.kalshi", "raw -> clean/ (shared schema)"),
    "clean-poly":      ("arbpipe.clean.polymarket_dataapi",
                        "raw -> clean/ (shared schema)"),
    "clean-poly-rpc":  ("arbpipe.clean.polymarket_rpc", "raw RPC -> clean/"),
    "build-kalshi-report": ("arbpipe.clean.kalshi_reporting",
                        "Kalshi clean tape from the PUBLISHED reports"),

    "verify-poly-onchain": ("arbpipe.verify.polymarket_onchain",
                        "check a Polymarket tape against the CHAIN"),

    "validate":        ("arbpipe.verify.validate",
                        "check both tapes against independent ground truth"),
    "compare":         ("arbpipe.verify.compare",
                        "diff two collections of the SAME market pair"),
    "verify-kalshi-report": ("arbpipe.verify.kalshi_reporting",
                        "Kalshi tapes vs Kalshi's PUBLISHED trade reports"),
    "reference-match": ("arbpipe.verify.reference_matcher",
                        "reproduce the reference matcher, for provenance"),

    "merge":           ("arbpipe.arbitrage.merge",
                        "clean tapes -> the 4 sorted-for-arb CSVs"),
    "match":           ("arbpipe.arbitrage.match",
                        "merged tape -> arbitrage_final + matched_trades"),
    "summary":         ("arbpipe.arbitrage.summary", "per-venue P&L -> results.txt"),

    "charts":          ("arbpipe.report.charts", "charts.html + 3 PNGs"),
    "reliability":     ("arbpipe.report.reliability",
                        "per-event grade: how much of each Net is established"),
    "sync":            ("arbpipe.report.sync",
                        "venue synchronisation timing (needs pandas)"),
}


def usage() -> None:
    print(__doc__.strip())
    print("\nSTAGES")
    for name, (mod, desc) in STAGES.items():
        print(f"  {name:<17} {desc}")
        print(f"  {'':<17}   {mod}")
    print("\nLegacy scripts for DEAD data sources: src/arbpipe/legacy/ "
          "(see its README).")


def main() -> None:
    argv = sys.argv[1:]
    if not argv or argv[0] in ("-h", "--help", "help"):
        usage()
        return

    name = argv[0]
    if name in STAGES:
        module, rest = STAGES[name][0], argv[1:]
    else:
        # Not a stage — treat it as a slug (or an orchestrator flag like --all)
        # and run the full pipeline, which is what you almost always want.
        module, rest = STAGES["run"][0], argv

    # src/ on sys.path is what makes `arbpipe` importable without installing.
    sys.path.insert(0, str(SRC))
    sys.argv = [module, *rest]
    runpy.run_module(module, run_name="__main__")


if __name__ == "__main__":
    main()
