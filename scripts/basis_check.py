#!/usr/bin/env python
"""Drill-down report: which events have genuine BASIS, not a thin-day artifact.

The analysis itself lives in `arbpipe.verify.basis` so that this report and the
per-event grade in `arbpipe.report.reliability` cannot drift apart.

    python scripts/basis_check.py              # all events
    python scripts/basis_check.py <slug> ...
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from arbpipe.eventlib import EVENTS_DIR  # noqa: E402
from arbpipe.verify.basis import BASIS, MIN_TRADES, analyse  # noqa: E402

sys.stdout.reconfigure(encoding="utf-8", errors="replace")


def main():
    slugs = sys.argv[1:] or sorted(
        p.parent.name for p in EVENTS_DIR.glob("*/event.json"))
    rows = [r for r in (analyse(s) for s in slugs) if r]
    rows.sort(key=lambda r: -r["worst_gap_liquid"])

    print(f"liquid day = both venues >= {MIN_TRADES} trades; "
          f"basis threshold = {BASIS}\n")
    print(f"{'event':<26}{'days':>5}{'liq':>5}{'thin':>5}"
          f"{'worst(any)':>11}{'worst(liquid)':>14}{'liq days>thr':>13}  verdict")
    print("-" * 100)
    for r in rows:
        v = ("BASIS" if r["big_liquid"] else
             ("thin-only outlier" if r["big_thin"] else "clean"))
        print(f"{r['slug']:<26}{r['days']:>5}{r['liquid_days']:>5}"
              f"{r['thin_days']:>5}{r['worst_gap_any']:>11.3f}"
              f"{r['worst_gap_liquid']:>14.3f}{len(r['big_liquid']):>13}  {v}")

    bad = [r for r in rows if r["big_liquid"]]
    print(f"\n{len(rows)} events; {len(bad)} with genuine basis on liquid days")
    for r in bad:
        print(f"\n  {r['slug']}: {len(r['big_liquid'])} liquid day(s) over "
              f"{BASIS}")
        for d, g, nk, np_ in r["big_liquid"][:8]:
            print(f"      {d}  gap {g:+.3f}   kalshi n={nk:,}  poly n={np_:,}")
    thinonly = [r for r in rows if r["big_thin"] and not r["big_liquid"]]
    if thinonly:
        print(f"\n{len(thinonly)} event(s) whose alarming gap is THIN-DAY ONLY "
              f"(a daily mean from a handful of trades):")
        for r in thinonly:
            d, g, nk, np_ = max(r["big_thin"], key=lambda x: abs(x[1]))
            print(f"      {r['slug']:<26} worst {g:+.3f} on {d} "
                  f"(kalshi n={nk}, poly n={np_})")


if __name__ == "__main__":
    main()
