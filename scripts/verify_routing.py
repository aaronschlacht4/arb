#!/usr/bin/env python
"""Check the one-pass sweep put every log in the right market's file.

    python scripts/verify_routing.py [--limit 20000]

THE RISK THIS COVERS. One pass pulls every OrderFilled log on an exchange and
fans each one out to whichever market owns a token id inside it, because the
event does not index the token id and so the logs are the same logs for every
market. That makes 30 markets cost one scan instead of 30 -- and it means a
routing mistake does not look like an error. A log sent to the wrong file
becomes a trade that market never made; a log sent nowhere becomes a trade
that vanishes. Both read, downstream, as ordinary data.

`tests/test_polymarket_rpc.py` pins the routing function against synthetic
logs. This checks the FILES THE SWEEP ACTUALLY WROTE, which is a different
claim: that the function that ran is the one that was tested, over real log
shapes, with the real token ids from event.json.

Two things are verified per part file:

  1. EVERY log in an event's file contains one of THAT event's token ids.
     This would catch a fan-out that leaked another market's logs in.
  2. Every log is for the exchange the event trades on. A log from the other
     exchange in this file would mean a worker was launched with a mixed set.

Read-only, and safe to run while the sweep is in flight -- a part file still
being appended is truncated mid-stream, so what has been flushed is checked
and the truncation is reported rather than treated as corruption.
"""
import argparse
import gzip
import json
import sys
import zlib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass


def token_hexes(ev):
    return {f"{int(t):064x}" for t in ev.poly_token_ids}


def check_event(ev, limit):
    parts = sorted(ev.raw_dir.glob(ev.poly_rpc_raw_jsonl.stem + ".*.jsonl.gz"))
    merged = ev.raw_dir / (ev.poly_rpc_raw_jsonl.name + ".gz")
    if merged.exists():
        parts.append(merged)
    if not parts:
        return None
    mine = token_hexes(ev)
    want_ex = (ev.poly_exchange or "").lower()
    seen = foreign_token = foreign_ex = 0
    truncated = 0
    examples = []
    for p in parts:
        try:
            with gzip.open(p, "rt", encoding="utf-8") as fh:
                for line in fh:
                    if not line.strip():
                        continue
                    o = json.loads(line)
                    seen += 1
                    if not any(t in o["data"] for t in mine):
                        foreign_token += 1
                        if len(examples) < 3:
                            examples.append((p.name, o.get("transactionHash"),
                                             o.get("logIndex")))
                    if want_ex and o.get("address", "").lower() != want_ex:
                        foreign_ex += 1
                    if seen >= limit:
                        break
        except (EOFError, gzip.BadGzipFile, OSError, zlib.error):
            truncated += 1
        if seen >= limit:
            break
    return {"slug": ev.slug, "parts": len(parts), "checked": seen,
            "foreign_token": foreign_token, "foreign_ex": foreign_ex,
            "truncated": truncated, "examples": examples}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--limit", type=int, default=20_000,
                    help="logs to check per event")
    ap.add_argument("--slugs", nargs="*")
    args = ap.parse_args()

    slugs = args.slugs or sorted(p.parent.name
                                 for p in EVENTS_DIR.glob("*/event.json"))
    hdr = (f"{'event':<28}{'parts':>6}{'checked':>10}{'wrong market':>14}"
           f"{'wrong exch':>12}")
    print(hdr)
    print("-" * len(hdr))
    bad, total, trunc = [], 0, 0
    for s in slugs:
        r = check_event(load_event(s), args.limit)
        if r is None:
            continue
        total += r["checked"]
        trunc += r["truncated"]
        flag = "" if not (r["foreign_token"] or r["foreign_ex"]) else "  ***"
        print(f"{r['slug']:<28}{r['parts']:>6}{r['checked']:>10,}"
              f"{r['foreign_token']:>14,}{r['foreign_ex']:>12,}{flag}")
        if r["foreign_token"] or r["foreign_ex"]:
            bad.append(r)

    print(f"\n{total:,} log(s) checked across {len(slugs)} event(s)")
    if trunc:
        print(f"{trunc} part file(s) were truncated mid-stream -- expected "
              f"while the sweep is running; what was flushed got checked")
    if bad:
        print(f"\n*** {len(bad)} event(s) HOLD LOGS THAT ARE NOT THEIRS. The "
              f"one-pass fan-out is wrong, and these files cannot be trusted:")
        for r in bad:
            print(f"  {r['slug']}: {r['foreign_token']:,} foreign-token, "
                  f"{r['foreign_ex']:,} foreign-exchange")
            for name, tx, li in r["examples"]:
                print(f"      {name}  tx {tx} log {li}")
        raise SystemExit(1)
    print("every log checked belongs to the market whose file holds it, and "
          "to that market's exchange")


if __name__ == "__main__":
    main()
