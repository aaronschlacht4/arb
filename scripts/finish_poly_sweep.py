#!/usr/bin/env python
"""Assemble a multi-worker on-chain sweep into one raw file per event.

A sweep runs as many processes over disjoint block ranges, each writing
`<cond>.<suffix>.jsonl.gz` into its event's raw/ directory. This merges those
parts per event, and does the two things that make the merge trustworthy:

  1. VERIFIES BLOCK COVERAGE. The parts' ranges must tile the swept span with
     no gap. A gap is indistinguishable, later, from a market that did not
     trade -- the same failure the Kalshi cache taught -- so it is checked
     against the range list the sweep was launched with, not inferred.

  2. DEDUPLICATES on (transactionHash, logIndex), which uniquely identifies a
     log. Ranges are disjoint, so duplicates should be impossible; they are
     still possible in one case, and it is worth naming. The fetcher flushes
     its gzip handles and THEN writes its checkpoint. A worker killed between
     those two writes has logs on disk that the checkpoint does not know
     about, so a resume re-scans that chunk and writes them twice. This sweep
     had its first four workers killed mid-flight to be rebalanced, so that
     case is real here and not hypothetical.

    python scripts/finish_poly_sweep.py --ranges ranges.txt [--apply]

`--ranges` is the launch manifest: lines of `<id> <start> <end>`. Several may
be passed. Without `--apply` it reports and changes nothing.
"""

import argparse
import gzip
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from arbpipe.eventlib import EVENTS_DIR, load_event  # noqa: E402

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass


def read_ranges(paths):
    """{worker id: (start, end)} from the launch manifest(s)."""
    out = {}
    for p in paths:
        for line in Path(p).read_text().splitlines():
            if line.strip():
                i, a, b = line.split()
                out[i] = (int(a), int(b))
    return out


def check_coverage(ranges):
    """The ranges must tile one contiguous span. Report every gap/overlap."""
    gaps, overlaps = [], []
    for (a1, b1), (a2, b2) in zip(ranges, ranges[1:]):
        if a2 > b1 + 1:
            gaps.append((b1 + 1, a2 - 1))
        elif a2 <= b1:
            overlaps.append((a2, b1))
    return gaps, overlaps


def ckpt_next(suffix):
    """A worker's recorded next_block, from whichever event holds its file.

    A multi-market scan writes ONE checkpoint, under the first event of its
    slug list, so this searches rather than assuming where it landed.
    """
    for p in EVENTS_DIR.glob(f"*/raw/multiscan_*.{suffix}.checkpoint.json"):
        try:
            return json.loads(p.read_text())["next_block"]
        except Exception:
            pass
    for p in EVENTS_DIR.glob(f"*/raw/*.{suffix}.checkpoint.json"):
        try:
            return json.loads(p.read_text())["next_block"]
        except Exception:
            pass
    return None


def parts_for(ev):
    """Every part file for this event, newest-suffix order irrelevant."""
    stem = ev.poly_rpc_raw_jsonl.stem          # ...orderfilled_<cond>
    return sorted(q for q in ev.raw_dir.glob(stem + ".*.jsonl.gz")
                  if q != ev.poly_rpc_raw_gz)


def merge(ev, apply_it):
    parts = parts_for(ev)
    if not parts:
        return None
    seen = set()
    kept = dup = 0
    lo = hi = None
    reach = {}          # worker suffix -> highest block recovered from it
    truncated = []
    out = ev.poly_rpc_raw_gz
    tmp = out.with_suffix(".gz.part")
    fh = gzip.open(tmp, "wt", encoding="utf-8") if apply_it else None
    try:
        for p in parts:
            sfx = p.name.split(".")[-3]        # <stem>.<suffix>.jsonl.gz
            top = None
            try:
                with gzip.open(p, "rt", encoding="utf-8") as src:
                    for line in src:
                        if not line.strip():
                            continue
                        o = json.loads(line)
                        key = (o["transactionHash"], o["logIndex"])
                        b = int(o["blockNumber"], 16)
                        top = b if top is None or b > top else top
                        if key in seen:
                            dup += 1
                            continue
                        seen.add(key)
                        kept += 1
                        lo = b if lo is None or b < lo else lo
                        hi = b if hi is None or b > hi else hi
                        if fh:
                            fh.write(line if line.endswith("\n")
                                     else line + "\n")
            except (EOFError, gzip.BadGzipFile, OSError) as e:
                # A gzip stream being appended to carries no end-of-stream
                # marker until it is closed, and a KILLED worker leaves one
                # that way for good. Everything up to its last flush is still
                # valid, so keep it -- but record the truncation, and let the
                # caller check the part still reached the block its successor
                # starts from. Silently stopping here would leave a coverage
                # hole that later reads as "this market did not trade".
                truncated.append((sfx, type(e).__name__))
            if top is not None:
                reach[sfx] = max(reach.get(sfx, 0), top)
    finally:
        if fh:
            fh.close()
    if apply_it:
        # Only now replace the real file, so a crash mid-merge cannot leave a
        # short raw file that later looks complete.
        tmp.replace(out)
        for p in parts:
            p.unlink()
    return {"slug": ev.slug, "parts": len(parts), "kept": kept, "dups": dup,
            "lo": lo, "hi": hi, "out": out, "reach": reach,
            "truncated": truncated}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ranges", nargs="+", required=True,
                    help="launch manifest(s): lines of '<id> <start> <end>'")
    ap.add_argument("--apply", action="store_true",
                    help="actually write the merged files and delete parts")
    ap.add_argument("--slugs", nargs="*")
    args = ap.parse_args()

    rmap = read_ranges(args.ranges)
    ranges = sorted(rmap.values())
    gaps, overlaps = check_coverage(ranges)
    span = (ranges[0][0], ranges[-1][1])
    print(f"{len(ranges)} swept range(s) spanning {span[0]:,}..{span[1]:,}")
    if overlaps:
        print(f"  NOTE {len(overlaps)} overlapping range(s); the merge "
              f"deduplicates, so this is handled: "
              + ", ".join(f"{a:,}..{b:,}" for a, b in overlaps[:5]))
    if gaps:
        print(f"  *** {len(gaps)} GAP(S) IN COVERAGE -- a gap reads later as "
              f"'this market did not trade'. NOT SAFE TO MERGE:")
        for a, b in gaps[:10]:
            print(f"      {a:,}..{b:,}  ({b - a + 1:,} blocks)")
        raise SystemExit(1)
    print("  coverage is contiguous with no gaps")

    slugs = args.slugs or sorted(p.parent.name
                                 for p in EVENTS_DIR.glob("*/event.json"))
    print()
    hdr = f"{'event':<28}{'parts':>6}{'logs':>12}{'dups':>8}  blocks"
    print(hdr)
    print("-" * len(hdr))
    done = 0
    reach = {}
    trunc = {}
    for s in slugs:
        try:
            r = merge(load_event(s), args.apply)
        except Exception as e:
            print(f"{s:<28}  ERROR {type(e).__name__}: {e}")
            continue
        if r is None:
            continue
        done += 1
        for k, v in r["reach"].items():
            reach[k] = max(reach.get(k, 0), v)
        for k, why in r["truncated"]:
            trunc[k] = why
        print(f"{r['slug']:<28}{r['parts']:>6}{r['kept']:>12,}{r['dups']:>8,}"
              f"  {r['lo']:,}..{r['hi']:,}")
    print(f"\n{done} event(s) {'merged' if args.apply else 'would be merged'}")

    if trunc:
        # A truncated part is safe iff its worker's CHECKPOINT passed the end
        # the manifest claims for it. The checkpoint is the right evidence and
        # the highest recovered log is not: the fetcher flushes every handle
        # and only then writes the checkpoint, so a checkpoint at block N
        # proves every log below N is on disk -- whereas a quiet market simply
        # has no log near a boundary, which would make a sound range look
        # short. Reach is printed as information only.
        print(f"\n{len(trunc)} truncated part file(s) -- a worker killed, or "
              f"still running. Checked against their checkpoints:")
        bad = []
        for k, why in sorted(trunc.items(), key=lambda kv: kv[0]):
            claim = rmap.get(k, (None, None))[1]
            ck = ckpt_next(k)
            if claim is None:
                verdict = "no manifest range"
            elif ck is None:
                verdict = "*** NO CHECKPOINT ***"
                bad.append(k)
            elif ck - 1 >= claim:
                verdict = f"OK (+{ck - 1 - claim:,} margin)"
            else:
                verdict = "*** SHORT ***"
                bad.append(k)
            print(f"    {k:<8}{why:<14} claims {str(claim):>12}  "
                  f"checkpoint {('-' if ck is None else format(ck, ',')):>12}  "
                  f"top log {reach.get(k, 0):>12,}  {verdict}")
        if bad:
            print(f"  *** {len(bad)} part(s) cannot be shown to cover what "
                  f"the manifest claims. Re-scan those ranges before "
                  f"merging; a hole here reads later as 'did not trade'.")
            raise SystemExit(1)

    if not args.apply:
        print("re-run with --apply to write them")


if __name__ == "__main__":
    main()
