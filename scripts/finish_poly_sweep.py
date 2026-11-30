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
import zlib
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
    """({worker id: (start, end)}, [declared gaps]) from the manifest(s).

    A manifest may DECLARE a span it deliberately does not cover:

        #gap 81163581 85541934  no neg-risk market was live here

    The neg-risk markets trade in two spans with 4.4 million empty blocks
    between them; scanning that would cost hours and find nothing. But the
    exception has to be WRITTEN DOWN rather than inferred, because an
    undeclared gap is indistinguishable from a worker that never ran, and
    both read later as "this market did not trade". Declaring it makes the
    claim auditable: `scripts/check_scan_windows.py --swept` is what checks
    that no region able to affect a Net falls inside a declared gap.

    Blank lines and ordinary `#` comments are ignored.
    """
    out, declared = {}, []
    for p in paths:
        for line in Path(p).read_text().splitlines():
            s = line.strip()
            if not s:
                continue
            if s.startswith("#"):
                parts = s.lstrip("#").split()
                if parts and parts[0] == "gap" and len(parts) >= 3:
                    declared.append((int(parts[1]), int(parts[2])))
                continue
            i, a, b = line.split()[:3]
            out[i] = (int(a), int(b))
    return out, declared


def check_coverage(ranges, declared=()):
    """The ranges must tile one span, bar gaps the manifest declares.

    COMPARE AGAINST THE FURTHEST END SEEN, NOT THE PREVIOUS RANGE'S END.
    Comparing adjacent pairs is only correct when the ranges are disjoint. It
    invented 14 gaps on a real merge: the manifests describe three passes over
    the same blocks, so a long range sorts ahead of short ones nested inside
    it, and every boundary between those short ones looked like a hole the
    long range had in fact already covered.

    The error is one-directional -- the previous end is never greater than the
    furthest end, so a real gap could not be hidden by it, only invented or
    overstated. That is the safe direction, but it is not harmless: it refuses
    a sound merge, and the obvious way out is to declare the phantom gaps in
    the manifest, which switches the check off exactly where it was working.
    """
    gaps, overlaps = [], []
    reach = None                       # furthest block covered so far
    for a, b in ranges:                # sorted by start
        if reach is not None:
            if a > reach + 1:
                hole = (reach + 1, a - 1)
                # Only a gap the manifest declares, and declares IN FULL, is
                # allowed. A declaration covering part of a hole leaves the
                # rest unexplained, so the hole still counts.
                if not any(d0 <= hole[0] and d1 >= hole[1]
                           for d0, d1 in declared):
                    gaps.append(hole)
            elif a <= reach:
                overlaps.append((a, min(b, reach)))
        reach = b if reach is None else max(reach, b)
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
    """Every part file for this event, PLUS an already-merged file.

    THE MERGED FILE IS AN INPUT, NOT JUST AN OUTPUT. A sweep can merge more
    than once -- the matchable pass finishes hours before the completeness
    pass that follows it, and its results are worth merging immediately.
    Excluding `poly_rpc_raw_gz` here meant the second merge read only the new
    parts and then `tmp.replace(out)` overwrote the first merge's output,
    silently discarding every log it held. Reading it back in makes a merge
    additive: the dedupe on (transactionHash, logIndex) already handles it
    appearing alongside parts whose logs it contains.
    """
    stem = ev.poly_rpc_raw_jsonl.stem          # ...orderfilled_<cond>
    parts = sorted(q for q in ev.raw_dir.glob(stem + ".*.jsonl.gz")
                   if q != ev.poly_rpc_raw_gz)
    if ev.poly_rpc_raw_gz.exists():
        parts.insert(0, ev.poly_rpc_raw_gz)
    return parts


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
            # <stem>.<suffix>.jsonl.gz -> suffix. The already-merged file is
            # <stem>.jsonl.gz and has no suffix field, so [-3] would return a
            # slice of the condition hex and collide in `reach`.
            sfx = ("merged" if p == ev.poly_rpc_raw_gz
                   else p.name.split(".")[-3])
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
            except (EOFError, gzip.BadGzipFile, OSError, zlib.error) as e:
                # A gzip stream being appended to carries no end-of-stream
                # marker until it is closed, and a KILLED worker leaves one
                # that way for good. Everything up to its last flush is still
                # valid, so keep it.
                #
                # zlib.error IS IN THIS LIST AND MUST BE. It is NOT a subclass
                # of OSError, so without it a part truncated in the middle of
                # a deflate block -- rather than cleanly at a member boundary
                # -- raised past this handler, and the caller's generic
                # `except Exception` skipped THE WHOLE EVENT with one ERROR
                # line. That discards every part file for that market instead
                # of keeping what was flushed, and the sweep has had 19 worker
                # relaunches, so mid-block truncation is the common case here,
                # not a rare one. Keep it -- but record the truncation, and let the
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
        for q in parts:
            # `out` has just been replaced by the merge that read it; deleting
            # it here would delete the merge itself.
            if q != out:
                q.unlink()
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

    rmap, declared = read_ranges(args.ranges)
    ranges = sorted(rmap.values())
    gaps, overlaps = check_coverage(ranges, declared)
    span = (ranges[0][0], ranges[-1][1])
    print(f"{len(ranges)} swept range(s) spanning {span[0]:,}..{span[1]:,}")
    for d0, d1 in declared:
        print(f"  declared gap {d0:,}..{d1:,} ({d1 - d0 + 1:,} blocks) -- "
              f"accepted because the manifest says so; "
              f"check_scan_windows.py --swept is what verifies it")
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
        # An event can legitimately keep ZERO logs: a market whose token ids
        # never appear in the swept range leaves lo/hi as None. That is a
        # finding to report, not a crash -- formatting None killed this report
        # after four events, which also discarded the merge of every event
        # after it in the same run.
        span = ("no logs in range" if r["lo"] is None
                else f"{r['lo']:,}..{r['hi']:,}")
        print(f"{r['slug']:<28}{r['parts']:>6}{r['kept']:>12,}{r['dups']:>8,}"
              f"  {span}")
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
