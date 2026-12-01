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
import codecs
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


def gz_lines(path, damage):
    """Lines of a concatenated-gzip part, surviving a corrupt member.

    WHY NOT `gzip.open`. A part file is APPENDED to: the supervisor relaunches
    a killed worker and the new one adds gzip members to the file the dead one
    left mid-write. gzip members concatenate, so a corrupt member usually sits
    in the MIDDLE of the file with perfectly good members after it -- and a
    reader that stops at the first error drops every log past it. That cost
    256 `OrderFilled` logs on dni-gabbard alone, in blocks the sweep HAD
    scanned, which then read as "this market did not trade". The loss was
    silent: the merge reported the part as truncated-but-OK, because the
    worker's checkpoint had passed its range and a checkpoint describes what
    was written, not what can still be read.

    So on a bad member, resync to the next member header and keep going.
    `damage` collects one entry per member that would not decompress, so the
    caller can still report the part as damaged even when everything was
    recovered.

    IT READS IN CHUNKS and never holds the file, or a whole member, in memory.
    presidential-2024's tape is 4.38M logs and decompressing one member of it
    in one piece is a MemoryError -- which killed the merge for that event,
    one of only two whose Net comes from the chain. `gzip.open` streamed, so
    anything replacing it has to stream too.
    """
    MAGIC = b"\x1f\x8b\x08"
    CHUNK = 1 << 18
    dec = codecs.getincrementaldecoder("utf-8")("ignore")
    with path.open("rb") as fh:
        pending = b""               # raw bytes read but not yet decompressed
        tail = ""                   # a line split across chunks or members
        eof_file = False
        while True:
            d = zlib.decompressobj(16 + zlib.MAX_WBITS)
            broke = False
            # Whether this member was ever fed anything. Without it, the
            # clean end of a file looks like damage: the loop opens one more
            # decompressor, reads zero bytes, and that fresh object has not
            # reached eof -- so every sound part was reported damaged, which
            # would send the sweep off to re-scan ranges that are complete.
            got_input = False
            while not d.eof:
                if not pending:
                    pending = fh.read(CHUNK)
                    if not pending:
                        eof_file = True
                        break
                got_input = True
                try:
                    out = d.decompress(pending)
                except zlib.error:
                    broke = True
                    break
                # Non-empty only once this member has ended; everything else
                # was consumed.
                pending = d.unused_data
                if out:
                    # Strip the carriage returns by hand: the fetcher writes
                    # its parts in text mode on Windows, so every record ends
                    # "\r\n". `gzip.open` undid that invisibly and reading the
                    # bytes does not. Leaving the "\r" on means the merge
                    # writes "}\r" + "\n", text mode expands it to "}\r\r\n",
                    # and the tape reads back as one record followed by one
                    # BLANK line -- which the cleaner hands to json.loads.
                    # Normalise BOTH "\r\n" and a lone "\r" to "\n". Handling
                    # only "\r\n" is not enough and the reason is nasty: a
                    # tape already written as "}\r\r\n" becomes "}\r", the
                    # merge writes "}\r" + "\n", text mode expands it to
                    # "}\r\r\n" again, and the damage survives every re-merge.
                    tail += (dec.decode(out).replace("\r\n", "\n")
                             .replace("\r", "\n"))
                    if "\n" in tail:
                        *done, tail = tail.split("\n")
                        for line in done:
                            if line.strip():
                                yield line
            if broke or (got_input and not d.eof):
                # The tail of a half-written member is a half-written line.
                damage.append(path.name)
                tail = ""
            if broke:
                # Resync: find the next member header. Search a bounded,
                # sliding window so a damaged 4GB part cannot be read into
                # memory to look for it.
                window = pending[1:] if pending else b""
                found = -1
                while True:
                    found = window.find(MAGIC)
                    if found >= 0:
                        pending = window[found:]
                        break
                    more = fh.read(CHUNK)
                    if not more:
                        return
                    window = window[-2:] + more
                if found < 0:
                    return
            elif eof_file and not pending:
                break
        for line in tail.split("\n"):
            if line.strip():
                yield line


def merge(ev, apply_it):
    parts = parts_for(ev)
    if not parts:
        return None
    seen = set()
    kept = dup = 0
    lo = hi = None
    reach = {}          # worker suffix -> highest block recovered from it
    truncated = []
    damaged = set()     # parts we must NOT delete: they are the only copy
    out = ev.poly_rpc_raw_gz
    tmp = out.with_suffix(".gz.part")
    # newline="" keeps text mode from turning each "\n" into os.linesep. On
    # Windows that translation is what let one stray "\r" double every line
    # in the tape, so the tape is written LF-only and the class is closed at
    # the source rather than only cleaned up on the way in.
    fh = (gzip.open(tmp, "wt", encoding="utf-8", newline="")
          if apply_it else None)
    try:
        for p in parts:
            # <stem>.<suffix>.jsonl.gz -> suffix. The already-merged file is
            # <stem>.jsonl.gz and has no suffix field, so [-3] would return a
            # slice of the condition hex and collide in `reach`.
            sfx = ("merged" if p == ev.poly_rpc_raw_gz
                   else p.name.split(".")[-3])
            top = None
            damage = []
            try:
                for line in gz_lines(p, damage):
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
                if damage:
                    truncated.append((sfx, f"{len(damage)} bad member"))
                    damaged.add(p)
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
                damaged.add(p)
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
            #
            # A DAMAGED part is kept too, and that is not tidiness. Its bytes
            # are the only copy of whatever the reader could not decode, so
            # deleting it converts a recoverable problem into a re-scan. That
            # is exactly what happened on 2026-11-30: eight parts were read,
            # reported truncated-but-OK, and then unlinked, and the logs
            # stranded behind their corrupt members had to be fetched again.
            if q != out and q not in damaged:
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
        # WHAT A CHECKPOINT DOES AND DOES NOT PROVE. This check used to pass a
        # truncated part whenever its worker's CHECKPOINT had passed the end
        # the manifest claims, reasoning that the fetcher flushes every handle
        # before writing the checkpoint, so a checkpoint at block N proves
        # every log below N is on disk. The first half is true and the
        # conclusion does not follow: being ON DISK is not being READABLE. A
        # corrupt member stops a sequential reader dead, and the logs behind
        # it are lost to the merge while the checkpoint still vouches for
        # them. Eight parts passed that test on 2026-11-30 and the merged tape
        # was missing 256 `OrderFilled` logs on dni-gabbard in swept blocks.
        #
        # The other half of the old reasoning survives, and it is why this
        # cannot simply switch to comparing `reach`: a QUIET market has no log
        # near its range end, so a short reach is normal and proves nothing
        # either. Neither number settles it alone.
        #
        # So the rule is about DAMAGE, not about distance. gz_lines now
        # resyncs past a corrupt member, and reports every member it could not
        # decode. A part with no damaged member is sound whatever its reach. A
        # part with one is UNPROVEN -- the blocks between its last readable
        # log and its claim must be re-scanned, even though some of them will
        # turn out to hold nothing. A needless re-scan costs hours; a hole
        # reads later as "this market did not trade" and costs the number.
        print(f"\n{len(trunc)} damaged part file(s) -- a worker killed, or "
              f"still running:")
        bad = []
        for k, why in sorted(trunc.items(), key=lambda kv: kv[0]):
            claim = rmap.get(k, (None, None))[1]
            ck = ckpt_next(k)
            if claim is None:
                verdict = "no manifest range"
            elif ck is None:
                verdict = "*** NO CHECKPOINT ***"
                bad.append(k)
            elif "bad member" in why:
                verdict = f"*** UNPROVEN: re-scan {reach.get(k, 0):,}..{claim:,}"
                bad.append(k)
            elif ck - 1 >= claim:
                verdict = f"OK (+{ck - 1 - claim:,} margin, no bad member)"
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
