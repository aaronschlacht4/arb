#!/usr/bin/env python
"""Write a gap declaration for everything a phase has NOT swept yet.

    python scripts/declare_uncovered.py --out neg_matchable_gaps.txt

WHY THIS EXISTS. The sweep merges before it is finished, on purpose: the
matchable pass completes hours ahead of the completeness pass behind it, and
the arbitrage numbers depend only on the matchable pass. But the assembler's
coverage check -- correctly -- refuses to merge a tape it cannot show to be
complete, and the honest way past that is not to switch the check off. It is
to state precisely which blocks are missing and why, so the check can verify
the rest and the merged tape carries its own record of what it does not hold.

COVERED means swept, not planned. A worker's span is not evidence; its
CHECKPOINT is. The fetcher flushes every handle and only then writes the
checkpoint, so a checkpoint at block N proves every log below N is on disk,
whereas a span merely says where a worker was sent. The b-workers here were
killed mid-span on purpose when the plan changed, and the x-workers are still
running, so using spans would claim coverage that does not exist.
"""
import argparse
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import matchable_ranges as mr  # noqa: E402

SWEEP = ROOT / "cache" / "poly_sweep"


def swept(manifest, only=None):
    """Each range of `manifest`, clipped to its worker's checkpoint.

    With `only`, a worker scanned just the intervals inside its span, so its
    coverage is those intervals below the checkpoint -- not the whole prefix.
    """
    out = []
    for i, a, b in mr.read_ranges(manifest):
        nb = mr.ckpt_next(i)
        if nb is None or nb <= a:
            continue
        end = min(nb - 1, b)
        out.append((a, end)) if only is None else out.extend(
            mr.intersect(only, [(a, end)]))
    return mr.merge(out) if out else []


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--covered-out", default=None,
                    help="write the blocks swept by the ABANDONED and "
                         "still-running passes as an ordinary manifest. These "
                         "are on disk and count as coverage, but no manifest "
                         "describes them: their workers were killed mid-span "
                         "or have not reached the end of theirs. Without this "
                         "the declaration and the check disagree about what "
                         "is covered, and every such block is reported as a "
                         "gap it already declared away.")
    ap.add_argument("--lo", type=int, default=61_953_766)
    ap.add_argument("--hi", type=int, default=86_832_331)
    args = ap.parse_args()

    ivals = [(a, b) for _, a, b in mr.read_ranges("neg_matchable_ivals.txt")]
    defer = [(a, b) for _, a, b in mr.read_ranges("neg_deferred.txt")]

    extra = mr.merge(swept("neg_ranges.txt")             # the abandoned cut
                     + swept("neg_deferred_spans.txt",   # completeness so far
                             only=defer))
    covered = mr.merge(ivals + extra)                    # matchable: complete
    holes = mr.subtract([(args.lo, args.hi)], covered)

    if args.covered_out:
        q = SWEEP / args.covered_out
        q.write_text("".join(f"s{k + 1} {a} {b}\n"
                             for k, (a, b) in enumerate(extra)))
        print(f"wrote {len(extra)} swept range(s) to {q}")

    # Two holes can look identical and mean opposite things, so classify
    # each one against the verified lifetimes instead of asserting a reason
    # for all of them. A hole outside every lifetime holds nothing of ours;
    # a hole inside one is genuinely unscanned.
    lives = mr.merge(list(mr.LIFETIMES.values()))
    dead = [h for h in holes if not mr.intersect(lives, [h])]
    outstanding = [h for h in holes if mr.intersect(lives, [h])]

    p = SWEEP / args.out
    lines = [
        "# Blocks the merged neg tape does NOT hold. Each line says WHY, and\n"
        "# the two reasons are not equally good:\n"
        "#\n"
        "#   no-condition-live -- no neg-risk condition this project tracks\n"
        "#     existed in these blocks, so an OrderFilled log here cannot\n"
        "#     carry one of our token ids. Nothing is missing: there is\n"
        "#     nothing there to miss. Decided against the five lifetimes\n"
        "#     verified on-chain, not against a slug or a date.\n"
        "#\n"
        "#   negfull-outstanding -- a block inside a live condition that the\n"
        "#     completeness pass has not reached. This is a real hole. It\n"
        "#     cannot change a MATCHED pair (nothing within window_seconds\n"
        "#     of a Kalshi trade) but it can hide a Polymarket fill, so a\n"
        "#     volume or fill-count read off this tape would be low.\n"
        f"# Regenerate with: python scripts/declare_uncovered.py --out "
        f"{args.out}\n",
    ]
    for a, b in dead:
        lines.append(f"#gap {a} {b} no-condition-live: no tracked neg-risk "
                     f"condition was live in these blocks\n")
    for a, b in outstanding:
        lines.append(f"#gap {a} {b} negfull-outstanding: no Kalshi trade "
                     f"within window_seconds, completeness pass not here "
                     f"yet\n")
    p.write_text("".join(lines))

    nb = sum(b - a + 1 for a, b in holes)
    nd = sum(b - a + 1 for a, b in dead)
    no = sum(b - a + 1 for a, b in outstanding)
    span = args.hi - args.lo + 1
    print(f"covered   {sum(b - a + 1 for a, b in covered):>12,} blocks")
    print(f"declared  {nb:>12,} blocks in {len(holes):,} hole(s)  "
          f"({100.0 * nb / span:.1f}% of the range)")
    print(f"  no-condition-live   {nd:>12,} in {len(dead):,} hole(s)  "
          f"(nothing of ours was live there)")
    print(f"  negfull-outstanding {no:>12,} in {len(outstanding):,} hole(s)  "
          + ("<-- REAL, the tape is incomplete" if outstanding
             else "(none: every live block is swept)"))
    print(f"wrote {p}")


if __name__ == "__main__":
    main()
