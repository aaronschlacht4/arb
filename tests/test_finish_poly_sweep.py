"""Tests for the sweep assembler's coverage check.

A gap in a merged on-chain tape is the worst failure this pipeline has,
because it is SILENT: blocks nobody scanned look exactly like blocks where
the market did not trade, and the number that comes out the far end is a Net
that is simply wrong with no sign of it. So the check that refuses a gap is
worth more than the merge itself, and these tests pin it down -- including
that the one legitimate exception cannot be taken by accident.
"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import finish_poly_sweep as fps  # noqa: E402


def manifest(text):
    f = tempfile.NamedTemporaryFile("w", suffix=".txt", delete=False,
                                    encoding="utf-8")
    f.write(text)
    f.close()
    return f.name


class ReadRanges(unittest.TestCase):
    def test_plain_manifest(self):
        p = manifest("r1 100 199\nr2 200 299\n")
        rmap, declared = fps.read_ranges([p])
        self.assertEqual(rmap, {"r1": (100, 199), "r2": (200, 299)})
        self.assertEqual(declared, [])

    def test_blank_lines_and_comments_are_ignored(self):
        p = manifest("r1 100 199\n\n# a note about the sweep\nr2 200 299\n")
        rmap, declared = fps.read_ranges([p])
        self.assertEqual(len(rmap), 2)
        self.assertEqual(declared, [])

    def test_a_gap_declaration_is_parsed(self):
        p = manifest("n1 100 199\n#gap 200 299 nothing was live here\n"
                     "n2 300 399\n")
        rmap, declared = fps.read_ranges([p])
        self.assertEqual(sorted(rmap), ["n1", "n2"])
        self.assertEqual(declared, [(200, 299)])


class CoverageCheck(unittest.TestCase):
    def test_contiguous_ranges_pass(self):
        gaps, overlaps = fps.check_coverage([(100, 199), (200, 299)])
        self.assertEqual((gaps, overlaps), ([], []))

    def test_an_undeclared_gap_is_reported(self):
        gaps, _ = fps.check_coverage([(100, 199), (300, 399)])
        self.assertEqual(gaps, [(200, 299)])

    def test_a_declared_gap_is_accepted(self):
        gaps, _ = fps.check_coverage([(100, 199), (300, 399)],
                                     declared=[(200, 299)])
        self.assertEqual(gaps, [])

    def test_a_partial_declaration_does_not_excuse_the_hole(self):
        """The dangerous case: a declaration that covers only part of a gap.

        Accepting it would leave the undeclared remainder unscanned while the
        report said coverage was fine -- exactly the silent hole the check
        exists to prevent.
        """
        gaps, _ = fps.check_coverage([(100, 199), (400, 499)],
                                     declared=[(200, 299)])
        self.assertEqual(gaps, [(200, 399)])

    def test_a_declaration_elsewhere_does_not_excuse_a_gap(self):
        gaps, _ = fps.check_coverage([(100, 199), (300, 399)],
                                     declared=[(9000, 9999)])
        self.assertEqual(gaps, [(200, 299)])

    def test_overlaps_are_reported_separately_from_gaps(self):
        """Overlaps are safe -- the merge deduplicates -- gaps are not."""
        gaps, overlaps = fps.check_coverage([(100, 250), (200, 299)])
        self.assertEqual(gaps, [])
        self.assertEqual(overlaps, [(200, 250)])


if __name__ == "__main__":
    unittest.main()


class IncrementalMerge(unittest.TestCase):
    """Merging twice must ADD to the tape, never replace it.

    The sweep deliberately merges before it is finished: the matchable pass
    completes hours ahead of the completeness pass behind it, and its results
    are the ones the arbitrage numbers come from. That makes a second merge
    normal rather than exceptional, and the first implementation would have
    destroyed the first merge's output on the second run -- `parts_for`
    excluded the merged file, so the second merge read only the new parts and
    then renamed over it. Every log from the first pass would have vanished,
    leaving a tape that still looked like a clean merge.
    """

    def setUp(self):
        self.d = Path(tempfile.mkdtemp())

    def _event(self):
        stem = "polymarket_rpc_orderfilled_0xabc"

        class E:
            slug = "fake"
            raw_dir = self.d
            poly_rpc_raw_jsonl = self.d / (stem + ".jsonl")
            poly_rpc_raw_gz = self.d / (stem + ".jsonl.gz")
        return E()

    def _part(self, suffix, logs):
        import gzip
        import json
        p = self.d / f"polymarket_rpc_orderfilled_0xabc.{suffix}.jsonl.gz"
        with gzip.open(p, "wt", encoding="utf-8") as fh:
            for tx, li, blk in logs:
                fh.write(json.dumps({"transactionHash": tx, "logIndex": li,
                                     "blockNumber": hex(blk)}) + "\n")
        return p

    def _read(self, ev):
        import gzip
        import json
        with gzip.open(ev.poly_rpc_raw_gz, "rt", encoding="utf-8") as fh:
            return [json.loads(x) for x in fh if x.strip()]

    def test_a_second_merge_keeps_what_the_first_one_wrote(self):
        ev = self._event()
        self._part("w1", [("0xa", "0x0", 100), ("0xb", "0x0", 101)])
        r1 = fps.merge(ev, True)
        self.assertEqual(r1["kept"], 2)

        # the completeness pass lands later, in a separate part file
        self._part("x1", [("0xc", "0x0", 500)])
        r2 = fps.merge(ev, True)
        self.assertEqual(r2["kept"], 3, "the first merge's logs were dropped")
        self.assertEqual({o["transactionHash"] for o in self._read(ev)},
                         {"0xa", "0xb", "0xc"})

    def test_the_merged_file_is_not_deleted_as_if_it_were_a_part(self):
        ev = self._event()
        self._part("w1", [("0xa", "0x0", 100)])
        fps.merge(ev, True)
        self._part("x1", [("0xb", "0x0", 200)])
        fps.merge(ev, True)
        self.assertTrue(ev.poly_rpc_raw_gz.exists())
        self.assertEqual(list(self.d.glob("*.w1.jsonl.gz")), [])

    def test_a_log_present_in_both_the_tape_and_a_part_is_not_doubled(self):
        """Re-scanned ranges overlap on purpose; dedupe must absorb that."""
        ev = self._event()
        self._part("w1", [("0xa", "0x0", 100)])
        fps.merge(ev, True)
        self._part("x1", [("0xa", "0x0", 100), ("0xb", "0x0", 101)])
        r = fps.merge(ev, True)
        self.assertEqual(r["kept"], 2)
        self.assertEqual(r["dups"], 1)


class CoverageWithOverlaps(unittest.TestCase):
    """Nested ranges must not be read as gaps.

    The sweep ran three passes over the same blocks -- a partial first cut, a
    matchable-only pass, and the completeness pass behind it -- so its
    manifests overlap heavily by design. Comparing each range only against
    the one before it reported 14 phantom gaps on that real merge and refused
    to write a tape that was in fact complete.
    """

    def test_a_range_nested_inside_an_earlier_one_is_not_a_gap(self):
        ranges = sorted([(100, 999), (100, 299), (400, 599)])
        gaps, _ = fps.check_coverage(ranges)
        self.assertEqual(gaps, [], "300..399 is covered by 100..999")

    def test_many_short_ranges_inside_one_long_one_leave_no_gap(self):
        ranges = sorted([(0, 10_000)]
                        + [(i, i + 99) for i in range(0, 10_000, 500)])
        gaps, _ = fps.check_coverage(ranges)
        self.assertEqual(gaps, [])

    def test_a_real_gap_beyond_the_furthest_end_is_still_caught(self):
        ranges = sorted([(0, 500), (100, 200), (900, 1_000)])
        gaps, _ = fps.check_coverage(ranges)
        self.assertEqual(gaps, [(501, 899)])

    def test_the_hole_is_measured_from_the_furthest_end_not_the_last_range(self):
        """The old code would have reported 201..899, overstating by 300."""
        ranges = sorted([(0, 500), (100, 200), (900, 1_000)])
        gaps, _ = fps.check_coverage(ranges)
        self.assertEqual(gaps[0][0], 501)

    def test_overlaps_are_still_reported_when_ranges_are_nested(self):
        ranges = sorted([(0, 999), (100, 299)])
        _, overlaps = fps.check_coverage(ranges)
        self.assertTrue(overlaps)

    def test_a_declared_gap_is_still_honoured_with_overlaps_present(self):
        ranges = sorted([(0, 500), (100, 200), (900, 1_000)])
        gaps, _ = fps.check_coverage(ranges, declared=[(501, 899)])
        self.assertEqual(gaps, [])

    def test_a_declaration_covering_part_of_the_hole_does_not_excuse_it(self):
        """Nested ranges must not weaken the full-coverage rule.

        A declaration WIDER than the hole is fine -- it claims more blocks
        are uncovered than really are, which hides nothing. One that covers
        only part of the hole leaves the rest unexplained, and that is the
        case the check exists for.
        """
        ranges = sorted([(0, 500), (100, 200), (900, 1_000)])
        gaps, _ = fps.check_coverage(ranges, declared=[(501, 700)])
        self.assertEqual(gaps, [(501, 899)])


class CorruptMemberRecovery(unittest.TestCase):
    """A corrupt gzip member must not hide the members after it.

    This is the bug that cost real data. A part file is appended to: the
    supervisor relaunches a killed worker and the new one adds members to the
    file the dead one left mid-write, so a corrupt member sits in the MIDDLE
    with good members behind it. `gzip.open` stops at the first error, so the
    merge kept the prefix, called the part "truncated but OK" on the strength
    of the worker's checkpoint, and dropped every log past the damage --
    silently, because missing blocks look exactly like a market that did not
    trade.
    """

    def setUp(self):
        self.d = Path(tempfile.mkdtemp())

    def _members(self, *groups):
        import gzip as gz
        import json
        blobs = []
        for g in groups:
            body = "".join(
                json.dumps({"transactionHash": tx, "logIndex": "0x0",
                            "blockNumber": hex(b)}) + "\n" for tx, b in g)
            blobs.append(gz.compress(body.encode()))
        return blobs

    def test_a_corrupt_middle_member_does_not_hide_the_ones_after_it(self):
        a, b, c = self._members([("0xa", 100)], [("0xb", 200)],
                                [("0xc", 300)])
        p = self.d / "part.jsonl.gz"
        p.write_bytes(a + b[:len(b) // 2] + c)   # middle member half-written
        dmg = []
        got = [json.loads(x)["transactionHash"]
               for x in fps.gz_lines(p, dmg)]
        self.assertIn("0xc", got, "logs after the corrupt member were lost")
        self.assertIn("0xa", got)
        self.assertTrue(dmg, "damage was not reported")

    def test_a_clean_concatenation_reports_no_damage(self):
        a, b = self._members([("0xa", 100)], [("0xb", 200)])
        p = self.d / "clean.jsonl.gz"
        p.write_bytes(a + b)
        dmg = []
        got = [json.loads(x)["transactionHash"] for x in fps.gz_lines(p, dmg)]
        self.assertEqual(got, ["0xa", "0xb"])
        self.assertEqual(dmg, [], "a sound part was called damaged")

    def test_a_truncated_tail_keeps_the_prefix_and_reports_damage(self):
        a, b = self._members([("0xa", 100)], [("0xb", 200)])
        p = self.d / "tail.jsonl.gz"
        p.write_bytes(a + b[:len(b) // 2])
        dmg = []
        got = [json.loads(x)["transactionHash"] for x in fps.gz_lines(p, dmg)]
        self.assertEqual(got, ["0xa"])
        self.assertTrue(dmg)

    def test_a_damaged_part_is_not_deleted_by_the_merge(self):
        """Its bytes are the only copy of what the reader could not decode.

        Deleting it turns a recoverable problem into a re-scan, which is what
        happened: eight parts were unlinked after being reported OK.
        """
        import json as js
        stem = "polymarket_rpc_orderfilled_0xabc"

        class E:
            slug = "fake"
            raw_dir = self.d
            poly_rpc_raw_jsonl = self.d / (stem + ".jsonl")
            poly_rpc_raw_gz = self.d / (stem + ".jsonl.gz")
        ev = E()
        a, b = self._members([("0xa", 100)], [("0xb", 200)])
        bad = self.d / f"{stem}.x1.jsonl.gz"
        bad.write_bytes(a + b[:len(b) // 2])
        r = fps.merge(ev, True)
        self.assertTrue(bad.exists(), "the only copy of the damage was deleted")
        self.assertTrue(r["truncated"])
        _ = js


class CrlfParts(unittest.TestCase):
    """Parts are written in text mode on Windows, so records end "\r\n".

    Reading the bytes instead of using gzip.open exposed that: the "\r" stayed
    on the line, the merge wrote "}\r" + "\n", text mode expanded it to
    "}\r\r\n", and every record in the tape was followed by a BLANK line. The
    cleaner passes each line to json.loads, so the whole pipeline stopped --
    loudly, which was luck. A tape of 31,980 records had 63,960 lines.
    """

    def setUp(self):
        self.d = Path(tempfile.mkdtemp())

    def _crlf_part(self, name, logs):
        import gzip as gz
        body = "".join(
            json.dumps({"transactionHash": tx, "logIndex": "0x0",
                        "blockNumber": hex(b)}) + "\r\n" for tx, b in logs)
        p = self.d / name
        p.write_bytes(gz.compress(body.encode()))
        return p

    def test_carriage_returns_do_not_become_blank_lines(self):
        p = self._crlf_part("crlf.jsonl.gz", [("0xa", 100), ("0xb", 101)])
        got = list(fps.gz_lines(p, []))
        self.assertEqual(len(got), 2)
        for line in got:
            self.assertFalse(line.endswith("\r"), "a stray CR survived")
            json.loads(line)

    def test_the_merged_tape_has_no_blank_lines(self):
        import gzip as gz
        stem = "polymarket_rpc_orderfilled_0xabc"

        class E:
            slug = "fake"
            raw_dir = self.d
            poly_rpc_raw_jsonl = self.d / (stem + ".jsonl")
            poly_rpc_raw_gz = self.d / (stem + ".jsonl.gz")
        ev = E()
        self._crlf_part(f"{stem}.w1.jsonl.gz", [("0xa", 100), ("0xb", 101)])
        r = fps.merge(ev, True)
        self.assertEqual(r["kept"], 2)
        with gz.open(ev.poly_rpc_raw_gz, "rt", encoding="utf-8") as fh:
            lines = fh.readlines()
        self.assertEqual([x for x in lines if not x.strip()], [],
                         "the tape carries blank lines")
        self.assertEqual(len(lines), 2)

    def test_a_tape_already_doubled_is_repaired_not_perpetuated(self):
        """The damage must not survive a re-merge.

        A tape written as "}\r\r\n" normalises to "}\r" if only "\r\n" is
        handled; the merge then writes "}\r" + "\n", text mode expands it back
        to "}\r\r\n", and every re-merge reproduces the fault exactly. All 37
        tapes stayed doubled through one such re-merge.
        """
        import gzip as gz
        stem = "polymarket_rpc_orderfilled_0xabc"

        class E:
            slug = "fake"
            raw_dir = self.d
            poly_rpc_raw_jsonl = self.d / (stem + ".jsonl")
            poly_rpc_raw_gz = self.d / (stem + ".jsonl.gz")
        ev = E()
        body = "".join(
            json.dumps({"transactionHash": tx, "logIndex": "0x0",
                        "blockNumber": hex(b)}) + "\r\r\n"
            for tx, b in [("0xa", 100), ("0xb", 101)])
        ev.poly_rpc_raw_gz.write_bytes(gz.compress(body.encode()))
        r = fps.merge(ev, True)
        self.assertEqual(r["kept"], 2)
        with gz.open(ev.poly_rpc_raw_gz, "rt", encoding="utf-8") as fh:
            lines = fh.readlines()
        self.assertEqual(len(lines), 2, f"tape still doubled: {len(lines)}")
        self.assertEqual([x for x in lines if not x.strip()], [])
