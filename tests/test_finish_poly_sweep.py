"""Tests for the sweep assembler's coverage check.

A gap in a merged on-chain tape is the worst failure this pipeline has,
because it is SILENT: blocks nobody scanned look exactly like blocks where
the market did not trade, and the number that comes out the far end is a Net
that is simply wrong with no sign of it. So the check that refuses a gap is
worth more than the merge itself, and these tests pin it down -- including
that the one legitimate exception cannot be taken by accident.
"""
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
