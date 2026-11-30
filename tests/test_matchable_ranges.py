"""Tests for cutting a sweep down to the blocks where a match is possible.

This optimization skips 12.2M blocks and 178M logs. The risk is not that it
runs slowly -- it is that it skips a block that COULD have produced a matched
pair, which is invisible afterwards: the merged tape simply has no trade
there, exactly as a quiet market looks. So the property under test is
coverage, not speed.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import matchable_ranges as mr  # noqa: E402


class Intervals(unittest.TestCase):
    def test_merge_joins_touching_and_overlapping(self):
        self.assertEqual(mr.merge([(1, 5), (6, 9), (20, 25), (3, 7)]),
                         [(1, 9), (20, 25)])

    def test_merge_leaves_a_real_gap_alone(self):
        self.assertEqual(mr.merge([(1, 5), (7, 9)]), [(1, 5), (7, 9)])

    def test_intersect_keeps_only_the_overlap(self):
        self.assertEqual(mr.intersect([(0, 100)], [(50, 60), (90, 200)]),
                         [(50, 60), (90, 100)])

    def test_intersect_of_disjoint_sets_is_empty(self):
        self.assertEqual(mr.intersect([(0, 10)], [(20, 30)]), [])

    def test_subtract_splits_an_interval_around_a_hole(self):
        self.assertEqual(mr.subtract([(0, 100)], [(40, 60)]),
                         [(0, 39), (61, 100)])

    def test_subtract_can_remove_an_interval_entirely(self):
        self.assertEqual(mr.subtract([(10, 20)], [(0, 100)]), [])

    def test_subtract_and_intersect_partition_the_input(self):
        """need = (need n want) + (need - want), with nothing double-counted.

        This is the invariant the whole scheme rests on: the blocks scanned
        now plus the blocks deferred must be exactly the blocks that were
        outstanding. If they overlap, work is repeated; if they fall short,
        a block is silently dropped from both passes.
        """
        need = [(0, 999), (5_000, 7_500)]
        want = [(100, 200), (900, 1_200), (6_000, 6_010), (9_000, 9_999)]
        a = mr.intersect(need, want)
        b = mr.subtract(need, want)
        self.assertEqual(
            sum(y - x + 1 for x, y in a) + sum(y - x + 1 for x, y in b),
            sum(y - x + 1 for x, y in need))
        self.assertEqual(mr.intersect(a, b), [])


class Grouping(unittest.TestCase):
    """group_work must produce launchable spans, not one range per interval."""

    def setUp(self):
        # 400 slivers, deliberately uneven in density.
        self.ivs = [(i * 1000, i * 1000 + 99) for i in range(400)]
        self.dens = lambda b: 1.0 + (b // 100_000)

    def test_it_returns_exactly_the_requested_number_of_spans(self):
        """The supervisor runs ONE WORKER PER MANIFEST LINE.

        The first attempt cut by work the way a contiguous phase is cut and
        emitted 6,655 ranges -- one per interval -- which would have meant
        6,655 processes against an endpoint that caps total throughput.
        """
        self.assertEqual(len(mr.group_work(self.dens, self.ivs, 11)), 11)

    def test_every_span_ends_on_an_interval_boundary(self):
        """Which is what lets the supervisor know a worker finished.

        `finished()` tests checkpoint > span end. A worker with --only stops
        after the last block it SCANS, so if a span ended in the middle of a
        skipped gap its checkpoint would never pass the end and the
        supervisor would relaunch it forever.
        """
        ends = {b for _, b in self.ivs}
        starts = {a for a, _ in self.ivs}
        for a, b in mr.group_work(self.dens, self.ivs, 7):
            self.assertIn(a, starts)
            self.assertIn(b, ends)

    def test_spans_do_not_overlap_and_lose_no_interval(self):
        spans = mr.group_work(self.dens, self.ivs, 9)
        for (a1, b1), (a2, _) in zip(spans, spans[1:]):
            self.assertLess(b1, a2)
        covered = mr.intersect(self.ivs, spans)
        self.assertEqual(sum(y - x + 1 for x, y in covered),
                         sum(y - x + 1 for x, y in self.ivs))

    def test_the_spans_carry_roughly_equal_work(self):
        spans = mr.group_work(self.dens, self.ivs, 8)
        shares = [mr.work(self.dens, mr.intersect(self.ivs, [s]), step=50)
                  for s in spans]
        self.assertLess(max(shares) / min(shares), 2.0)

    def test_one_worker_gets_one_span_covering_everything(self):
        spans = mr.group_work(self.dens, self.ivs, 1)
        self.assertEqual(len(spans), 1)
        self.assertEqual(spans[0], (self.ivs[0][0], self.ivs[-1][1]))


class BlockOf(unittest.TestCase):
    def test_it_interpolates_between_anchors(self):
        at = mr.block_of([(100, 1_000), (200, 1_200)])
        self.assertEqual(at(1_000), 100)
        self.assertEqual(at(1_200), 200)
        self.assertEqual(at(1_100), 150)

    def test_it_clamps_outside_the_measured_range(self):
        """Rather than extrapolating, which is where a silent miss would come
        from: a timestamp past the last anchor must not map beyond the grid."""
        at = mr.block_of([(100, 1_000), (200, 1_200)])
        self.assertEqual(at(0), 100)
        self.assertEqual(at(99_999), 200)

    def test_equal_timestamps_do_not_divide_by_zero(self):
        at = mr.block_of([(100, 1_000), (101, 1_000), (200, 1_200)])
        self.assertIsInstance(at(1_000), int)


if __name__ == "__main__":
    unittest.main()
