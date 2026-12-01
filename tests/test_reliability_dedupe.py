"""Tests that the roll-up counts markets, not directories.

Four event directories were really two markets -- popvote-2024 with
popvote-2024-v2, and presidential-2024 with presidential-2024-v2, each pair
sharing a condition id. Summing Net over directories overstated the SOLID
total by $3,576,223 of $11,202,849: about a third of the headline was one
market counted twice. A note saying so already existed, which is not the same
as not doing it -- a reader who sums the column still gets the wrong number.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from arbpipe.report import reliability as rel  # noqa: E402


def row(slug, net=100.0, chain=False, poly="dataapi",
        ksrc="api", ktrades=10, days=30):
    return {"slug": slug, "net": net, "grade": "SOLID",
            "poly_chain_verified": chain, "poly_source": poly,
            "kalshi_source": ksrc, "kalshi_trades": ktrades,
            "overlap_days": days}


class Dedupe(unittest.TestCase):
    def setUp(self):
        # dedupe() asks eventlib for each slug's condition id; these tests
        # supply that mapping directly so they do not depend on the catalog.
        self.cids = {}
        self._real = rel.load_event

        class Fake:
            def __init__(self, cid):
                self.poly_condition_id = cid

        rel.load_event = lambda s: Fake(self.cids.get(s, s))

    def tearDown(self):
        rel.load_event = self._real

    def test_distinct_markets_are_all_kept(self):
        self.cids = {"a": "0xaa", "b": "0xbb"}
        kept, dropped = rel.dedupe([row("a"), row("b")])
        self.assertEqual(len(kept), 2)
        self.assertEqual(dropped, [])

    def test_a_shared_condition_id_collapses_to_one_row(self):
        self.cids = {"m": "0xaa", "m-v2": "0xaa"}
        kept, dropped = rel.dedupe([row("m"), row("m-v2")])
        self.assertEqual(len(kept), 1)
        self.assertEqual(len(dropped), 1)

    def test_the_net_is_not_doubled(self):
        self.cids = {"m": "0xaa", "m-v2": "0xaa"}
        kept, _ = rel.dedupe([row("m", net=3_085_158.12),
                              row("m-v2", net=3_085_333.43)])
        self.assertAlmostEqual(sum(r["net"] for r in kept), 3_085_158.12, 2)

    def test_the_copy_with_the_on_chain_tape_is_the_one_kept(self):
        """Evidence decides, not the name. presidential-2024 holds the RPC
        tape and -v2 only a Data API one, so the grade must describe the
        former -- and a '-v2' suffix is a naming convention, not evidence."""
        self.cids = {"keep-v2": "0xaa", "drop": "0xaa"}
        kept, dropped = rel.dedupe([
            row("drop", chain=False, poly="dataapi"),
            row("keep-v2", chain=True, poly="rpc")])
        self.assertEqual(kept[0]["slug"], "keep-v2")
        self.assertEqual(dropped[0][0]["slug"], "drop")

    def test_the_published_report_tape_wins_over_the_api_tape(self):
        self.cids = {"x": "0xaa", "y": "0xaa"}
        kept, _ = rel.dedupe([row("x", ksrc="api"),
                              row("y", ksrc="published reports")])
        self.assertEqual(kept[0]["slug"], "y")

    def test_identical_evidence_falls_back_to_the_earlier_slug(self):
        """So the choice is deterministic across runs, which a report that
        gets regenerated and diffed depends on."""
        self.cids = {"aaa": "0xaa", "zzz": "0xaa"}
        for order in ([row("zzz"), row("aaa")], [row("aaa"), row("zzz")]):
            kept, _ = rel.dedupe(order)
            self.assertEqual(kept[0]["slug"], "aaa")

    def test_three_copies_of_one_market_leave_one_row(self):
        self.cids = {"a": "0xaa", "b": "0xaa", "c": "0xaa"}
        kept, dropped = rel.dedupe([row("a"), row("b"), row("c")])
        self.assertEqual(len(kept), 1)
        self.assertEqual(len(dropped), 2)

    def test_a_missing_condition_id_is_not_merged_with_others(self):
        """An unreadable event.json must not make unrelated markets collapse
        into one row -- that would silently delete results."""
        self.cids = {"a": "", "b": "", "c": "0xcc"}
        kept, dropped = rel.dedupe([row("a"), row("b"), row("c")])
        self.assertEqual(len(kept), 3)
        self.assertEqual(dropped, [])

    def test_every_dropped_row_names_the_row_that_replaced_it(self):
        self.cids = {"m": "0xaa", "m-v2": "0xaa"}
        _, dropped = rel.dedupe([row("m"), row("m-v2")])
        r, keeper, cid = dropped[0]
        self.assertEqual(keeper, "m")
        self.assertEqual(cid, "0xaa")

    def test_kept_plus_dropped_accounts_for_every_input(self):
        self.cids = {"a": "0xaa", "a2": "0xaa", "b": "0xbb", "c": "0xcc"}
        rows = [row("a"), row("a2"), row("b"), row("c")]
        kept, dropped = rel.dedupe(rows)
        self.assertEqual(len(kept) + len(dropped), len(rows))
        self.assertEqual({r["slug"] for r in kept}
                         | {d[0]["slug"] for d in dropped},
                         {"a", "a2", "b", "c"})


if __name__ == "__main__":
    unittest.main()
