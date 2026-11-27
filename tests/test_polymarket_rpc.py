"""Tests for the one-pass multi-market on-chain scan.

The expensive part of an `OrderFilled` scan is pulling EVERY such log in the
block range, because the event does not index the token id. Those are the same
logs for every market, so one pass can serve many markets -- the same lesson
as the Kalshi report cache. The fan-out that makes that correct is what is
tested here, because a one-pass optimisation that silently drops a log is
indistinguishable from a market that did not trade.

Equivalence was also checked end to end: a one-pass scan of three markets over
blocks 63,200,000..63,202,000 produced output byte-identical to three separate
single-market scans of the same range (525 / 525 / 346 logs). That needs an
archive RPC key, so it is not reproduced here.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from arbpipe.fetch.polymarket_rpc import route_log, token_owners

YES = 21742633143463906290569050155826241533067272736897614950488156847949938836455
NO = 48331043336612883890938759509493159234755048973500640148014422747788308965732
OTHER = 12345678901234567890


class FakeEvent:
    def __init__(self, slug, tokens):
        self.slug = slug
        self.poly_token_ids = [str(t) for t in tokens]


def log_with(*token_ids):
    """An OrderFilled data blob: 4 words, USDC(0) plus the market token."""
    words = [0] + [int(t) for t in token_ids] + [1_000_000, 2_000_000]
    return {"data": "0x" + "".join(f"{w:064x}" for w in words)}


class TokenOwners(unittest.TestCase):
    def test_two_events_can_share_one_market(self):
        """presidential-2024 and -v2 are the same market held twice."""
        owners = token_owners([FakeEvent("a", [YES, NO]),
                               FakeEvent("b", [YES, NO])])
        self.assertEqual(sorted(owners[f"{YES:064x}"]), ["a", "b"])
        self.assertEqual(sorted(owners[f"{NO:064x}"]), ["a", "b"])

    def test_distinct_markets_stay_distinct(self):
        owners = token_owners([FakeEvent("a", [YES, NO]),
                               FakeEvent("b", [OTHER])])
        self.assertEqual(owners[f"{YES:064x}"], ["a"])
        self.assertEqual(owners[f"{OTHER:064x}"], ["b"])


class RouteLog(unittest.TestCase):
    def setUp(self):
        self.owners = token_owners([FakeEvent("pres", [YES, NO]),
                                    FakeEvent("pres-v2", [YES, NO]),
                                    FakeEvent("harris", [OTHER])])

    def test_a_shared_market_log_goes_to_both_tapes(self):
        self.assertEqual(sorted(route_log(log_with(YES), self.owners)),
                         ["pres", "pres-v2"])

    def test_the_no_token_routes_the_same_way(self):
        self.assertEqual(sorted(route_log(log_with(NO), self.owners)),
                         ["pres", "pres-v2"])

    def test_another_market_goes_only_to_its_own_tape(self):
        self.assertEqual(route_log(log_with(OTHER), self.owners), ["harris"])

    def test_an_unrelated_log_is_dropped(self):
        """The overwhelming majority: other markets on the same exchange."""
        self.assertEqual(route_log(log_with(999_999_999), self.owners), [])

    def test_no_owners_drops_everything(self):
        self.assertEqual(route_log(log_with(YES), {}), [])
