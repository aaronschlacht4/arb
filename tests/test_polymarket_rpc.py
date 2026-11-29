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
import pathlib
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import arbpipe.fetch.polymarket_rpc as mod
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


class TransportFailureShrinks(unittest.TestCase):
    """A chunk too big to deliver must be halved, not retried then fatal.

    The sweep's workers were dying on `IncompleteRead` after all 8 retries of
    the SAME oversized request. The endpoint caps on data volume, so an
    over-large response can fail in the transport rather than as a parseable
    "response too large" -- and no number of identical retries fixes that.
    """

    def drive(self, limit, lo=0, hi=999, span=1000):
        """Scan with a fake endpoint that cannot deliver >`limit` blocks."""
        calls = []

        def fake_rpc(url, method, params, tries=8):
            a = int(params[0]["fromBlock"], 16)
            b = int(params[0]["toBlock"], 16)
            calls.append((a, b))
            if b - a + 1 > limit:
                raise mod._RpcTransportError(
                    "RPC eth_getLogs failed after 8 tries: "
                    "IncompleteRead(4815660 bytes read)")
            return [{"blockNumber": hex(a)}]

        real, mod.rpc = mod.rpc, fake_rpc
        try:
            got = list(mod.get_logs_adaptive("u", lo, hi, span, "0xexch"))
        finally:
            mod.rpc = real
        return got, calls

    def test_the_whole_range_is_still_covered(self):
        got, _ = self.drive(limit=100)
        self.assertEqual(got[0][0], 0)
        self.assertEqual(got[-1][1], 999)
        for (_, prev_hi, _), (nxt_lo, _, _) in zip(got, got[1:]):
            self.assertEqual(nxt_lo, prev_hi + 1,
                             "a gap here reads later as 'did not trade'")

    def test_it_shrinks_instead_of_raising(self):
        got, calls = self.drive(limit=100)
        self.assertTrue(any(b - a + 1 > 100 for a, b in calls),
                        "the oversized attempt should have happened")
        self.assertTrue(all(b - a + 1 <= 100 for a, b, _ in got))

    def test_a_single_block_that_fails_is_still_fatal(self):
        """Shrinking must not mask a block that genuinely cannot be read."""
        with self.assertRaises(mod._RpcTransportError):
            self.drive(limit=0, lo=0, hi=7, span=8)


class CheckpointDurability(unittest.TestCase):
    """The checkpoint is the sweep's only proof of coverage, so a reader must
    never see a half-written one and a killed worker must not be able to leave
    one that crashes every resume."""

    def setUp(self):
        self.d = pathlib.Path(tempfile.mkdtemp())
        self.p = self.d / "multiscan.r1.checkpoint.json"

    def test_round_trip(self):
        mod.write_checkpoint(self.p, {"next_block": 42, "slugs": ["a"]})
        self.assertEqual(mod.read_checkpoint(self.p)["next_block"], 42)

    def test_no_temp_file_is_left_behind(self):
        mod.write_checkpoint(self.p, {"next_block": 1})
        self.assertEqual(list(self.d.glob("*.tmp")), [])

    def test_absent_reads_as_none(self):
        self.assertIsNone(mod.read_checkpoint(self.p))

    def test_a_corrupt_checkpoint_reads_as_none_instead_of_raising(self):
        """What a worker killed mid-write used to leave: a resume that raised
        on startup, was relaunched, and raised again -- forever."""
        self.p.write_text('{"next_bl')
        self.assertIsNone(mod.read_checkpoint(self.p))

    def test_the_old_checkpoint_survives_a_write_that_never_commits(self):
        """The rename IS the commit, and nothing before it may be visible.

        A payload that fails to serialise would not prove this -- json.dumps
        raises before `write_text` is even called, so the old non-atomic code
        passed that too. The failure is injected at os.replace instead, which
        is exactly the point where the old code had already truncated the real
        file and the new code has only written a sibling.
        """
        mod.write_checkpoint(self.p, {"next_block": 7})
        real = mod.os.replace
        mod.os.replace = lambda *a, **k: (_ for _ in ()).throw(
            OSError("interrupted at the commit point"))
        try:
            with self.assertRaises(OSError):
                mod.write_checkpoint(self.p, {"next_block": 999})
        finally:
            mod.os.replace = real
        self.assertEqual(mod.read_checkpoint(self.p)["next_block"], 7,
                         "a reader must see the old checkpoint, never a "
                         "truncated one")
