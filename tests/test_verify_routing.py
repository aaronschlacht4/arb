"""Tests that the routing audit would actually catch a misrouted log.

The audit over real swept files reported 0 foreign logs in 138,811 checked.
That is only worth something if a foreign log would have been seen, so these
plant one and require it to be found. A clean result from a check that cannot
fail is indistinguishable from a clean result from a check that works, and the
whole point of the audit is that a misrouted log looks like ordinary data.
"""
import gzip
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import verify_routing as vr  # noqa: E402

MINE = 21742633143463906290569050155826241533067272736897614950488156847949938836455
THEIRS = 48331043336612883890938759509493159234755048973500640148014422747788308965732
EXCH = "0xc5d563a36ae78145c45a50134d48a1215220f80a"
OTHER_EXCH = "0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e"


def log_for(token, address=EXCH):
    words = [0, int(token), 1_000_000, 2_000_000]
    return {"data": "0x" + "".join(f"{w:064x}" for w in words),
            "address": address, "transactionHash": "0xdead", "logIndex": "0x1"}


class FakeEvent:
    """Just the surface check_event() touches."""

    def __init__(self, d, tokens, exchange=EXCH):
        self.slug = "fake-event"
        self.raw_dir = d
        self.poly_token_ids = [str(t) for t in tokens]
        self.poly_exchange = exchange
        self.poly_rpc_raw_jsonl = d / "orderfilled_0xcond.jsonl"


def write_part(d, suffix, logs):
    p = d / f"orderfilled_0xcond.{suffix}.jsonl.gz"
    with gzip.open(p, "wt", encoding="utf-8") as fh:
        for o in logs:
            fh.write(json.dumps(o) + "\n")
    return p


class RoutingAudit(unittest.TestCase):
    def setUp(self):
        self.d = Path(tempfile.mkdtemp())

    def test_clean_files_pass(self):
        write_part(self.d, "r1", [log_for(MINE)] * 5)
        r = vr.check_event(FakeEvent(self.d, [MINE]), 1000)
        self.assertEqual(r["checked"], 5)
        self.assertEqual(r["foreign_token"], 0)
        self.assertEqual(r["foreign_ex"], 0)

    def test_a_planted_foreign_token_is_caught(self):
        """A log for another market in this market's file: the fan-out bug."""
        write_part(self.d, "r1", [log_for(MINE), log_for(THEIRS),
                                  log_for(MINE)])
        r = vr.check_event(FakeEvent(self.d, [MINE]), 1000)
        self.assertEqual(r["foreign_token"], 1)
        self.assertTrue(r["examples"])

    def test_a_log_from_the_other_exchange_is_caught(self):
        """What a worker launched with a mixed event set would produce."""
        write_part(self.d, "r1", [log_for(MINE, address=OTHER_EXCH)])
        r = vr.check_event(FakeEvent(self.d, [MINE]), 1000)
        self.assertEqual(r["foreign_ex"], 1)

    def test_both_outcome_tokens_of_a_market_are_its_own(self):
        """YES and NO are two tokens of one market; neither is foreign."""
        write_part(self.d, "r1", [log_for(MINE), log_for(THEIRS)])
        r = vr.check_event(FakeEvent(self.d, [MINE, THEIRS]), 1000)
        self.assertEqual(r["foreign_token"], 0)

    def test_a_truncated_part_is_reported_not_treated_as_clean(self):
        """A file still being appended must not silently read as fine."""
        p = write_part(self.d, "r1", [log_for(MINE)])
        p.write_bytes(p.read_bytes()[:-5])     # chop the stream
        r = vr.check_event(FakeEvent(self.d, [MINE]), 1000)
        self.assertEqual(r["truncated"], 1)

    def test_no_parts_returns_none(self):
        self.assertIsNone(vr.check_event(FakeEvent(self.d, [MINE]), 1000))


if __name__ == "__main__":
    unittest.main()
