"""Tests for the two things that actually broke while building this.

Both were real bugs, caught only because an independent source disagreed:

  1. Kalshi stamps `create_ts` in New York local time WITH DST. A fixed -05:00
     offset mislabelled every summer day by an hour.
  2. Kalshi serves the reports COMPACT through mid-2025 and PRETTY-PRINTED
     after. A pattern assuming exactly one space after the colon, and a writer
     dumping the matched bytes verbatim, produced cache lines that were a bare
     "{" and crashed the comparison.
"""
import json
import sys
import unittest
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from arbpipe.verify.kalshi_reporting import (build_pattern, ny_offset_seconds,
                                             report_day)


class TestNewYorkDayRule(unittest.TestCase):
    def ts(self, iso):
        return int(datetime.fromisoformat(iso).timestamp())

    def test_offset_follows_dst(self):
        # observed in the published files themselves
        self.assertEqual(ny_offset_seconds(self.ts("2024-10-31T12:00:00-04:00")),
                         -4 * 3600)
        self.assertEqual(ny_offset_seconds(self.ts("2024-11-05T12:00:00-05:00")),
                         -5 * 3600)

    def test_transition_days(self):
        """DST starts 2nd Sun March, ends 1st Sun November."""
        # 2024: begins 2024-03-10, ends 2024-11-03
        self.assertEqual(ny_offset_seconds(self.ts("2024-03-09T12:00:00-05:00")),
                         -5 * 3600)
        self.assertEqual(ny_offset_seconds(self.ts("2024-03-11T12:00:00-04:00")),
                         -4 * 3600)
        self.assertEqual(ny_offset_seconds(self.ts("2024-11-04T12:00:00-05:00")),
                         -5 * 3600)

    def test_day_label_matches_the_file_the_trade_came_from(self):
        """A trade just after local midnight belongs to the NEW day, and one
        just before it to the old day -- the boundary a fixed offset moved."""
        self.assertEqual(report_day(self.ts("2024-10-31T00:00:30-04:00")),
                         "2024-10-31")
        self.assertEqual(report_day(self.ts("2024-10-31T23:59:30-04:00")),
                         "2024-10-31")
        self.assertEqual(report_day(self.ts("2024-11-01T00:00:30-04:00")),
                         "2024-11-01")

    def test_summer_day_is_not_shifted_back_an_hour(self):
        """The exact failure of the fixed -05:00 version."""
        self.assertEqual(report_day(self.ts("2025-07-04T00:30:00-04:00")),
                         "2025-07-04")


class TestRecordPattern(unittest.TestCase):
    TICKERS = {"PRES-2024-DJT", "POPVOTE-24-R"}

    def rows(self, blob):
        pat = build_pattern(self.TICKERS)
        return [json.loads(m.group(0).decode("utf-8"))
                for m in pat.finditer(blob)]

    def test_compact_form(self):
        blob = (b'[{"ticker_name": "PRES-2024-DJT", "create_ts": '
                b'"2024-10-31T19:00:00-04:00", "contracts_traded": 5, '
                b'"price": 59}]')
        self.assertEqual(len(self.rows(blob)), 1)
        self.assertEqual(self.rows(blob)[0]["price"], 59)

    def test_pretty_printed_form(self):
        blob = json.dumps(
            [{"ticker_name": "PRES-2024-DJT", "price": 59},
             {"ticker_name": "POPVOTE-24-R", "price": 31}],
            indent=2).encode()
        got = self.rows(blob)
        self.assertEqual([r["ticker_name"] for r in got],
                         ["PRES-2024-DJT", "POPVOTE-24-R"])

    def test_ignores_other_tickers(self):
        blob = json.dumps([{"ticker_name": "MOON-25", "price": 1},
                           {"ticker_name": "PRES-2024-DJT", "price": 59}],
                          indent=2).encode()
        self.assertEqual([r["ticker_name"] for r in self.rows(blob)],
                         ["PRES-2024-DJT"])

    def test_does_not_run_past_a_record_boundary(self):
        """A ticker we do not want must not be swept in by a greedy match."""
        blob = json.dumps([{"ticker_name": "PRES-2024-DJT", "price": 59},
                           {"ticker_name": "NOTOURS-1", "price": 7}],
                          indent=2).encode()
        got = self.rows(blob)
        self.assertEqual(len(got), 1)
        self.assertNotIn("NOTOURS-1", json.dumps(got))


if __name__ == "__main__":
    unittest.main()
