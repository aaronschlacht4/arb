"""Tests for the things that actually broke while building this.

Every one was a real bug, and each was caught only because an independent
source disagreed -- never by reading the code:

  1. Kalshi stamps `create_ts` in New York local time WITH DST. A fixed -05:00
     offset mislabelled every summer day by an hour.
  2. Kalshi serves the reports COMPACT through mid-2025 and PRETTY-PRINTED
     after. A pattern assuming exactly one space after the colon, and a writer
     dumping the matched bytes verbatim, produced cache lines that were a bare
     "{" and crashed the comparison.
  3. The reports TRUNCATE price to whole cents while the API carries the true
     sub-cent price on fractional-contract markets. Matching on rounded cents
     counted 1,694 rows on one event TWICE -- once as a new report row, once
     as an API row the reports supposedly lacked.
  4. Cache coverage is a property of a DAY, not of the cache. One global set
     could only report the intersection over every day on disk, hiding a
     ticker even for the days it WAS extracted for.
"""
import json
import pathlib
import shutil
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from arbpipe.clean.kalshi_reporting import pick_row
from arbpipe.verify import kalshi_reporting as kr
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


class PriceMatching(unittest.TestCase):
    """The reports TRUNCATE price to whole cents; the API carries sub-cents.

    A key that rounded failed to match 1,694 rows on
    fed-chair-confirmed-warsh (API 0.959 against report 95) and then counted
    each one twice -- once as a new report row, once as an API row the
    reports did not list. These pin the resolution order.
    """

    @staticmethod
    def row(px):
        return {"yes_price": px, "trade_id": "api-" + px}

    def test_truncated_cent_matches(self):
        row, on_price = pick_row([self.row("0.959")], 95)
        self.assertTrue(on_price)
        self.assertEqual(row["trade_id"], "api-0.959")

    def test_exact_cent_preferred_over_truncation(self):
        """Two candidates in one bucket: 0.95 IS 95; 0.959 only truncates."""
        bucket = [self.row("0.959"), self.row("0.95")]
        row, on_price = pick_row(bucket, 95)
        self.assertTrue(on_price)
        self.assertEqual(row["trade_id"], "api-0.95")

    def test_two_sub_cents_collapse_to_one_report_cent(self):
        """0.906 and 0.908 both publish as 90 -- both must be matchable."""
        bucket = [self.row("0.906"), self.row("0.908")]
        first, ok1 = pick_row(bucket, 90)
        bucket.remove(first)
        second, ok2 = pick_row(bucket, 90)
        self.assertTrue(ok1 and ok2)
        self.assertEqual({first["trade_id"], second["trade_id"]},
                         {"api-0.906", "api-0.908"})

    def test_price_blind_fallback_is_flagged(self):
        """A bucket whose price matches neither way is reported, not hidden."""
        row, on_price = pick_row([self.row("0.40")], 95)
        self.assertFalse(on_price)
        self.assertEqual(row["trade_id"], "api-0.40")


class PerDayManifest(unittest.TestCase):
    """Coverage is a property of a DAY, not of the whole cache."""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.patch = mock.patch.object(kr, "CACHE", pathlib.Path(self.tmp))
        self.patch.start()

    def tearDown(self):
        self.patch.stop()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_unknown_day_covers_nothing(self):
        """Silence must never read as coverage."""
        kr.record_tickers(["2024-10-31"], {"A", "B"})
        self.assertEqual(kr.cache_tickers(["2024-10-31", "2099-01-01"]), set())

    def test_intersection_across_the_days_asked_about(self):
        kr.record_tickers(["2024-10-30"], {"A", "B"})
        kr.record_tickers(["2024-10-31"], {"B", "C"})
        self.assertEqual(kr.cache_tickers(["2024-10-30", "2024-10-31"]), {"B"})

    def test_a_days_own_coverage_is_not_lost_to_another_day(self):
        """The whole point: one market's window can be topped up alone."""
        kr.record_tickers(["2024-10-30"], {"A", "B"})
        kr.record_tickers(["2024-10-31"], {"B"})
        self.assertEqual(kr.cache_tickers(["2024-10-30"]), {"A", "B"})

    def test_no_manifest_at_all_is_unknown_not_empty(self):
        self.assertIsNone(kr.cache_tickers(["2024-10-31"]))


ROOT = Path(__file__).resolve().parents[1]
_SAMPLE = "next-pope-2025"
_HAS_CACHE = (ROOT / "cache" / "kalshi_reporting" / "_tickers.json").exists()


@unittest.skipUnless(_HAS_CACHE, "needs the report cache (arb.py "
                                 "verify-kalshi-report)")
class ReadBackCheckActuallyBites(unittest.TestCase):
    """The builder re-reads its own output; prove that check can FAIL.

    Comparing the in-memory row list to the structures it was built from is a
    tautology, so the builder re-reads the CSV off disk instead. A check that
    cannot fail is decoration, so this tampers with the writer and insists the
    check notices -- both a lost row and a duplicated one.
    """

    def setUp(self):
        from arbpipe.eventlib import load_event
        self.tape = load_event(_SAMPLE).kalshi_report_clean_csv
        if not self.tape.exists():
            self.skipTest("no report tape for " + _SAMPLE)
        self.backup = self.tape.read_bytes()

    def tearDown(self):
        self.tape.write_bytes(self.backup)

    def build_with_writer(self, fn):
        import csv as _csv
        from arbpipe.clean import kalshi_reporting as builder
        real = _csv.DictWriter.writerows
        with mock.patch.object(_csv.DictWriter, "writerows",
                               lambda self, rows: real(self, fn(list(rows)))):
            return builder.build(_SAMPLE)

    def test_a_lost_row_is_caught(self):
        self.assertIs(self.build_with_writer(lambda r: r[:-1])["verified"],
                      False)

    def test_a_duplicated_row_is_caught(self):
        self.assertIs(self.build_with_writer(lambda r: r + r[:1])["verified"],
                      False)

    def test_an_untampered_write_verifies(self):
        self.assertIs(self.build_with_writer(lambda r: r)["verified"], True)


if __name__ == "__main__":
    unittest.main()
