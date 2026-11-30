"""Tests for telling a sweep worker apart from a command that mentions one.

An orchestrate.py from an earlier run stayed alive for three days, quietly
relaunching eleven workers against a replaced manifest and taking roughly
half the endpoint's throughput. Nothing detected it, because every process
enumeration tried matched on image name and the Windows Store Python runs as
python3.11.exe, so they all answered "no python processes" while eleven were
advancing their checkpoints.

The fix is a command-line match, and its first version matched any command
line containing "fetch-poly-rpc" -- which caught the shell pipelines
inspecting the sweep and the enumeration query itself, warning falsely once a
minute. A warning that cries wolf is worse than none, so the precise shape of
this match is worth pinning.
"""
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import supervise_poly_sweep as sp  # noqa: E402

PYEXE = (r"C:\Users\x\AppData\Local\Microsoft\WindowsApps"
         r"\PythonSoftwareFoundation.Python.3.11_qbz5n2kfra8p0\python.exe")


class WorkerCommandMatch(unittest.TestCase):
    def match(self, cmd):
        return bool(sp.WORKER_CMD.search(cmd))

    def test_a_real_worker_matches(self):
        self.assertTrue(self.match(
            PYEXE + " arb.py fetch-poly-rpc dni-gabbard us-recession-2025"
            " --start 64338975 --end 66109909 --suffix .w1"))

    def test_a_worker_with_the_only_flag_matches(self):
        self.assertTrue(self.match(
            PYEXE + " arb.py fetch-poly-rpc dni-gabbard --start 1 --end 2"
            " --suffix .x3 --only cache/poly_sweep/neg_deferred.txt"))

    def test_a_quoted_path_before_the_subcommand_still_matches(self):
        self.assertTrue(self.match(
            '"C:/py/python.exe" "arb.py" "fetch-poly-rpc" slug --start 1'))

    def test_the_enumeration_query_itself_does_not_match(self):
        """The bug that made it warn every minute."""
        self.assertFalse(self.match(
            "powershell -NoProfile -Command Get-CimInstance Win32_Process | "
            "Where-Object { $_.CommandLine -like '*fetch-poly-rpc*' }"))

    def test_a_shell_pipeline_inspecting_the_sweep_does_not_match(self):
        self.assertFalse(self.match(
            "bash -c grep -c fetch-poly-rpc cache/poly_sweep/sup.log"))

    def test_the_supervisor_itself_does_not_match(self):
        self.assertFalse(self.match(
            PYEXE + " scripts/supervise_poly_sweep.py"))

    def test_a_different_arb_subcommand_does_not_match(self):
        self.assertFalse(self.match(PYEXE + " arb.py merge dni-gabbard"))

    def test_the_retired_orchestrator_is_not_mistaken_for_a_worker(self):
        """It launched workers; it was not one. Killing it is a separate act,
        and conflating the two would have the supervisor report itself."""
        self.assertFalse(self.match(
            PYEXE + " cache/poly_sweep/orchestrate.py"))


class Finished(unittest.TestCase):
    def test_a_missing_checkpoint_is_not_finished(self):
        self.assertFalse(sp.finished("no-such-suffix-xyz", 100))


if __name__ == "__main__":
    unittest.main()


class ScannedBlocks(unittest.TestCase):
    """Progress must count blocks FETCHED, not distance travelled.

    The deferred phase reported 14.2M blocks outstanding against a true 6.3M,
    because a span with an --only list contains intervals the worker skips and
    those were counted as work. This is the same error the fetcher's own
    progress line had: with --only, blk_hi minus start_block counts every
    skipped block as done and shows a job nearly finished while most of its
    segments are untouched.
    """

    WANT = [(0, 99), (200, 299), (1_000, 1_099)]

    def test_no_only_list_counts_the_whole_span(self):
        self.assertEqual(sp.scanned_blocks(0, 300, None), 300)

    def test_skipped_blocks_are_not_counted(self):
        self.assertEqual(sp.scanned_blocks(0, 300, self.WANT), 200)

    def test_a_partial_prefix_counts_only_what_it_reached(self):
        self.assertEqual(sp.scanned_blocks(0, 250, self.WANT), 150)

    def test_a_span_starting_mid_interval_is_clipped(self):
        self.assertEqual(sp.scanned_blocks(50, 300, self.WANT), 150)

    def test_a_span_covering_no_interval_is_zero(self):
        self.assertEqual(sp.scanned_blocks(400, 900, self.WANT), 0)

    def test_an_empty_range_is_zero_not_negative(self):
        self.assertEqual(sp.scanned_blocks(300, 300, self.WANT), 0)
        self.assertEqual(sp.scanned_blocks(300, 100, self.WANT), 0)
        self.assertEqual(sp.scanned_blocks(300, 100, None), 0)

    def test_the_total_equals_the_sum_of_its_parts(self):
        """A progress figure that is not additive over the split is useless."""
        whole = sp.scanned_blocks(0, 1_100, self.WANT)
        parts = (sp.scanned_blocks(0, 150, self.WANT)
                 + sp.scanned_blocks(150, 500, self.WANT)
                 + sp.scanned_blocks(500, 1_100, self.WANT))
        self.assertEqual(whole, parts)
        self.assertEqual(whole, 300)
