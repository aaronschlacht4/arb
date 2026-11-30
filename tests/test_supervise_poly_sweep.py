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
