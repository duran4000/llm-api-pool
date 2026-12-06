"""链首失败快照测试：写入/读回/脱敏/坏行跳过。"""
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "app"))
import chain_fail_trace as cft  # noqa: E402


class TestChainFailTrace(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.NamedTemporaryFile(suffix=".jsonl", delete=False)
        self.tmp.close()
        self.path = self.tmp.name

    def tearDown(self):
        Path(self.path).unlink(missing_ok=True)

    def test_write_and_read(self):
        cft.record(self.path, phase="attempt_fail", cid="minimax",
                   attempt_model="MiniMax-M4", kind="upstream_error",
                   error="Token Plan 用量上限 (2056)", latency=10.17,
                   will_switch=True, attempted=["minimax"])
        rows = cft.read(self.path)
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual(r["cid"], "minimax")
        self.assertEqual(r["attempt_model"], "MiniMax-M4")
        self.assertAlmostEqual(r["latency"], 10.17)
        self.assertTrue(r["will_switch"])
        self.assertIn("2056", r["error"])
        self.assertIn("time", r)

    def test_secret_masked(self):
        cft.record(self.path, error="bad key sk-abcdef123456 rejected "
                                    "Bearer abcdefghijkl token")
        err = cft.read(self.path)[0]["error"]
        self.assertNotIn("sk-abcdef123456", err)
        self.assertNotIn("Bearer abcdefghijkl", err)
        self.assertIn("***", err)

    def test_error_truncated(self):
        cft.record(self.path, error="x" * 1000)
        self.assertEqual(len(cft.read(self.path)[0]["error"]), 400)

    def test_missing_file(self):
        self.assertEqual(cft.read(self.path + ".nope"), [])

    def test_bad_line_skipped(self):
        with open(self.path, "a", encoding="utf-8") as f:
            f.write("{not json\n")
        cft.record(self.path, phase="attempt_fail", cid="x")
        rows = cft.read(self.path)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["cid"], "x")

    def test_multiple_appends(self):
        for i in range(5):
            cft.record(self.path, cid="c%d" % i, error="err%d" % i)
        rows = cft.read(self.path)
        self.assertEqual(len(rows), 5)
        self.assertEqual([r["cid"] for r in rows], ["c%d" % i for i in range(5)])


def main():
    suite = unittest.TestLoader().loadTestsFromTestCase(TestChainFailTrace)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    print("\n=== %d passed, %d failed ===" % (result.testsRun,
          len(result.failures) + len(result.errors)))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
