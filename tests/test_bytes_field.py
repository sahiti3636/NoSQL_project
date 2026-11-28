"""The bytes field: a number is kept; '-', a missing token or an empty one is 0; anything else
stays malformed (project statement, and contracts/README.md). No services needed.

Expected values are written out by hand in tests/bytes_cases.py, not computed by a parser.
"""
import re
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import bytes_cases as C                                    # noqa: E402
from etl import contracts, outputs                          # noqa: E402
from etl.engine import BatchSpec, RunContext, load_engine   # noqa: E402

ENV = re.compile(contracts.envelope_regex(), re.S | re.A)


class EnvelopeRegexTest(unittest.TestCase):
    def test_still_13_groups(self):
        self.assertEqual(ENV.groups, 13)

    def test_bytes_token_capture(self):
        # group 13: the number, '-', or None when the token is missing or empty
        want = {"numeric": "1234", "dash": "-", "omitted": None, "empty": None,
                "empty_two_spaces": None, "numeric_over_2^31": "5000000000", "zero": "0"}
        for case, line, _ in C.VALID:
            with self.subTest(case=case):
                m = ENV.match(line)
                self.assertIsNotNone(m, line)
                self.assertEqual(m.group(13), want[case])

    def test_other_fields_unchanged_when_bytes_missing(self):
        m = ENV.match('h3 - - [03/Jul/1995:00:00:01 -0400] "GET /omitted.html HTTP/1.0" 200')
        self.assertEqual(m.groups(), ("h3", "-", "-", "03", "Jul", "1995", "00", "00", "01", "-0400",
                                      "GET /omitted.html HTTP/1.0", "200", None))
        m = ENV.match('h4 - - [04/Jul/1995:00:00:01 -0400] "GET /empty.html HTTP/1.0" 304 ')
        self.assertEqual(m.group(11, 12, 13), ("GET /empty.html HTTP/1.0", "304", None))

    def test_still_malformed(self):
        for case, line in C.MALFORMED:
            with self.subTest(case=case):
                self.assertIsNone(ENV.match(line), line)

    def test_find_semantics_match_too(self):
        # Hive RLIKE, Pig REGEX_EXTRACT_ALL('false') and Java use find(); the pattern is anchored,
        # so find() and match() must agree on every case.
        for line in C.LINES:
            with self.subTest(line=line):
                self.assertEqual(bool(ENV.search(line)), bool(ENV.match(line)))


class ReferenceEngineTest(unittest.TestCase):
    """The test-only Python engine, end to end on the cases, against the hand-written answers."""

    def test_reference_engine(self):
        tmp = Path(tempfile.mkdtemp())
        try:
            (tmp / "in").mkdir(); (tmp / "out").mkdir()
            (tmp / "in" / "piece_1").write_bytes(("\n".join(C.LINES) + "\n").encode())
            n = len(C.LINES)
            eng = load_engine("reference")
            ctx = RunContext("bytes-test", "reference", n, tmp)
            eng.prepare(ctx)
            spec = BatchSpec("bytes-test", "reference", 1, n, 1, n, n, tmp / "in", tmp / "out",
                             pieces=[{"file": "piece_1", "first_line_no": 1, "last_line_no": n}])
            res = eng.process_batch(spec)
            self.assertEqual((res.records_read, res.valid_records, res.malformed_records), C.EXPECTED_COUNTS)
            rows = lambda f: [list(r) for r in outputs.read_rows(tmp / "out" / f)]
            self.assertEqual(sorted(rows("q1.tsv")), C.EXPECTED_Q1)
            self.assertEqual(sorted(rows("q2.tsv")), C.EXPECTED_Q2)
            self.assertEqual(sorted(r[:4] + r[5:] for r in rows("q3.tsv")), C.EXPECTED_Q3)
            self.assertEqual(sorted(rows("malformed.tsv")), C.EXPECTED_MALFORMED)
            eng.cleanup(ctx)
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
