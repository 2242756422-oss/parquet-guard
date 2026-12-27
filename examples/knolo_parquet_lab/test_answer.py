"""End-to-end tests for fixed public evidence and private row checks."""
from collections import Counter
from copy import deepcopy
from itertools import permutations
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

import answer
import fixtures

A = answer.HERE / "fixtures/paired.parquet"
B = answer.HERE / "fixtures/reversed.parquet"


class Answers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.public = answer.public_evidence()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.folder = Path(tmp.name)
        self.record = self.folder / "answer.json"

    def save(self, obj):
        self.record.write_text(json.dumps(obj), encoding="utf-8")

    def test_citations_match_shipped_receipts(self):
        for key in ("pruning", "snapshot"):
            raw = (answer.HERE / "evidence" / (key + ".json")).read_bytes()
            data = json.loads(raw)
            info = self.public["citations"][key]
            self.assertEqual(info["receiptId"], data["receipt"]["receiptId"])
            self.assertEqual(info["objectId"], data["receipt"]["returned"][0]["objectId"])
            self.assertEqual(info["cite"]["pack"], data["pack"])
            self.assertEqual(info["cite"]["bundleSha256"], "sha256-" + hashlib.sha256(raw).hexdigest())

    def test_public_snapshots_and_full_recounts(self):
        for file, total in [(A, 7), (B, 4)]:
            with patch("answer.analyze", side_effect=AssertionError("unexpected planning")):
                found = answer.evaluate(file, self.public)
                self.assertEqual((found["route"], found["count"]), ("snapshot", total))
                self.assertEqual(found["decoded_groups"], [])
                self.save(found)
                self.assertEqual(answer.evaluate(file, self.public, check=self.record), found)

    def test_same_trailer_rejected_but_a_rename_works(self):
        other = self.folder / "private job number 755.parquet"
        other.write_bytes(A.read_bytes())
        self.save(answer.evaluate(A, self.public))
        self.assertNotIn("755.parquet", self.record.read_text())
        self.assertEqual(answer.evaluate(other, self.public, check=self.record)["count"], 7)
        other.write_bytes(B.read_bytes())
        with self.assertRaisesRegex(ValueError, "file_sha256"):
            answer.evaluate(other, self.public, check=self.record)

    def test_all_720_real_alignments(self):
        # Reuse a single scratch path so only one extra file exists at a time.
        path = self.folder / "current.parquet"
        seen, routes, totals = set(), Counter(), Counter()
        trailer = fixtures.tail(A.read_bytes())
        for heights in permutations(fixtures.HEIGHT):
            fixtures.write_variant(path, heights)
            self.assertEqual(fixtures.tail(path.read_bytes()), trailer)
            answer1 = answer.evaluate(path, self.public)
            seen.add(answer1["file_sha256"])
            routes[answer1["route"]] += 1
            totals[answer1["count"]] += 1
            if answer1["route"] == "measure":
                self.assertEqual(answer1["decoded_groups"], [1])
            with pq.ParquetFile(path) as pf:
                self.assertEqual(answer1["count"], answer.recount(pf, answer.FIELDS, answer.LIMITS))
        self.assertEqual(len(seen), 720)
        self.assertEqual(routes, {"snapshot": 2, "measure": 718})
        self.assertEqual(totals, {4: 36, 5: 324, 6: 324, 7: 36})

    def test_cutoff_and_units_change_the_route(self):
        result = answer.evaluate(A, self.public, limits=[4096, 2160])
        self.assertEqual((result["route"], result["count"], result["decoded_groups"]),
                         ("measure", 3, [1, 2]))
        self.save(result)
        answer.evaluate(A, self.public, limits=[4096, 2160], check=self.record)
        unit = answer.evaluate(A, self.public, unit="points")
        self.assertEqual((unit["route"], unit["count"]), ("measure", 7))
        self.save(unit)
        with self.assertRaisesRegex(ValueError, "predicate"):
            answer.evaluate(A, self.public, check=self.record)
        swapped = answer.evaluate(A, self.public, fields=answer.FIELDS[::-1])
        self.assertEqual(swapped["route"], "measure")

    def test_changed_answer_or_unrelated_valid_citation(self):
        for key, value in [("count", 4), ("count", 7.0), ("route", "measure"),
                           ("decoded_groups", [1]), ("version", "other")]:
            self.save({**answer.evaluate(A, self.public), key: value})
            with self.assertRaisesRegex(ValueError, key):
                answer.evaluate(A, self.public, check=self.record)
        altered = deepcopy(answer.evaluate(A, self.public))
        altered["citations"]["snapshot"] = altered["citations"]["pruning"]
        self.save(altered)
        with self.assertRaisesRegex(ValueError, "citations"):
            answer.evaluate(A, self.public, check=self.record)

    def test_an_agreeing_cache_and_report_still_need_the_rows(self):
        # Controlled wrong lookup injected *after* MCP for the independent check.
        mistaken = deepcopy(self.public)
        mistaken["fact"]["counts"][hashlib.sha256(A.read_bytes()).hexdigest()] = 6
        self.save(answer.evaluate(A, mistaken))
        with self.assertRaisesRegex(ValueError, "full recount"):
            answer.evaluate(A, mistaken, check=self.record)

    def test_private_no_stats_int64_and_nulls(self):
        file = self.folder / "fixture.parquet"
        n = 2**53 + 1
        pq.write_table(pa.table({"t": [3, 4, None, 4, 2], "z": [n, n-1, n+1, n, None]}),
                       file, row_group_size=2, write_statistics=False)
        args = (file, self.public, ["z", "t"], (n, 3), "ticks")
        result = answer.evaluate(*args)
        self.assertEqual(result["predicate"]["at_least"], [str(n), "3"])
        self.assertEqual((result["route"], result["count"], result["decoded_groups"]),
                         ("measure", 2, [0, 1, 2]))
        self.save(result)
        answer.evaluate(*args, check=self.record)

    def test_duplicate_field_and_nonintegral_claim(self):
        self.record.write_text('{"count":7,"count":7}')
        with self.assertRaisesRegex(ValueError, "duplicate"):
            answer.evaluate(A, self.public, check=self.record)
        for val in [True, 1.0, None, "1"]:
            with self.assertRaises(ValueError):
                answer.check_saved({"count": val}, {"count": 1})


if __name__ == "__main__":
    unittest.main()
