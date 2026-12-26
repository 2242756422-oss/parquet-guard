"""One command exercises the bounds, real files and the exact I/O plan."""
import io
from itertools import product
from pathlib import Path
import random
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from framecheck import Stats, Span, analyze, ge, inspect_file, together
from fixtures import FIELDS, LIMITS, measure, tail

FIX = Path(__file__).resolve().parent / "fixtures"


def opened(table, **kwargs):
    buffer = io.BytesIO()
    pq.write_table(table, buffer, **kwargs)
    buffer.seek(0)
    return pq.ParquetFile(buffer)


class Bounds(unittest.TestCase):
    def test_unknown_statistics_and_equality(self):
        self.assertEqual(ge(6, Stats(), 4), Span(0, 6))
        self.assertEqual(ge(6, Stats(4, 4, None), 4), Span(0, 6))
        self.assertEqual(ge(6, Stats(4, 4, 2), 4), Span(4, 4))
        self.assertEqual(ge(6, Stats(None, 3, None), 4), Span(0, 0))
        self.assertEqual(ge(6, Stats(None, None, 6), 4), Span(0, 0))
        self.assertEqual(ge(6, Stats(1, 4, 2), 4), Span(0, 4))
        self.assertEqual(together(6, Span(4, 4), Span(5, 5)), Span(3, 4))
        for bad in (Stats(5, 4), Stats(nulls=-1), Stats(nulls=7), Stats(low=1.5)):
            with self.assertRaises(ValueError):
                ge(6, bad, 1)

    def test_exhaustive_marginals(self):
        # 1,365 nullable columns of length up to 5. Bounds may be loose.
        checked = 0
        for n in range(6):
            for xs in product([None, -1, 0, 1], repeat=n):
                live = [x for x in xs if x is not None]
                lo = [None] if not live else [None, min(live), min(live)-1]
                hi = [None] if not live else [None, max(live), max(live)+1]
                for a,b,c,t in product(lo, hi, [None, n-len(live)], range(-2, 3)):
                    span = ge(n, Stats(a, b, c), t)
                    actual = sum(x >= t for x in live)
                    self.assertTrue(span.lower <= actual <= span.upper)
                    checked += 1
        self.assertEqual(checked, 122370)

    def test_extreme_intersections_reachable(self):
        # Every pair of row-ID sets with up to 8 rows.
        for n in range(9):
            oracle = {}
            for a, b in product(range(1 << n), repeat=2):
                oracle.setdefault((a.bit_count(), b.bit_count()), set()).add((a & b).bit_count())
            for (a, b), values in oracle.items():
                self.assertEqual(together(n, Span(a, a), Span(b, b)),
                                 Span(min(values), max(values)))


class Files(unittest.TestCase):
    def test_real_twins(self):
        result = measure(FIX)
        self.assertEqual(result["counts_by_alignment"], [36, 324, 324, 36])
        self.assertEqual(result["plan"]["read_groups"], [1])
        self.assertEqual(result["plan"]["lower"], 4)
        self.assertEqual(result["plan"]["upper"], 10)
        for name, total in [("paired", 7), ("reversed", 4)]:
            path = FIX / (name + ".parquet")
            plan = inspect_file(path, FIELDS, LIMITS)
            self.assertEqual(plan, result["plan"])
            self.assertNotIn("matches", plan)
            self.assertEqual(inspect_file(path, FIELDS, LIMITS, execute=True)["matches"], total)
        for bad in (b"PAR1", b"PAR1\xff\xff\xff\xffPAR1"):
            with self.assertRaises(ValueError):
                tail(bad)

    def test_exact_row_group_calls(self):
        with pq.ParquetFile(FIX / "paired.parquet", pre_buffer=False) as f:
            calls = []
            class Reader:
                schema, schema_arrow = f.schema, f.schema_arrow
                num_row_groups, metadata = f.num_row_groups, f.metadata

                def iter_batches(self, **kwargs):
                    calls.append((kwargs["row_groups"], kwargs["columns"]))
                    return f.iter_batches(**kwargs)
            analyze(Reader(), FIELDS, LIMITS)
            self.assertEqual(calls, [])
            analyze(Reader(), FIELDS, LIMITS, execute=True)
            self.assertEqual(calls, [([1], list(FIELDS))])

    def test_no_statistics_and_nulls_across_batches(self):
        table = pa.table({"y": [1] * 65536 + [2, 3, 4],
                          "x": [None] * 65536 + [2, None, 3]})
        with opened(table, write_statistics=False) as pf:
            result = analyze(pf, ["x", "y"], [2, 2], execute=True)
            self.assertEqual(result["matches"], 2)
            self.assertEqual(result["read_groups"], [0])

    def test_differential_counts(self):
        rng = random.Random(197)
        for kind, stats in product([pa.int32(), pa.int64()], [True, False, ["b"]]):
            data = {k:[rng.choice([None,-8,1,2,3,7]) for _ in range(53)] for k in "ab"}
            t = pa.table({k: pa.array(x, type=kind) for k, x in data.items()})
            with opened(t, row_group_size=7, write_statistics=stats) as pf:
                for left, right in product([-9, 1, 3, 8], repeat=2):
                    r = analyze(pf, ["b", "a"], [left, right], execute=True)
                    count = sum(x >= left and y >= right for x, y in zip(data["b"], data["a"])
                                if x is not None and y is not None)
                    self.assertEqual(r["matches"], count)
                    self.assertTrue(r["lower"] <= count <= r["upper"])

    def test_wrong_schema_or_arguments(self):
        for values in ([1.0], ["x"], [[1]], pa.array([1], type=pa.uint64()),
                       pa.array([1], type=pa.timestamp("ms"))):
            with opened(pa.table({"x": values, "y": [1]})) as pf, self.assertRaises(ValueError):
                analyze(pf, ["x", "y"], [0, 0])
        with opened(pa.table({"x": [1], "y":[2]})) as pf:
            for fields, values in [(["x","x"],[0,1]), (["x","z"],[0,1]), (["x","y"],[2**64,2])]:
                with self.assertRaises(ValueError):
                    analyze(pf, fields, values)


if __name__ == "__main__":
    unittest.main()
