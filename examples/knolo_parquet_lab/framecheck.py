"""Plan and count a pair of >= predicates on flat signed Parquet integers.

Only the optional file adapter imports PyArrow. The arithmetic has no dependency.
"""
from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
import json
from pathlib import Path


@dataclass(frozen=True)
class Stats:
    low: int | None = None
    high: int | None = None
    nulls: int | None = None


@dataclass(frozen=True)
class Span:
    lower: int
    upper: int

    def __post_init__(self):
        if not 0 <= self.lower <= self.upper:
            raise ValueError("invalid count interval")

    @property
    def action(self):
        if self.upper == 0:
            return "skip"
        if self.lower == self.upper:
            return "count"
        return "read"


def ge(rows: int, stats: Stats, cutoff: int) -> Span:
    """Safe bounds for one SQL WHERE predicate, with no exact-extrema premise."""
    if type(rows) is not int or rows < 0 or type(cutoff) is not int:
        raise ValueError("expected a nonnegative row count and integer cutoff")
    low, high, nulls = stats.low, stats.high, stats.nulls
    if any(x is not None and type(x) is not int for x in (low, high, nulls)):
        raise ValueError("statistics must be integers or absent")
    if nulls is not None and not 0 <= nulls <= rows:
        raise ValueError("null count outside row group")
    if low is not None and high is not None and high < low:
        raise ValueError("inverted column bounds")
    limit = rows if nulls is None else rows - nulls
    if not limit or (high is not None and high < cutoff):
        return Span(0, 0)
    if low is not None and low >= cutoff and nulls is not None:
        return Span(limit, limit)
    return Span(0, limit)


def together(rows: int, left: Span, right: Span) -> Span:
    """Intersection bounds over two sets of row IDs, with arbitrary overlap."""
    if left.upper > rows or right.upper > rows:
        raise ValueError("too many matching rows")
    return Span(max(0, left.lower + right.lower - rows), min(left.upper, right.upper))


def decision(rows, left, right, width, height):
    a = ge(rows, left, width)
    b = ge(rows, right, height)
    pair = together(rows, a, b)
    return {
        "rows": rows,
        "left": asdict(left),
        "right": asdict(right),
        "passes": [asdict(a), asdict(b)],
        **asdict(pair),
        "action": pair.action,
    }


def _stats(column) -> Stats:
    s = column.statistics
    if s is None:
        return Stats()
    return Stats(
        s.min if s.has_min_max else None,
        s.max if s.has_min_max else None,
        s.null_count if s.has_null_count else None,
    )


def _validate(pf, names, thresholds):
    import pyarrow as pa
    if len(names) != 2 or len(thresholds) != 2 or names[0] == names[1]:
        raise ValueError("choose two different top-level fields and two thresholds")
    schema = pf.schema_arrow
    if len(set(schema.names)) != len(schema.names) or any(
        pa.types.is_nested(field.type) for field in schema
    ):
        raise ValueError("expected a flat schema with distinct names")
    indices = []
    for field, threshold in zip(names, thresholds):
        i = schema.get_field_index(field)
        if i < 0:
            raise ValueError(f"missing column {field!r}")
        dtype = schema.field(i).type
        leaf = pf.schema.column(i)
        if (
            dtype not in (pa.int32(), pa.int64())
            or leaf.max_repetition_level != 0
            or leaf.name != field
            or leaf.physical_type != f"INT{dtype.bit_width}"
            or leaf.logical_type.type not in ("NONE", "INT")
        ):
            raise ValueError(f"expected flat signed INT32/INT64 for {field!r}")
        half = 1 << (dtype.bit_width - 1)
        if type(threshold) is not int or not -half <= threshold < half:
            raise ValueError(f"threshold outside {dtype}")
        indices.append(i)
    return indices


def analyze(pf, names, thresholds, *, execute=False):
    """Trust a valid, stable footer. Read two columns in uncertain groups only."""
    a, b = _validate(pf, names, thresholds)
    groups = []
    for i in range(pf.num_row_groups):
        rg = pf.metadata.row_group(i)
        ca, cb = rg.column(a), rg.column(b)
        if any(c.num_values != rg.num_rows for c in (ca, cb)):
            raise ValueError("flat column length disagrees with group size")
        g = decision(rg.num_rows, _stats(ca), _stats(cb), *thresholds)
        g.update(group=i, chunk_bytes=ca.total_compressed_size + cb.total_compressed_size)
        if execute:
            g["matches"] = g["lower"]
            if g["action"] == "read":
                import pyarrow.compute as pc
                count = 0
                for batch in pf.iter_batches(row_groups=[i], columns=list(names),
                                             batch_size=65536, use_threads=False):
                    x, y = [batch.column(batch.schema.get_field_index(n)) for n in names]
                    mask = pc.and_(pc.greater_equal(x, thresholds[0]),
                                   pc.greater_equal(y, thresholds[1]))
                    count += pc.sum(mask).as_py() or 0
                if not g["lower"] <= count <= g["upper"]:
                    raise ValueError("measured count contradicts this footer")
                g["matches"] = count
        groups.append(g)
    total = {
        "fields": list(names), "thresholds": list(thresholds),
        "rows": pf.metadata.num_rows,
        "lower": sum(g["lower"] for g in groups),
        "upper": sum(g["upper"] for g in groups),
        "read_groups": [g["group"] for g in groups if g["action"] == "read"],
        "groups": groups,
    }
    if execute:
        total["matches"] = sum(g["matches"] for g in groups)
    return total


def inspect_file(path, names, thresholds, *, execute=False):
    import pyarrow.parquet as pq
    # A local file handle avoids implicit URL handling. Output contains no rows.
    with Path(path).open("rb") as f, pq.ParquetFile(f, pre_buffer=False) as pf:
        return analyze(pf, names, thresholds, execute=execute)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path)
    parser.add_argument("--fields", nargs=2, default=["width_px", "height_px"])
    parser.add_argument("--at-least", nargs=2, type=int, default=[3840, 2160])
    parser.add_argument("--execute", action="store_true",
                        help="read uncertain groups and produce an exact count")
    args = parser.parse_args()
    try:
        result = inspect_file(args.file, args.fields, args.at_least, execute=args.execute)
    except (OSError, ValueError, ImportError) as err:
        parser.error(str(err))
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
