"""Build two small real Parquet files, then measure them independently."""
from hashlib import sha256
from itertools import permutations
from pathlib import Path
import json
import tempfile

import pyarrow as pa
import pyarrow.parquet as pq

from framecheck import inspect_file

BASE = Path(__file__).resolve().parent
FIELDS = ("width_px", "height_px")
LIMITS = (3840, 2160)
WIDTH = [960, 1280, 1920, 3840, 4096, 5120]
HEIGHT = [540, 720, 1080, 2160, 2304, 2880]


def write(directory):
    # Flat INT32, equal page lengths, deliberately no filename or user metadata.
    directory.mkdir(exist_ok=True, parents=True)
    for name, heights in [("paired", HEIGHT), ("reversed", HEIGHT[::-1])]:
        write_variant(directory / f"{name}.parquet", heights)


def write_variant(path, heights):
    groups = [
        (WIDTH, [540, 720, 1080, 1200, 1440, 1600]),  # no tall frame
        (WIDTH, heights),                              # ambiguous
        ([3840, None, None, 4000, 4000, 4096], [2160] * 6),
        ([None] * 6, HEIGHT),
    ]
    table = pa.table({
        field: pa.array([v for group in groups for v in group[i]], type=pa.int32())
        for i, field in enumerate(FIELDS)
    })
    pq.write_table(
        table, path, version="2.6",
        row_group_size=6, compression="NONE", use_dictionary=False,
        write_page_index=False, write_page_checksum=False, store_schema=False,
    )


def tail(data):
    if data[:4] != b"PAR1" or data[-4:] != b"PAR1":
        raise ValueError("expected PAR1 magic")
    length = int.from_bytes(data[-8:-4], "little")
    if length < 1 or length > len(data) - 12:
        raise ValueError("invalid metadata length")
    return data[-8-length:]  # FileMetaData + little-endian length + final PAR1


def accepted(row):
    return all(v is not None and v >= t for v, t in zip(row, LIMITS))


def measure(directory):
    results = {}
    for name in ("paired", "reversed"):
        path = directory / (name + ".parquet")
        data = path.read_bytes()
        footer = tail(data)
        with pq.ParquetFile(path) as pf:
            rows = []
            for i in range(pf.num_row_groups):
                group = pf.read_row_group(i).to_pydict()
                rows.append(list(map(list, zip(*(group[f] for f in FIELDS)))))
        counts = [sum(map(accepted, group)) for group in rows]
        plan = inspect_file(path, FIELDS, LIMITS, execute=True)
        if counts != [g["matches"] for g in plan["groups"]]:
            raise AssertionError("full scan and selective scan disagree")
        results[name] = dict(sha256=sha256(data).hexdigest(), size=len(data),
                             counts=counts, rows=rows, matches=sum(counts))
    x, y = [(directory / f"{name}.parquet").read_bytes() for name in results]
    if x == y or tail(x) != tail(y):
        raise AssertionError("expected different bodies and identical metadata trailers")
    if results["paired"]["counts"] != [0, 3, 4, 0] or results["reversed"]["counts"] != [0, 0, 4, 0]:
        raise AssertionError("unexpected fixture counts")
    # Compute the full conditional distribution for all possible row alignments.
    hist = [0] * 4
    for order in permutations(HEIGHT):
        hist[sum(map(accepted, zip(WIDTH, order)))] += 1
    return dict(
        fields=list(FIELDS), thresholds=list(LIMITS), files=results,
        metadata_bytes=len(footer)-8, trailer_bytes=len(footer),
        trailer_sha256=sha256(footer).hexdigest(),
        plan=inspect_file(directory / "paired.parquet", FIELDS, LIMITS),
        counts_by_alignment=hist,
    )


def main():
    fixtures = BASE / "fixtures"
    with tempfile.TemporaryDirectory() as d:
        fresh = Path(d)
        write(fresh)
        for name in ["paired.parquet", "reversed.parquet"]:
            if (fixtures / name).read_bytes() != (fresh / name).read_bytes():
                raise AssertionError(f"{name} differs from local rebuild with PyArrow {pa.__version__}")
    report = measure(fixtures)
    if json.loads((fixtures / "report.json").read_text()) != report:
        raise AssertionError("fixture report mismatch")
    print("Both files rebuild byte for byte. Four groups each. Read group 1 only.")
    print("Matches for the whole files: 7 vs 4. Ambiguous group: 3 vs 0.")
    print("Shared trailer:", report["trailer_bytes"], "bytes,", report["trailer_sha256"])


if __name__ == "__main__":
    main()
