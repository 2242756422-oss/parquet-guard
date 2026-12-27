"""Return a local Parquet answer or independently recount a saved answer."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess

import pyarrow.parquet as pq

from framecheck import _validate, analyze

HERE = Path(__file__).resolve().parent
FIELDS = ("width_px", "height_px")
LIMITS = (3840, 2160)
SQL = "width_px >= 3840 AND height_px >= 2160"


def public_evidence():
    # Only fixed public prompts reach MCP. No local filename, digest or field.
    env = {k: os.environ[k] for k in ("PATH", "SystemRoot", "TMPDIR", "TEMP", "TMP")
           if k in os.environ}
    result = subprocess.run(
        ["node", "proof.mjs", "--evidence"], cwd=HERE, env=env,
        stdin=subprocess.DEVNULL, capture_output=True, timeout=60, check=True,
    )
    return json.loads(result.stdout)


def recount(pf, fields, limits):
    """Read all the rows, ignoring statistics, the cache and the planner."""
    a, b = limits
    count = 0
    seen = 0
    for batch in pf.iter_batches(columns=list(fields), batch_size=8192, use_threads=False):
        x, y = (batch.column(batch.schema.get_field_index(k)).to_pylist() for k in fields)
        count += sum(u is not None and v is not None and u >= a and v >= b
                     for u, v in zip(x, y, strict=True))
        seen += batch.num_rows
    if seen != pf.metadata.num_rows:
        raise ValueError("row count changed during the full scan")
    return count


def unique_keys(pairs):
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate field in the saved answer")
        obj[key] = value
    return obj


def check_saved(record, answer):
    if not isinstance(record, dict) or record.keys() != answer.keys():
        raise ValueError("unexpected answer format")
    for key, value in answer.items():
        # Keep integers distinct from true, false and floating-point numbers.
        if json.dumps(record[key], sort_keys=True) != json.dumps(value, sort_keys=True):
            raise ValueError(f"saved {key} does not match this run")


def evaluate(path, evidence, fields=FIELDS, limits=LIMITS, unit="pixels", *, check=None):
    """Use a trusted pack, valid statistics and one stable local file."""
    if not unit.strip():
        raise ValueError("give the thresholds a unit")
    fact = evidence["fact"]
    with Path(path).open("rb") as src:
        start = os.fstat(src.fileno())
        digest = hashlib.file_digest(src, "sha256").hexdigest()
        src.seek(0)
        with pq.ParquetFile(src, pre_buffer=False) as pf:
            _validate(pf, fields, limits)
            exact = (tuple(fields) == FIELDS and tuple(limits) == LIMITS and
                     fact["sql"] == SQL and fact["unit"] == unit == "pixels")
            cached = fact["counts"].get(digest) if exact else None
            if cached is None:
                result = analyze(pf, fields, limits, execute=True)
                count, groups = result["matches"], result["read_groups"]
                route = "measure"
            else:
                count, groups, route = cached, [], "snapshot"
            if type(count) is not int or not 0 <= count <= pf.metadata.num_rows:
                raise ValueError("invalid count")
            answer = {
                "version": "framecheck-v1",
                "file_sha256": digest,
                "predicate": {"fields": list(fields), "at_least": [str(x) for x in limits],
                              "unit": unit},
                "citations": evidence["citations"],
                "route": route,
                "decoded_groups": groups,
                "count": count,
            }
            if check is not None:
                saved = json.loads(Path(check).read_bytes(), object_pairs_hook=unique_keys)
                check_saved(saved, answer)
                if recount(pf, fields, limits) != count:
                    raise ValueError("full recount disagrees with the answer")
            end = os.fstat(src.fileno())
            if (start.st_size, start.st_mtime_ns) != (end.st_size, end.st_mtime_ns):
                raise ValueError("input changed, retry on an immutable file")
    return answer


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("file", type=Path)
    cli.add_argument("--fields", nargs=2, default=FIELDS)
    cli.add_argument("--at-least", type=int, nargs=2, default=LIMITS)
    cli.add_argument("--unit", default="pixels", help="label only, no conversion")
    cli.add_argument("--check", type=Path, help="compare a saved answer and count all rows")
    args = cli.parse_args()
    try:
        evidence = public_evidence()
        out = evaluate(args.file, evidence, args.fields, args.at_least, args.unit, check=args.check)
    except subprocess.SubprocessError:
        cli.error("Knolo evidence unavailable. Check npm ci and node proof.mjs --evidence.")
    except (OSError, ValueError) as exc:
        cli.error(str(exc))
    if args.check is not None:
        out = {"ok": True, "recount": out["count"], "file_sha256": out["file_sha256"]}
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
