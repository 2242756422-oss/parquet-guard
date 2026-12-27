# Framecheck · When can an agent reuse a Parquet count?

A photo catalog has 24 rows. How many have `width_px >= 3840 AND height_px >= 2160`?
Two real Parquet files share their last 775 bytes, including the entire footer.
One has **7** matches. The other has **4**. A cache keyed on that footer will give a wrong answer for one file.

![The same six widths meet heights in two orders. Three rows pass both cutoffs when paired. None do when reversed. Four more rows always qualify in the other groups.](alignment.svg)

Open **[index.html](index.html)** from a local checkout and choose **Reversed**. Move the slider one step to see why an unseen arrangement requires a fresh count. The demo runs offline from a [fixed extract](fixtures/report.json). The checkout includes Parquet files for the first and last positions.

This [Knolo Lane 3](https://github.com/HiveForensics-AI/knolo-core/issues/294) pack gives an agent six short reference cards, a read-only mount, and a test for when to withhold a number. A Knolo receipt establishes retrieval integrity. The independent Parquet reads establish the counts.

## Replay the pack

Run the commands from this directory (`examples/knolo_parquet_lab` on the `knolo-parquet-lab` branch). Use Node 20 or newer and npm. The locked install fetches the published packages. Tests run locally.

```sh
npm ci --ignore-scripts --no-audit --no-fund
npm test
```

The test rebuilds the V5 image from six allowlisted [cards](cards) in a temporary home, exports it, checks the pins, and calls the official MCP server over stdio. It checks the retrieved content, exports six redacted receipts, and runs both verification commands on the fresh and shipped bundles. New runs have their own receipt IDs. A wrong state root must fail both checks.

| [Image](evidence/files.v5) | [Pin](evidence/pin.json) |
| --- | --- |
| sha256 | `c0832854117fa0b44e419c7c0e324af69e522be0d3ea5386c7e60de1e4f07c74` |
| stateRoot | `sha256-1514085aa0f9bada928a6ed471e0e7c2a3e2df3b0ea89502d2941cb7625b525d` |

[Full verify and cite output](evidence/output.json) · [Snapshot receipt](evidence/snapshot.json) · [Query policy](evidence/policy.json)

```sh
node_modules/.bin/knolo receipt verify evidence/snapshot.json --pack evidence/files.v5
node_modules/.bin/knolo receipt cite evidence/snapshot.json --pack evidence/files.v5
```

The recorded snapshot query returns `ok=true`, `decision=allow` and `redactedCaller=true`. Its citation binds the bundle `sha256-379b6d3e64790be0f12ab46d3e393bf45dad4db477c220746a55a9b4ef05fb21` to the pin above.

## Ask the pack, then check a saved answer

Use Python 3.11–3.13 in a virtual environment with the pinned PyArrow wheel.

```sh
python -m pip install -r requirements.txt
python -m unittest -v test_framecheck test_answer
python fixtures.py
out=$(mktemp -d)
python answer.py fixtures/paired.parquet > "$out/count.json"
python answer.py fixtures/paired.parquet --check "$out/count.json"
python answer.py fixtures/paired.parquet --at-least 4096 2160
```

The first answer reuses **7** from the snapshot card. The check independently counts every row. Raising the width to 4096 takes the measurement path, decodes groups 1 and 2 and returns **3**. Try the following negative control. It must exit with status 2 because the body changed, even though the trailers match.

```sh
python answer.py fixtures/reversed.parquet --check "$out/count.json"
```

[answer.py](answer.py) gets the snapshot and pruning cards from the local MCP server. [proof.mjs](proof.mjs) verifies and cites the two shipped receipts and checks that the live hits have the same object IDs. Only the fixed public queries go to MCP. The JSON answer contains the file digest, predicate, unit, route, decoded group IDs, count and citations. Keep it local. The citations cover public cards. The count can be checked separately, even if a saved answer and a cached value agree on the wrong number.

For another file, try `python answer.py table.parquet --fields x y --at-least 20 30 --unit mm`. Units label the numbers without converting them. Check with the same options and `--check PATH`. Use an immutable file. Hashing reads all bytes, including for a cache hit. The check decodes both columns across all groups with plain Python comparisons.

## Inspect the plan

```sh
python framecheck.py fixtures/paired.parquet
python framecheck.py fixtures/reversed.parquet --execute
```

| Group | Footer decision | Paired | Reversed |
| --- | --- | ---: | ---: |
| 0 | Skip. Tallest frame is 1600 px. | 0 | 0 |
| 1 | Read both columns. Three widths and three heights pass separately. | 3 | 0 |
| 2 | Count the four known non-null widths. All heights pass. | 4 | 4 |
| 3 | Skip. All widths are null. | 0 | 0 |

The plan gives **[4, 10]** from conservative bounds alone. Its one uncertain group covers 150 of 544 column chunk bytes. Those are metadata sizes. Actual disk reads depend on buffering.
Given the six individual heights, the 720 alignments yield totals of 4, 5, 6 or 7 in 36, 324, 324 and 36 cases. The footer alone does not supply those individual values.

The [exhaustive test](test_answer.py) writes all 720 arrangements to one temporary path in turn. It checks that every trailer is identical, that the 720 whole-file digests differ and that the totals follow the distribution above. Two counts come from the snapshot. The other 718 require reading group 1. A separate full scan checks every answer.

For another local file use `python framecheck.py file.parquet --fields x y --at-least 20 30`. Add `--execute` to decode uncertain groups. The reader assumes a stable file, truthful statistics, distinct flat signed INT32 or INT64 fields, and SQL null semantics. It rejects unsupported layouts. Output includes group statistics. Keep private data and logs local.

## Use the pack with another MCP client

```sh
node mount.mjs .framecheck-local
node_modules/.bin/knolo-mcp --config "$PWD/.framecheck-local/mount.json"
```

The first command creates a new private directory and prints an absolute config path. Set the second command as your client's stdio server using absolute paths. Audit records stay in that directory. Use a fresh directory when moving the checkout.

Try `identical trailers different row pairings` or `snapshot binding cached count answers` with `knolo_search`, then pass the hit's `objectId`, `imageId` and `stateRoot` to `knolo_get`. The [snapshot card](cards/snapshot.md) binds the predicate and units to whole-file digests. An unseen digest, a changed cutoff or different units produces `READ`. In production, a trusted immutable object version can avoid hashing an entire file before planning.

[Parquet layout](https://parquet.apache.org/docs/file-format/) · [Statistics](https://github.com/apache/parquet-format/blob/master/src/main/thrift/parquet.thrift) · [PyArrow reader](https://arrow.apache.org/docs/21.0/python/generated/pyarrow.parquet.ParquetFile.html) · [Knolo receipt guide](https://github.com/HiveForensics-AI/knolo-core/blob/main/docs/guides/receipt-bundle.md)

Original synthetic data and code developed with OpenAI Codex. [Apache-2.0](LICENSE).
