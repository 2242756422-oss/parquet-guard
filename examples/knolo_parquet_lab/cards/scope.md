# Unsupported layouts and safe fallback

The example plans a conjunction of two inclusive integer comparisons on distinct flat fields. It relies on valid Parquet statistics, ordinary signed ordering and one consistent file version. Each stored non-null value must be within the reported bounds. It does not assume both endpoints occur.

For missing statistics, widen the range and keep reading when necessary. If the file contains nested fields, duplicate names, unsupported logical types or contradictory bounds, stop the example and use a reader that implements the required semantics. No inference about floating point NaN, byte collation, decimal scale, timestamp conversion, image rotation or data quality follows from this pack.

The evidence contains author-created numbers only. Do not add a private file, its path, its statistics or a user query to a public receipt. The real-file command runs locally and prints group statistics. Treat its output as potentially sensitive.
