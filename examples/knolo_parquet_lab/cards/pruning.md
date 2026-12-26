# Prune impossible groups, count fixed groups, read the rest

For each supported flat integer column and inclusive threshold T, let n be the row count and u the non-null count if it is known. The following decisions assume truthful statistics and a stable snapshot.

1. If all values are null, or the upper bound is strictly below T, zero rows qualify. Equality with T still qualifies.
2. If the lower bound is at least T and u is known, exactly u rows qualify.
3. Otherwise use an interval from zero to u, or from zero to n if u is missing.

For two conditions on the same rows with count ranges [a,b] and [c,d], use [max(0,a+c-n), min(b,d)] for their conjunction. No independence assumption is needed. Disjoint and nested sets attain the extreme overlaps for fixed individual counts. Loose metadata can make this interval wider than necessary.

For COUNT(*) with this filter, skip groups whose upper bound is zero, add fixed counts without decoding, and read both predicate columns only where the interval has width. This shortcut does not produce the qualifying rows for SELECT *.
