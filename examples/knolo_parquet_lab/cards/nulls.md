# Missing null counts differ from a recorded zero

SQL WHERE drops an unknown comparison. A lower bound of 3840 says nothing about rows where width_px is null. With six rows, two recorded null widths, all other widths at least 3840 and all six heights at least 2160, four rows qualify. With the same bounds but missing null counts, a conservative reader cannot certify four.

If two fields have four and five passing values among six rows, the intersection can be three or four. Separate null counts do not locate the missing values. Counting the smaller marginal as the intersection can overstate the result.

Treat unknown null counts as absent. For repeated fields a leaf can represent several values per row. Refuse nested input here, even when the min and max look familiar. The tool supports separate flat signed INT32 or INT64 fields only.
