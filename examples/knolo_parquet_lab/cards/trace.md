# Contact sheet scan trace for the 3840 by 2160 filter

Use the unrotated pixel dimensions as stored. These are two synthetic catalogs. Each has 24 rows in four groups of six. Read the following groups with zero-based indexing.

- Group 0 has maximum height 1600. Skip it.
- Group 1 has widths 960 to 5120 and heights 540 to 2880. Both ranges cross the thresholds. Read the two columns together.
- Group 2 has minimum width 3840 and two null widths, with six heights of 2160. Add exactly four, including values equal to the limits.
- Group 3 contains six null widths. Skip it.

The conservative planner reports [4,10] before reading rows. The two projected chunks in the uncertain group occupy 150 of 544 compressed column-chunk bytes. Those sizes come from the footer. They exclude the footer itself, buffering, and filesystem read-ahead. They do not measure physical I/O or elapsed time.

On a count request, state the interval and next read if the data is unavailable. Give a measured total only for the matching input snapshot.
