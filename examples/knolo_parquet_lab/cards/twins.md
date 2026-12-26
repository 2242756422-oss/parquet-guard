# Identical trailers can hide different row pairings

Two synthetic photo indexes have the same 775 trailing bytes. That region holds 767 bytes of Parquet FileMetaData, a four-byte length and the final PAR1 magic. Neither body is identified by its trailer.

Count rows with width_px >= 3840 AND height_px >= 2160. The second row group contains the same sorted widths and the same multiset of heights in both files. Three widths and three heights clear the thresholds. Pairing those values by ascending rank gives three matches. Reversing the heights gives zero. The other groups add four to both counts.

With these six distinct heights there are 720 permutations. Exactly 36 yield zero matches, 324 yield one, 324 yield two, and 36 yield three. This is an enumeration of possible joins inside one group. It gives no probabilities for a photographer's data.

If only the trailer is available, withhold the exact count. Request the two projected columns from group 1 (zero-based). A receipt for this advice cannot tell you which file is open.
