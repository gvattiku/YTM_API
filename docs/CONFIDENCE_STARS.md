# Match confidence stars

The Apple Music rating is used as a **match confidence** label for this library.
It is not a rating of how much the owner likes a song.

| Stars | Assignment | Meaning |
| --- | --- | --- |
| 3 | Unique official Songs-catalog match passes strict title, artist, album, and duration checks | High confidence |
| 2 | Reviewed suggestion has close title/album/duration evidence and partial artist agreement | Medium confidence |
| 1 | Reviewed suggestion is ambiguous or misses the stronger evidence thresholds | Low confidence |

For the reviewed candidate list, one top-ranked official ATV song is selected
per CSV row. Ties are marked 1 star. Otherwise, 3 stars require title
similarity ≥98, album similarity ≥88, duration difference ≤8 seconds, and
artist similarity ≥65. Two stars require title ≥88, album ≥70, duration
difference ≤20 seconds, and artist similarity ≥40. Other reviewed candidates
receive 1 star. Rows without a catalog suggestion remain unresolved.

Music ratings use its 0–100 scale, with 20 points per star. The Music AppleScript
workflow sets ratings only when it adds a new local file. It preserves ratings
on an existing library item, and it locates existing imports by persistent ID,
managed marker, or exact file path. A copy of the star count is also embedded in
the M4A as the `CONFIDENCE_STARS` freeform tag. A user can replace a reviewed ID
or change its star count in `input/csv-match-overrides.csv` before syncing.
