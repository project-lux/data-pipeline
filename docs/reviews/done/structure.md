# Done: the structure items of the 2026-12-25 assessment

Completed items from the structure items of the 2026-12-25 assessment: 4 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### M27. `mapper_utils.get_wikidata_qid`

- **Ids:** `M27` (assessment structure), `BUG45` (assessment bugs)
- **Done:** PR #748 (merged 2027-01-02)

A Wikipedia API call with no timeout sat in `process/utils/mapper_utils.py`, the module every mapper imports, for the unconfigured `fast` source only. Approved by Rob 2027-01-01 (move now); it moved unchanged into `sources/fast/mapper.py` (as a module-level function beside the mapper, not a method), to go with `fast` under DUP-2.2.

#### The same item in assessment 2026-12-25, bugs: BUG45. `get_wikidata_qid`: a live API call inside mapping

- **Ids:** `BUG45` (assessment bugs), `M27` (assessment structure)
- **Done:** PR #748 (merged 2027-01-02)

A bare, unpaced `requests.get` to the Wikidata API lived in `process/utils/mapper_utils.py`, used only by the unconfigured `fast` mapper. Rob chose to move it now (2027-01-01): it is in `sources/fast/mapper.py`, unchanged.

### M28. `validate_timespans` warns once per record

- **Ids:** `M28` (assessment structure), `BUG48` (assessment bugs)
- **Done:** PR #751 (merged 2027-01-02)

For a record whose class is not in `time_rectype`, `validate_timespans` logged a WARNING per record (every Set, and VisualItems of unlisted classes, from the four unit mappers). Approved by Rob 2027-01-01; it is now a `dates` event (`problem="no_timespan_paths"`, with the record's type), so the run directory counts them by class and the log stays quiet.

#### The same item in assessment 2026-12-25, bugs: BUG48. `validate_timespans` logs a WARNING per record

- **Ids:** `BUG48` (assessment bugs), `M28` (assessment structure)
- **Done:** PR #751 (merged 2027-01-02)

`validate_timespans` logged a WARNING per record of a class not in `time_rectype`. It is now `event("dates", ..., problem="no_timespan_paths")`, as M28 specified.

### P5. `merge_activity`: the two timespan parses (part)

- **Ids:** `P5` (assessment structure), `BUG25` (assessment bugs)
- **Done:** PR #743 (merged 2027-01-02)
- **Remaining:** `_pick_timespan` as a method and the `re` local renamed: P5 in the structure to-do list.

`merge_activity` parsed `rec`'s and `merge`'s timespans with two copies that differed (a BC date in `merge` never parsed) and set two flags nobody read. BUG25, done before P5 with Rob's agreement, replaced both copies with `RecordMerger._timespan_width` (and `_signed_seconds`), which measures a BC span on either side, so P5's `_span_length` / `strip_bc` half is no longer wanted.

### M17. `WofMapper.transform`: the polygon reduction as a method (part)

- **Ids:** `M17` (assessment structure), `BUG21`, `BUG43` (assessment bugs)
- **Done:** PR #742 (merged 2027-01-02), #747 (merged 2027-01-02)
- **Remaining:** `add_names`, `add_concordances`, `add_parent`, `bounding_box`, `representative_point`, `box_polygon`: M17 in the structure to-do list.

The 50-line block in `transform` that rounded and reduced a polygon is now `WofMapper.simplify_ring(ring)` (BUG21 kept real multipolygons and moved the ring handling into the method; BUG43 added the repeated-point removal inside it), which is what M17's `polygon(coords)` was to be.
