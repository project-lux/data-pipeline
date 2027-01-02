# Done: the GitHub issue triage of the 2026-12-25 assessment

Completed items from the GitHub issue triage of the 2026-12-25 assessment: 3 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### IS6. Empty arrays in exported records (#247); IS7. Names losing their classifications (#170)

- **Ids:** `IS6`, `IS7` (assessment issues); `BUG19` (assessment bugs); GitHub issues #247, #170
- **Done:** PR #734 (merged 2027-01-02)
- **Remaining:** closing #247 and #170 (todo-other IS6, with the draft comment for #170).

Removals in the final mapper (losing Sort Name classifications, self-references, the only-parent rule) left `[]` values. #734 adds `drop_empty` to the final mapper, removing keys whose value is an empty list or dict ("the sweep only", as Rob decided at BUG19; names left unclassified are not given a default classification).

#### The same item in assessment 2026-12-25, bugs: BUG19. Empty arrays left in records (#170, #247)

- **Ids:** `BUG19` (assessment bugs), `IS6`, `IS7` (assessment issues)
- **Done:** PR #734 (merged 2027-01-02)

`Cleaner` removed entries but left the keys (`"classified_as": []`, `"part_of": []`). A new `Cleaner.drop_empty`, called last in `transform` before `apply_record_fixes`, deletes any `[]` or `{}` at any depth (also inside lists), never `""`, `0` or `False`. The sweep only: a name left with no classification does not get the alternate-name one.

### IS10. BNE (#187): the silent no-`@graph` return (part)

- **Ids:** `IS10`, `IS10b` (assessment issues); `BUG7` step 2a (assessment bugs); GitHub issue #187
- **Done:** PR #720 (merged 2027-01-02)
- **Remaining:** the count on databox_dev (IS10a = BUG7 step 1), the mapping of the flat/dump form (IS10b = BUG7 step 2) and closing #187: todo-bugs IS10.

`BneMapper.transform` returned None for a record without `@graph` with only a debug line, inside a bare `except:`. #720 makes it an `event("maps", ..., failure="no_graph")` and narrows the except to `(KeyError, IndexError, TypeError)`.

### IS11. `super()` instead of explicit parent calls (#60)

- **Ids:** `IS11`, `IS11a`, `IS11b` (assessment issues); GitHub issue #60
- **Done:** PR #754 (merged 2027-01-02), #755 (merged 2027-01-02)
- **Remaining:** closing #60 (todo-other IS11); `mapcmp2.py` on all sources (IS11a) and `mapcmp2.py` + `loadcmp2.py` for wikidata (IS11b) owed on databox_dev.

About 47 explicit `X.__init__(self, config)`-style parent calls remained, and three Wikidata classes with several bases called each base's `__init__` by name. Rob approved both parts (2027-01-01), `super()` everywhere: #754 replaced the calls to the one direct base (62 calls), #755 (BASE CLASS) gave the component bases a `Component` root with cooperative `__init__`s, so the multiple-inheritance classes use one `super().__init__`.
