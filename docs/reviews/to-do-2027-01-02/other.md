# To do: other

Everything that fits no other file.

3 entries, most urgent first: Rob's "high priority", then the source's
priority 1, 2, 3, then unset. Made on 2027-01-02 from the reviews, audits,
plans and questions that were in `docs/` (see `../README.md`), each checked
against `main` at PR #755.

Each entry:

- **Ids**: every id the item had (`SEC12`, `BUG27`, `M22`, `AR7`, `IS11`,
  `DS3`, `CP-9`, `DUP-3.2`, ...) and where it came from. Code comments and
  commits refer to these ids.
- **Status**: approved by Rob and not done, awaiting Rob's decision (the
  decision and the recommendation), or an open question.
- **Priority**, and what it needs first.
- Then everything needed to do it: what the code does now (`file:line` as
  of 2027-01-02, with the symbol), what to do, the tests, the risk.

No item is implemented without Rob's approval. When one is done, the PR
that does it moves the entry to `../done/` as a short record (what and
which PR), and deletes it here.

### BUG1 (remainder). Add the unidentified metatypes to the baseline

- **Ids:** `BUG1` (assessment bugs), `IS1` (assessment issues); question 40 to Rob
- **Status:** Approved by Rob (2026-12-26) as part of BUG1 ("the missing metatypes added to the baseline once the event names them (pipeline-configs follow-up)"), not done. It needs a production build's events: every metatype has a YUID on databox_dev, so no event there names a missing one.
- **Priority:** BUG1 is high priority
- **Source says it needs:** the next production build with PR #713 on it; a pipeline-configs PR.

PR #713 makes `Cleaner.check_for_metatypes` write the AAT URI as the id of a metatype with no YUID and emit one `event("maps", ..., failure="metatype_unidentified", value=<metatype>)` per metatype per worker. After the next production build, read its `metatype_unidentified` events from the run directory and add those AAT terms to the baseline (pipeline-configs), so that `lux reconcile --baseline` gives them YUIDs and the classification carries a YUID again.

### ASM-6. VIAF's future

- **Ids:** assessment README, "Decisions that assembly raised", row 6 (no item id); blocks `BUG38` (assessment bugs), `M22`, `M32` (assessment structure)
- **Status:** Awaiting Rob's decision: VIAF's future as a source (no assessment item asks it). BUG23, BUG24 (with M23) and BUG47 were decided and merged since (PRs #725, #750); BUG38 (VIAF fetcher timeout and redirect loop, folded into DUP-3.2 (done: #756)), M22 (`ViafMapper.transform` as methods, one `source_links`) and M32 (dead tables in `ViafMapper.__init__`) still wait on it.
- **Priority:** unset
- **Source says it needs:** Rob's answer.

The assessment reported on VIAF but marked every VIAF item as waiting on Rob's decision about that source.

### PC-OPEN. Six pipeline-configs companion PRs are still open

- **Ids:** `PC-OPEN` (PR state on 2027-01-02)
- **Status:** Awaiting Rob's merge: their data-pipeline PRs are all merged.
- **Priority:** unset
- **Source says it needs:** nothing; each is a config change whose code is on main.

| pipeline-configs PR | What | data-pipeline item |
|---|---|---|
| #87 | google_sheets: `maxGrowth` 0.25 | SEC10 |
| #88 | ypm: `trust_place_hierarchy` | BUG5 (#394) |
| #89 | ai_links: `minConfidence` 0.75, `maxGrowth` 0.5 | SEC11 |
| #90 | gbif: `GBIFFetcher`, so descriptions and alternate ids are fetched | BUG35 |
| #91 | activitystreams: no fetch template, no matches sentinel | SEC44 |
| #92 | LC and Wikipedia fetch templates over https | SEC42 |

Check each with `lux config check` after merging.
