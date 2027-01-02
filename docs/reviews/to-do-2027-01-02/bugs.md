# To do: bugs

Wrong behaviour, crashes and wrong output.

23 entries, most urgent first: Rob's "high priority", then the source's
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

### BUG3 (follow-up). ROR equivalents: the links lost and which ids to take

- **Ids:** `BUG3` (assessment bugs; follow-up of the merged fix, PR #717; questions 52 and 55 to Rob)
- **Status:** Awaiting Rob's decision. #717 merged with question 55 unanswered: 278 ROR records are without a Wikidata link until the reconciler change (option (b)) is decided.
- **Priority:** unset (BUG3 itself was high priority)
- **Source says it needs:** option (b) is a reconcile logic change, its own PR; a `lux reconcile --source ror --no-finish` assertion diff on databox_dev shows the real effect.

From the databox_dev reconcile runs of 2026-12-26 (question 55): #717 (BUG3) loses 278 correct ROR-to-Wikidata links. The record now carries an equivalent the collector drops: an ISNI URI, or a stale ROR-given Q-id. After collecting it has fewer equivalents than before, so `Reconciler`'s `nleq == leq` test skips name matching, which on main found Wikidata's own confirmed item. Gains: 4,818 pairs (1,323 confirmed). Options: (a) leave as merged; (b) in its own PR, make the reconciler count only equivalents the collector keeps (a reconcile logic change: recommended); (c) emit only the Wikidata id, no ISNI (cuts some losses, not the stale Q-id ones). Details are in #717's body.

Which ids become equivalents (question 52): ROR's `all` lists hold several ids: 390 ROR records carry 2+ Wikidata ids, 150 carry 2+ ISNIs; 148 Wikidata ids and 175 ISNIs sit on more than one ROR record; for 1,427 records ROR's Wikidata id is not the item whose P6782 cites that ROR id. The fix takes the `preferred` value, or `all` only when it has one value (conservative). Widen to every value? Recommend keep conservative. Also: 215 ROR records lose the Wikidata recommendation they got through `ror:` (the ISNI points elsewhere), 153 gain one. A reconcile assertion diff would show the real effect.

### BUG7. BNE: dump records without `@graph` map to nothing (#187): the count and the dump form

- **Ids:** `BUG7` (assessment bugs), `IS10a`, `IS10b` (assessment issues)
- **Status:** Approved by Rob (2026-12-26), **low priority**, as recommended: run the count, then map the dump form. Step 2a (the `no_graph` event) is done (PR #720); step 1 and step 2b are not. Open question to Rob (question 34): the count needs BNE data, but databox_dev's BNE caches are empty and bne.es answers 403 to us: production datacache counts, or the BNE zips downloaded by Rob?
- **Priority:** 1 in the source; Rob: low priority
- **Source says it needs:** step 1 first (databox_dev or production, no code); step 2b only if dump records lack `@graph`, and not started until Rob has seen the count. BUG6 (merged) goes first so new records arrive without closeMatch.

**Now.** `sources/bne/mapper.py:97-104`, `BneMapper.transform`: a record without `record['data']['@graph'][0]` emits `event("maps", ..., failure="no_graph")` and returns None (step 2a, PR #720).

`BneLoader.extract_identifier` (`sources/bne/loader.py:11`) keys a dump record by its top-level `id`, `@id` or `idBNE`. pipeline-configs `bne.json` loads four zips (`entidad`, `geografico`, `persona`, `materia`).

**Problem.** A record keyed by a top-level `id` has, by that shape, no `@graph`: it maps to None. If the dump records are of that shape, the four zips are loaded and almost nothing of BNE is built except records fetched one by one as `.jsonld`. The subject (materia) file is a flat dict per the issue's sample and certainly has no `@graph`; nothing in the mapper reads its fields (`idBNE`, `encabezamiento_materia`). SUSPECTED: not only the subject file but every dump-loaded BNE record maps to nothing.

**Proposed.** Two steps. (1) A count on databox_dev, no code: BNE datacache records with and without `@graph`; the top-level keys of five without; the recordcache size against the datacache size; `closeMatch`/`seeAlso`/`P5024` counts; records by `@type`. (2) By what it shows: if dump records lack `@graph`, `transform` maps the dump form, and the materia form gets its own `handle_` method (label from `encabezamiento_materia`, alternates and equivalents from the fields the count shows). The second part is written as its own PR from the five records.

**Benefit.** Either BNE is shown to map, or it starts to.

**Risk: M.** Mapping: possibly a large number of new BNE records, with their equivalents, into reconcile.

**Decision.** Rob chose: run the count, then map the dump form (the alternative was to make BNE a fetched-only source and remove the zips from `bne.json`).

**Step 1: the count (databox_dev, no code).** From the bne datacache and recordcache: records in each; datacache records whose `data` has `@graph`, and without; the top-level keys of five without; records by `@type` or `inScheme`; records with `closeMatch`, `seeAlso`, `P5024`; whether a subject (materia) record exists and what `lux show bne:<id>` gives for it.

**Step 2b (only if dump records lack `@graph`).** Specified from the five records the count returns: `transform` reads `record["data"]` when there is no `@graph`; a `handle_` method for the subject form (label from `encabezamiento_materia`, alternates from the rejected-term field, equivalents from the other-identifiers field, as the count shows them); one test per zip's record shape. Not started until Rob has seen the count.

**Docs.** Comment on #187 with the count.

**Not verifiable locally.** Step 1 entirely; for 2b, the recordcache size after a remap and the mapping comparison (`~/lux/restore-test/mapcmp2.py` for bne, `main` against the branch).

**Size.** 2b: about 60 lines + tests.

### IS16. Set data on works (#250): ask Rob

- **Ids:** `IS16` (assessment issues); GitHub issue #250
- **Status:** Awaiting Rob's answer: which property of the object carried the set's data, and where it was seen (the merged record via `lux show` on the build server, or only MarkLogic's indexed form). If only MarkLogic: close (that export is being dropped).
- **Priority:** 1 once known (the issue is labelled Critical)
- **Source says it needs:** Rob's answer; then a bug item with that record as its test.

**Now.** The issue is one URL
(`.../data/object/e18ea633-0a82-4ccc-bdbd-ece21ef36a9a`), the label
Critical and no description. "Transclusion" is not a concept in the
pipeline (per the report: no match for `transclu` in the package).
Candidates the report read: the library mapper's `member_of` handling, the
final mapper's de-duplication of `member_of` and removal of
self-references (`sources/lux/final/mapper.py:901-910`, read), and the
MarkLogic mapper, the only place that copies data between records.

**Problem.** Without the property that was wrong, nothing can be specified
or tested. The issue is seven months old and marked Critical.

**Proposed.** Nothing until Rob says which property of that object carried
the set's data, and whether it is in the merged record (`lux show` on the
build server) or only in MarkLogic's indexed form. If only MarkLogic: close,
since that export is being dropped. If in the merged record: a bug item
with that record as its test.

**Benefit.** A Critical issue either specified or closed.

**Risk:** unknown.

**Decision.** Rob: the field, and where it was seen.

### IS9. Ghost records (#162): close as superseded; collector date refusals as cluster constraints

- **Ids:** `IS9`, `IS9b` (assessment issues); `BUG27` (assessment bugs); GitHub issue #162
- **Status:** IS9b = BUG27: Approved by Rob (2026-12-26, at BUG27): "different-from for 10+ years apart (count reported in the PR)"; not implemented (the handover of 2026-12-26 lists "BUG27 step 1" as still to do, after #744, which is merged). Closing #162 and opening the new focused issue: Awaiting Rob's decision (recommended: close with the draft comment once the new issue exists).
- **Priority:** 2 (issues fragment); BUG27 is priority 3 in the bugs fragment
- **Source says it needs:** #744 (SEC43a, merged); the new issue opened before #162 is closed; the count of refused pairs that share a YUID first (BUG27 step 1), reported in the PR; measured with `day8.sh`.

**The remaining finding (IS9b) is a duplicate of BUG27 (bugs fragment); not
implemented separately.** BUG27 (priority 3 there) has the two steps: the
count of refused pairs that share a YUID, then, if Rob wants it, refusals
as different-from assertions. This item recommends "yes for dates, after
the measurement"; BUG27 gives no recommendation before the count. Closing
#162 and opening the new issue stay decisions here.

**Now.** The mechanism the issue was filed against (YUIDs minted during
reconciliation) is gone: identify is a pass over the reconcile assertions
(`process/identity_resolver.py`, module docstring per the report), a YUID no
cluster takes is marked missing and expires, and a merged record's members
are its idmap cluster. What remains is the collector's date rule,
`Collector.test_dates` (`process/collector.py:21-36`, read:
`if abs(ry - xy) > 10: ... return False`), used by `should_process_record`:
a refusal there removes the external URI from that one record's equivalents.

**Problem.** A refusal is per record, not a constraint on the cluster. If
the refused record and the refusing record are both linked by a third
member, identify still joins all three: `_constrained_union`
(`identity_resolver.py:405`) refuses only different-from pairs, which come
from the pairs store alone (`load_diff_pairs`, `:353`; both per the report,
read by signature only). So the ten-year rule that split the YCBA agents in
the issue can be bypassed.

**Proposed.** Close #162 as superseded and open one focused issue. If Rob
wants the refusal to hold: `should_process_record`'s refusals are written as
different-from assertions beside the sameAs ones, and `load_diff_pairs`
unions them with the pairs store's. Since #699 the assertion log is
`AssertionLog`; the method belongs there. The ten years could become a
setting (`reconcile_date_tolerance_years`, optional, default 10).

**Benefit.** A date conflict blocks the merge whichever route joins the
records.

**Risk: M.** Identify output changes on purpose: fewer unions. A wrong date
on one source's record would then split a true cluster where today a third
member repairs it. Measured by identify on fixed assertion files
(`day8.sh`): conflict events and cluster counts compared.

**Decision.** (1) Close #162 with the comment. (2) Should a collector
refusal be a cluster constraint (recommended: yes for dates, after the
measurement), or stay advisory?

**Task IS9b. Collector refusals as different-from constraints (#162's finding) (fix)**

**Duplicate of BUG27: do BUG27's task, not this one.**

**After.** #162 closed, the new issue opened. Waits on IS9. Also in the
bugs fragment.

**Files and symbols.** `process/collector.py`: `should_process_record`,
`test_dates`; `process/identity_resolver.py`: `AssertionLog` (since #699),
`load_diff_pairs`, `_constrained_union`.

**Confirm first.** Read `AssertionLog` on current main (it moved in #699);
`grep -n 'def load_diff_pairs' -A40` to see what it reads.

**Steps.** Tests first (`tests/test_identity.py`): A refuses B by dates, C
links both: A and B end in different clusters. Then: the refusal written as
a different-from assertion; `load_diff_pairs` reads them with the pairs
store's. Optional setting `reconcile_date_tolerance_years` (default 10).

**Must stay identical.** Assertion files' sameAs lines. Changes on purpose:
identify's unions; measured with `day8.sh` (cluster counts, conflict
events).

**Docs.** `docs/modules.md`: collector, identity resolver.

**Not verifiable locally.** The size of the effect.

**Size.** About 50 lines and tests.

**Draft closing comment (not posted; precondition inside): #162 Ghost records — close**

> *Precondition: Rob approves IS9 and the new issue is opened; put its number in place of `#NEW`.*
>
> The in-flight YUID minting this was filed against is gone. Identify is now a deterministic pass over the reconcile assertions (`process/identity_resolver.py`); a YUID that no cluster takes is marked missing and later expires; and a merged record's members are exactly its idmap cluster, so a source's data cannot reach a record that does not list it. The ten-year birth/death rule that separated the YCBA agents is still in the collector (`process/collector.py`, `test_dates`), and a refusal there applies to one record only: two records can still be joined through a third member. That remaining question is #NEW.

### SEC44. The `activitystreams` source needs no fetch template or sentinels

- **Ids:** `SEC44` (assessment security; finding SC-9)
- **Status:** Approved by Rob as a bug (2026-12-26): "not a description, a fix. Whatever in the code makes a source need a `fetch` template (and the sentinel `namespace`/`matches`) when it has nothing to fetch is the bug: remove that requirement, then drop the bare `"fetch": "{identifier}"` and the sentinel values from pipeline-configs `activitystreams.json` (companion PR). What forces them is found first." Investigated 2026-12-26: nothing in the code needs `fetch` or `matches` (data-pipeline: no change), so pipeline-configs #91 (open) removes both. The `namespace` sentinel: awaiting Rob's decision (below).
- **Priority:** 3
- **Source says it needs:** pipeline-configs #91 merged; Rob's answer on the namespace.

Finding SC-9 (L).

**Now.** pipeline-configs `subs/sources_cache/activitystreams.json`:
`"fetch": "{identifier}"`, `"namespace":
"this-does-not-match-anything-and-needs-to-be-here"`, `"matches": ["does-not-match-anything-but-needs-to-be-here"]`. `Fetcher.make_fetch_uri`
(`process/base/fetcher.py:32`) returns `self.fetch_uri.format(identifier=identifier)`,
so this fetcher GETs any string it is given.

**Problem.** It reads as an open fetcher. It is not reachable from a
record: `split_uri` never matches the sentinel namespace, so only `lux
refetch --source activitystreams` uses it, on the page URLs the harvester
stored. The source is only the datacache the harvesters' activity stream pages are kept in (`activitystreams_cache_source`).

**Found (pipeline-configs #91).** The harvesters read the pages through the datacache, not the source's fetcher; the `fetcher` component is made only when a source has `fetch` (`config_schema.py:144`, `needs="fetch"`); a source with no `matches` is in no match index; `lux config check` is clean without them. Without a fetcher, `lux refetch --source activitystreams` says the source has nothing to refetch with.

**Left: the namespace sentinel.** `namespace` is required and used as a key prefix everywhere (every external source's namespace is an idmap prefix and a URI namespace to several components); an empty one would match every URI and mangle keys. (a) Keep the sentinel namespace, or (b) make the activitystreams page cache a record type that is not a source (a new abstraction). Recommend (a) for now.

**Must stay identical.** The harvester's use of the page cache (it does not
go through the source's fetcher: `grep -n "page_cache"
lux_pipeline/process/base/harvester.py`).

### BUG27. A collector date refusal does not constrain the cluster (#162's remainder)

- **Ids:** `BUG27` (assessment bugs), `IS9b` (assessment issues)
- **Status:** Approved by Rob (2026-12-26), not implemented: step 2 chosen: a collector date refusal (dates 10+ years apart) becomes a **different-from assertion** for the two URIs, with `reconcile_date_tolerance_years` (default 10) as the optional key; step 1's event and count made in the same PR, and the count of clusters that split reported in the PR body before merge (risk H: identify output). Since then the count was made on databox_dev (2026-12-26, throwaway code, not merged; question 58 to Rob) and recommends **not** doing step 2 as approved: awaiting Rob's decision on that recommendation.
- **Priority:** 3
- **Source says it needs:** #699 and #744 (SEC43a) on main (both are); step 2 adds one optional config key, catalogued in `config_schema.py`.

**Now.** `process/collector.py:21-60`: `test_dates` (`:21-37`) and `should_process_record` (`:39`) refuse an external record as an equivalent of an internal one when their birth, death or formation years are more than ten apart (`:31`). identify refuses a union only for a pair in the pairs store's `diffs` (`process/identity_resolver.py`, `load_diff_pairs` `:353`, `_constrained_union` `:405`).

**Problem.** When both records also name a third (the same ULAN), they are joined through it. The rule written to keep two people apart does not.

**Proposed.** Step 1, no behaviour change: an `event` per refusal, one reconcile run, and a count of refused pairs that share a YUID. Step 2, if Rob wants it: a refusal becomes a different-from assertion (`AssertionLog.write_different`, a new method on `AssertionLog` at `process/identity_resolver.py:169`; a file named through `WorkFiles`; `IdentityResolver.load_diff_pairs` reading it), and the ten years an optional key `reconcile_date_tolerance_years`.

**Benefit.** The count says whether the rule matters; step 2 makes a refusal mean what it says.

**Risk: L** for step 1. **H** for step 2: identify output, clusters split; a wrong date in one source splits a correct cluster.

**The count (databox_dev, 2026-12-26).** 61,542 distinct pairs refused for years more than 10 apart (42,499 Person, 19,043 Group). **58,077 of them (94%) share a YUID in the last build anyway**, 1,560 have different YUIDs, and 1,905 have a side not in the idmap. So a different-from assertion would split clusters on the scale of 58k. Gaps: 11-15 years 9,957; 16-25 years 12,474; 26-100 years 23,266; over 100 years 15,845 (date errors such as `0137` for 1375). Main sources: DNB-Wikidata 16k, ULAN-Wikidata 8.5k, BnF-Wikidata 6.8k, ROR-Wikidata 3.9k (Groups' founding dates). Recommendation: do not do step 2 as approved. Instead: step 1's event only, then decide from a sample, e.g. Person only, gap over 25 years, never ROR.

**Related finding, not yet proposed (question 59 to Rob).** `Collector.test_dates` returns False when either `begin_of_the_begin` is empty (`:22-23`). 47,613 pairs are refused this way, and 47,552 of them share a YUID anyway. 34,811 of them are a ULAN record refused against its own URI (a birth timespan with no begin), so the crawl from that record's own equivalents never runs. Recommended: an empty date cannot be compared, so accept the pair (return True). A reconcile behaviour change; needs Rob's approval; measure with a ULAN reconcile.

**Steps (step 1).**
1. Test (`tests/test_collector_refusal.py`, or in `tests/test_collector.py`, which SEC43a added): a Person pair with births 1800 and 1850: refused as today, and one event with `failure="date_refusal"`, the internal record's URI and the external one's; a pair within ten years: accepted, no event.
2. Emit the event at the call site (`:179`) when `okay` is False.

**Step 2.** `AssertionLog.write_different(a, b, asserter)`, a file named through `WorkFiles`, `IdentityResolver.load_diff_pairs` reading it, the key `reconcile_date_tolerance_years` in `config_schema.py`; tests in `tests/test_identity.py`; measured by `day8.sh`'s identify comparison.

**Must stay identical.** (Step 1) Assertion files: `lux reconcile --source ycba --no-finish` before and after, within the known noise.

**Docs.** None for step 1.

**Not verifiable locally.** One full reconcile on databox_dev; a script over its events that looks each refused pair up in the idmap and counts those sharing a YUID. That count goes to Rob.

**Size.** Step 1: 5 lines + test.

### BUG54. The nine "merge by id" copies disagree on a member with no id

- **Ids:** `BUG54` (assessment bugs); related `P4`, `P4b`, `P0b` (assessment structure)
- **Status:** Not yet proposed as a change. Recommended "don't" now: approve the count as a step after P4b and P0b (neither is on main), and decide the rule from it.
- **Priority:** 3
- **Source says it needs:** P0b (the merge comparison, `mergecmp.py`) and P4b (the nine copies as calls of one `RecordMerger._merge_by_id`) merged, then the count, then Rob's rule.

**Now.** `process/merger.py` (`RecordMerger`): the block "append `merge[prop]`'s members that `rec[prop]` does not have, by id" is written nine times with seven different guards. The table is in the structure fragment's P4. In short: a new member with no `id` is skipped in six copies and raises in one (`merge_set`, `:816-829`, `i["id"]`); a member whose `id` is `""` or None is taken by `"id" in i` (`merge_humanmadeobject`, `merge_linguisticobject`, `merge_activity`, `merge_common`) and skipped by `i.get("id")` (`merge_type`, `merge_actor`); `merge_type` and `merge_place` add the record's own id to the "have" set and the others do not.

**Problem.** The same malformed member is kept, dropped or fatal by the property it is under. A `Set` whose `about` has a member with no id fails the merge of that record. Nobody has said which guard is intended.

**Proposed.** Not yet. P4b turns the nine copies into nine calls of one method with the variant as arguments, byte-identical. After it and P0b: count, over the merge comparison's sample, the records each variant decides differently from one chosen rule ("a member is taken when it has a truthy `id` that is neither the record's own nor already present"). Then one PR that changes the arguments at the call sites the count shows matter.

**Benefit.** One rule for a member with no id; no merge failure from a `Set`'s `about`.

**Risk: H.** Merge output, every class. Measured with the merge comparison (P0b). Not started before P4b.

**Decision.** Recommend **don't** now: approve the count as a step after P4b and P0b, and decide the rule from it. If the count is zero for every variant, close this with a comment in `_merge_by_id`'s docstring.

**Steps.**
1. The count, no merged code: a branch that sets every call site to one rule (a member is taken when it has a truthy `id` that is not the record's own and is not present), run through `mergecmp.py` against `main`. Report the records that differ, by class and property, with five examples of each.
2. If Rob then approves a rule: tests first in `tests/test_merge_golden.py` (P0a), one cluster per variant that changes, expected files updated by hand; then the arguments at the call sites the count showed.

**Confirm first.** P4b's docstring table matches the table in the structure fragment's P4.

**Must stay identical.** Every record with no id-less, empty-id or self-referring member under these properties.

**Docs.** `docs/modules.md`: "`process/merger.py`", the rule.

**Not verifiable locally.** The count and the comparison (`mergecmp.py`).

**Size.** Half a day for the count; the fix is nine argument lists.

### M24. The Cleaner's Commons licences through the wikimedia acquirer

- **Ids:** `M24` (assessment structure)
- **Status:** Awaiting Rob's decision: whether wikimedia records should go through `post_mapping` like every other source's (an output change). Recommended: yes.
- **Priority:** 3
- **Source says it needs:** After P0b working, and after M37 (which rewrites the same constructor line). If the bugs section takes it, it is dropped here.

**Now.** `sources/lux/final/mapper.py:60-86`, `get_commons_license`: for
an image file name it looks in the wikimedia recordcache; else the
datacache; else calls the wikimedia fetcher (disabled in the live
configuration) and writes the datacache; then calls the wikimedia mapper's
`transform` and writes the recordcache (a `{"data": {}}` row for a record
that does not map); then reidentifies the result, every time. This is
`Acquirer.acquire(identifier, store=True)` (`process/base/acquirer.py:130`)
written by hand, inside merge, without `post_mapping`, with every merge
worker writing another source's two caches.

**Problem.** The merge phase writes caches that belong to reconcile; the
wikimedia records it writes skip `fix_links`, judgments, rules and record
fixes; the logic exists twice.

**Proposed.** `self.wikimedia["acquirer"].acquire(fn)` and then the
reidentify. The tombstone row goes (an image that does not map is tried
again, which with the fetcher off is one datacache miss).

**Benefit.** One way to get a record; wikimedia records treated like every
other source's.

**Risk: M. Output changes.** `post_mapping` would now apply to wikimedia
records, so a `representation`'s licence statement can differ where a
judgment, rule or fix matches one. Measured with P0b, restricted to
`representation`. Merge still writes the wikimedia caches (through the
acquirer); stopping that is a larger change (map Commons images in
reconcile) and is not proposed.

**Decision.** Whether wikimedia records should go through `post_mapping`
like every other source's. Recommended yes. This item is a **fix** and is
listed here only because the finding was in the structure review; if the
bugs section takes it, it is dropped here.

#### Task M24. Commons licences through the wikimedia acquirer (a fix)

**After.** P0b working. Rob's answer.

**Files and symbols.** `sources/lux/final/mapper.py`:
`get_commons_license`, `process_images`. `process/base/acquirer.py`:
`acquire`. `tests/test_final_images.py`.

**Confirm first.** Read `get_commons_license` against `acquire`: list
every difference (expected: `post_mapping`; the tombstone; the
reidentify). `grep -rn '"data": {}' lux_pipeline/sources/lux/final`: the
tombstone and who reads it.

**Steps.** Tests on `main` for: recordcache hit; datacache hit; neither
(fetcher disabled). Replace the body with the acquirer call and the
reidentify; update the tests to the new behaviour, saying in the PR which
assertions changed.

**Must stay identical.** Every merged record outside `representation`. This
is a fix: the next paragraph says what changes.

**What changes, and how it is measured.** `representation` entries whose
wikimedia record a judgment, rule or fix matches; no tombstone rows
written. `mergecmp.py`: every differing file is listed in the PR with the
property that differs; all must be under `representation`.

**Docs.** The "`sources/lux/final/mapper.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Half a day.

### IS10. BNE (#187): are the dump's records (subjects at least) mapped? The count, then the mapping

- **Ids:** `IS10`, `IS10a`, `IS10b` (assessment issues); `BUG7` (assessment bugs); GitHub issue #187
- **Status:** BUG7: Approved by Rob (2026-12-26), **low priority**, as recommended: run the count, then map the dump form. Step 2a (the event) was done in PR #720; the count (IS10a = BUG7 step 1) and the mapping (IS10b = BUG7 step 2) are not implemented. Closing #187: after the count (draft comment below, not posted).
- **Priority:** 3 (issues fragment); BUG7 is priority 1 in the bugs fragment, made low priority by Rob
- **Source says it needs:** The count on databox_dev first (IS10a, no PR); IS10b only if it shows the records are not mapped.

Since written: PR #720 (merged 2027-01-02, "BUG7 step 2a") made the silent return an `event("maps", ..., failure="no_graph")` and narrowed the bare `except:` to `except (KeyError, IndexError, TypeError):`. The code block below is the form before #720.

**The check (IS10a) and the mapping (IS10b) are duplicates of BUG7 (bugs
fragment); not implemented separately.** BUG7 (priority 1 there, SUSPECTED)
is wider: it suspects that every dump-loaded BNE record, not only the
subjects, lacks `@graph` and maps to nothing. Its step 1 is the count this
item's check asks for. Closing #187 stays a decision here, after that
count.

**Now.** The issue's three tasks are done: `bne.json` names the four
datos.gob zips and `BneLoader` keys them (per the report; the record exists,
read by listing). `BneMapper.transform` (`sources/bne/mapper.py:96-104` now; as it was when
read, before #720):

```python
try:
    rec = record['data']['@graph'][0]
except:
    logger.debug(f"BNE record {record['identifier']} doesn't have @graph")
    return None
```

**Problem.** SUSPECTED: the subject (materia) records in the issue's sample
are flat dicts with no `@graph`, so they are loaded and never mapped, with
only a debug line. Not confirmed: nobody opened the zip.

**Proposed.** One check on databox_dev: `lux show bne:<a materia idBNE>`
after a load. If it maps to nothing: a path in `BneMapper.transform` for the
flat form (label from `encabezamiento_materia`, alternates from
`termino_materia_no_aceptado`, equivalents from
`otros_codigos_identificacion`), with a test from the issue's sample, and the
bare `except:` narrowed. If it maps: nothing.

**Benefit.** BNE subjects usable, or the issue closed with certainty.

**Risk: L.** BNE subject records only (map onward).

**Decision.** Close #187 after the check; if the check fails, the mapper
path is BUG7 in the bugs fragment.

**Task IS10a. Are BNE subjects mapped? (#187) (a check, no PR)**

**Duplicate of BUG7's step 1 (the count): run that, once.**

On databox_dev: find one identifier from the `materia` zip in
`bne_data_cache`, `lux show bne:<id>`. Report whether a record is mapped and
the shape of the raw record (has `@graph` or not).

**Task IS10b. Map BNE's flat subject records (only if IS10a says they are not)**

**Duplicate of BUG7's step 2: do BUG7's task, not this one.**

**After.** IS10a. Also in the bugs fragment.

**Files and symbols.** `sources/bne/mapper.py`: `BneMapper.transform`.

**Confirm first.** `grep -n "@graph" lux_pipeline/sources/bne/mapper.py`.

**Steps.** Test first from the issue's sample subject record. A path for
records without `@graph`: label from `encabezamiento_materia`, alternates
from `termino_materia_no_aceptado` (split on `//`), equivalents from
`otros_codigos_identificacion` (split on `**` and `: `). (The `except:` is already `except (KeyError, IndexError, TypeError):`,
since #720.)

**Must stay identical.** Every BNE record with `@graph`: `mapcmp2.py` on
the bne sample.

**Docs.** `docs/modules.md` `sources/bne/`.

**Not verifiable locally.** The `mapcmp2.py` run for bne; the recordcache
size after a remap.

**Size.** About 40 lines and a test.

**Draft closing comment (not posted; precondition inside): #187 [Dataset]: BNE Source Needs Refactored — close**

> *Precondition: the check in IS10a. Use the first paragraph alone if subjects map; add the second if they do not, with the new issue's number.*
>
> The three tasks are done: `bne.json` names the four datos.gob zips as `input_files`, `BneLoader` keys their records, and `BneMapper` maps the JSON-LD records.
>
> The subject (materia) file is loaded, but its records are flat and have no `@graph`, which `BneMapper.transform` requires, so they are not mapped. That is #NEW.

### BUG21 (follow-up). WoF multipolygons: a size cap and validity repair

- **Ids:** `BUG21` (assessment bugs; follow-up of the merged fix, PR #742; questions 31 and 47 to Rob)
- **Status:** Awaiting Rob's decision. Recommended when #742 was made: merge as is (done) and follow up with a point cap and repair (`make_valid`).
- **Priority:** unset
- **Source says it needs:** nothing merged first; measured with the wof mapping comparison.

From the PR (question 31): after #742 the largest `defined_by` values are 774 KB (Russia), 724 KB, 452 KB; 34 are over 100 KB (main's largest before was 12 KB); 362 of 1,010 MULTIPOLYGONs fail shapely validity (mostly from the existing simplification in `WofMapper.simplify_ring`). Proposed follow-up: a cap on points per multipolygon and a repair (`shapely.make_valid`). Holed polygons keep only the outer ring. Not verified: that the QLever mapper (`sources/lux/qlever/mapper.py`) and the frontend's map accept `MULTIPOLYGON`.

Also (question 47): the MarkLogic mapper indexes only POINT and POLYGON, so the 1,010 places that became multipolygons lose their MarkLogic geometry index (they had a box). Recommended: accept, since MarkLogic is being dropped.

### BCR-1. Reference discovery in generations (breadth first, with a barrier)

- **Ids:** `BCR-1` (outstanding), `DET-1` (outstanding), `CHG-8.1` (changes-report.md §8, first bullet; removed)
- **Status:** Waiting on a measurement: step 1's stub-queue test (needs nothing) and two comparable databox_dev runs' `w*.distance` files diffed. If order still changes the result, Rob decides on generations (a change to reconcile's reference loop). DET-1 was not approved ("best done inside the task manager"); the assessment's AR16 (`AbstractReferenceQueue`) is recommended "not now". If the measurement shows no order dependence, close it and say why in `docs/modules.md` (reference manager) and `docs/codebase.md` "Determinism", which cites this entry.
- **Priority:** unset
- **Source says it needs:** step 1's test needs nothing; the rest needs Rob and a build server.

- **From:** build-comparison-report.md "What remains" 1; changes-report.md §8
  first bullet (CHG-8.1 is this entry). `docs/determinism-audit.md:108-109`
  says the same.
- **Same work as:** DET-1 (the same question, found by two documents). Do them as one: this entry's step 1 test and DET-1's comparison of the `w*.distance` files, then one decision.
- **Kind:** decision (then feature)
- **Status on 2026-12-25:** partly done, and the reason given for it may be gone.
  The reports' worry was that a reference found at `max_distance + 1` under
  one order and `max_distance` under another flips in and out between
  builds. Since then: distances are minimised atomically
  (`ReferenceMap.merge_refs`); a reference already done that is found again
  nearer is taken out of `done_refs` and queued again
  (`process/reference_manager.py:425-466`, counted as `requeued_shorter`);
  claims are nearest first through the `(dist, uri)` index (#544) and are
  no longer handed out twice (#545). So every reference should end at its
  true shortest distance whatever the order, at the cost of doing some
  twice (production, 2026-12-19, before #545: 9,990,988 processed for
  6,783,857 distinct). UNVERIFIED: no test or build comparison shows the
  set of references within `max_distance` is the same for two orders.
- **Now:** one shared queue (`all_refs`), claimed in batches of up to 50 by
  every worker at once (`ReferenceManager.pop_ref`,
  `process/reference_manager.py:331`), ended by an idle timeout
  (`_wait_for_refs`, `:302`).
- **To do:** (1) settle whether order can still change the result: a test
  with a stub queue that drains the same small graph in several orders
  (including a chain that reaches a node at `max_distance + 1` first and
  `max_distance` later) and asserts the same done set and distances;
  and on a build server, `reference_uris.txt` sorted from two builds of the
  same data. (2) If it cannot, the only case left for generations is cost
  (the repeats, and the idle timeout at the end): read `requeued_shorter`
  from a build after #545 before deciding. (3) If it is wanted: process all
  references at distance N, wait for every worker, then N+1, each
  generation partitioned by `hash(uri) % workers`; this replaces the claim
  queue and `_wait_for_refs`, so it is a change to `ReferenceManager` and
  `ReferenceMap` and to reconcile's references loop, which CLAUDE.md says is
  not edited without that being the change. Ask Rob first.
- **Size:** the test: half a day. Generations: a week.

**As recorded under `DET-1` (Reference pop order: a per-generation barrier for the distance frontier):**

- **From:** `docs/determinism-audit.md` "Still open", first bullet
- **Now:** the residual risk as the audit states it: "a concept discovered at distance `max_distance+1` in one exploration order and `max_distance` in another can still differ between builds in pathological graphs". Because a shorter distance re-queues a done reference, the case left is narrower than when written: a reference dropped beyond `max_distance` is dropped again only if no shorter path is ever found, which does not depend on order. Whether any order dependence remains has not been shown.
- **To do:** measure before building anything. Each reconcile worker writes the references it dropped beyond `max_distance` to `w<n>.distance` (`progress.py:540-543`; PR #396). On databox_dev, take two builds of the same inputs (or two `lux reconcile` runs with different `--max-workers`), union and sort each run's `w*.distance`, and diff; also diff the sets of recordcache keys. If identical: close this, and say in `docs/modules.md` (reference manager section) why order does not matter. If not: specify the barrier (the reference phase of `ReconcileManager` processes all of distance d before claiming d+1: a condition in `_claim_from` on `dist <= current generation` plus a driver-side advance when the generation drains), which changes reconcile's reference loop and so needs Rob's approval as a behaviour change. The assessment's AR16 (`AbstractReferenceQueue`, "not now") is where a queue interface would be declared.

### DEV-20. VIAF is configured in pipeline-configs though it is off on purpose, and a never-loaded source blocks the build

- **Ids:** `DEV-20` (outstanding), `DEV-7` (outstanding)
- **Status:** Awaiting Rob's VIAF decision: confirm `"disabled": true` in pipeline-configs `viaf.json` (VIAF has been left out of builds on purpose for months). The same answer settles DUP-1.3's VIAF part, DUP-4.2's VIAF half and TODO-16, and the assessment's BUG38, M22 and M32 wait on it. Then the build server for the check.
- **Priority:** unset
- **Source says it needs:** Rob's confirmation; the build server for the check.

- **From:** devbox-install-2026-12-14.md, summary #20 (and #7).
- **Kind:** decision, then a pipeline-configs edit
- **Status on 2026-12-25:** not started. On databox_dev viaf is disabled by a local
  override.
- **Now:** pipeline-configs `viaf.json` has no `"disabled"` and declares
  `"indexes": {"reconcile_id": {}}`, load-fed; its download answers 403;
  with no rows `viaf.reconcile_id` is a blocker (DEV-19's code) and the
  build's artifacts phase fails on any machine that has not disabled it.
  VIAF has been left out of builds on purpose for months (it brought in
  many errors; `docs/wikidata-ids.md` says "no longer a source").
- **To do:** set `"disabled": true` in pipeline-configs `viaf.json` with a
  `note` saying why (a companion PR, `lux config check`), and remove the
  local overrides on the machines that have one. Check first how the build
  server leaves VIAF out today (`lux config show viaf --effective` there),
  and that `record_fixes` rows naming VIAF are only warned about (30 were
  left out on databox_dev).
- **Size:** small.

- **Since 2026-12-25:** #725 (the assessment's BUG24) makes the VIAF load refuse without the Wikidata datacache; it does not change whether VIAF is configured.

**As recorded under `DEV-7` (VIAF's download answers 403):**

- **From:** devbox-install-2026-12-14.md, summary #7.
- **Now / To do / Needs / Size:** DEV-20.

### TODO-12. French (any non-English) Wikipedia links are canonicalized to en.wikipedia

- **Ids:** `TODO-12` (outstanding)
- **Status:** Awaiting Rob's decision: drop non-English Wikipedia links, or keep them as their own URIs. Then databox_dev for the count.
- **Priority:** unset
- **Source says it needs:** Rob's decision (drop or keep other languages); databox_dev for the count. (Seen in passing: that record's `mapperClass` is `sources.wikipedia.mapper.WpMapper`, without the `lux_pipeline.` prefix; not checked whether the loader of class paths adds it.)

- **From:** `docs/to-do.txt` E.12
- **Kind:** fix
- **Status on 2026-12-25:** not started
- **Now:** pipeline-configs `subs/sources_cache/wikipedia.json`: `"namespace": "https://en.wikipedia.org/wiki/"`, `"matches": ["wikipedia.org/wiki/"]`. `config.py:24` `MATCH_PREFIX` allows any subdomains before a match, so `Config.split_uri("https://fr.wikipedia.org/wiki/X")` matches the wikipedia source and `_canonicalize` (`config.py:725-735`) returns `f"{source['namespace']}{identifier}"` = `https://en.wikipedia.org/wiki/X`: a different article, or none. The `bnf_links` record's note already works around it ("Not ... the French Wikipedia (canonicalize makes it en.wikipedia)").
- **To do:**
  1. Test first (`tests/` with `webui_fixtures.make_configs` and a wikipedia source record of the live shape): `canonicalize("https://fr.wikipedia.org/wiki/X")` is not `https://en.wikipedia.org/wiki/X`; `canonicalize("http://en.wikipedia.org/wiki/X")` and `https://en.m.wikipedia.org/...` (decide) still are.
  2. Config-only fix: change the record's `matches` to `["en.wikipedia.org/wiki/"]` (pipeline-configs PR, `lux config check`). Then a fr link matches no source and `_canonicalize` returns None ("Trash them") unless `wikipedia.org` is in `other_external_matches` (check the system record), in which case it is kept as it is. Decide which: keep other-language links as external equivalents, or drop them.
  3. Count the effect before merging: on databox_dev, how many records' `equivalent` hold a non-en wikipedia URI in the datacaches (wikidata's sitelinks mapper builds only `https://en.wikipedia.org/wiki/{title}`, `sources/wikidata/mapper.py:425`; others come from bnf, dnb, ycba).
  - Must stay identical: every en.wikipedia canonicalization.
- **Size:** one config line, one test, one count

### WS-F1. bnf's dump has the same record in more than one file: load deadlocks, and which copy wins is a race

- **Ids:** `WS-F1` (outstanding)
- **Status:** Waiting on a databox_dev measurement (the dumps and load logs are there); then Rob's choice of which copy wins.
- **Priority:** unset
- **Source says it needs:** databox_dev (the dumps and the load logs); Rob's choice between dedupe rules

- **From:** `docs/warning-survey-2026-12-15.md`, "Not an event log: a finding"
- **Kind:** measurement, then fix
- **Status on 2026-12-25:** not started. Nothing in `sources/bnf/loader.py` dedupes (`grep -n -i "duplicate\|dedup" sources/bnf/loader.py`: nothing); the datacache's deadlock recovery (`storage/cache/postgres.py:174-180`, `:249-256`, the end-of-run line at `:285` "deadlocked batch(es) were committed one write at a time") is what makes the load finish.
- **Now:** on databox_dev's bnf load (2026-12-14/15): hundreds of `Deadlock in bnf_data_cache while deferring`, each worker ending with about 50 deadlocked batches (about 25,000 writes) committed singly. bnf is loaded from several `tar.gz/entities/raw` files (pipeline-configs `subs/sources_cache/bnf.json`, `input_files.records`: `1.tar.gz`, `2.tar.gz`, ...), sliced across workers, so two workers write the same key. Nothing is lost, but the load is slower and the datacache is not deterministic for those records.
- **To do:**
  1. Measure (databox_dev, where the dumps are): for each tar, list member names and record identifiers (`BnfLoader`'s identifier rule); count identifiers in more than one file; for a sample of 100, diff the two copies. Report: how many, same or different, and if different which file is newer.
  2. If identical: nothing to choose; give bnf `"slice": "files"`-style ownership so one worker owns a key, or accept and lower the message to one summary line. If different: pick deterministically (e.g. the later file wins: load files in order, or a loader rule that skips a record already stored this run from an earlier file). That is a `BnfLoader` override or a DSL option, not a new module; ask Rob which before writing it.
  3. Test: two tars with one shared identifier and different content load to the same datacache content for worker counts 1 and 4.
  - pipeline-configs: possibly a `slice` key on `bnf.json` (companion PR, `lux config check`).
- **Size:** measurement 1 hour; fix small

### DEV-5. `lux load --type export` with no file reports success having loaded nothing

- **Ids:** `DEV-5` (outstanding), `IN49` (assessment architecture; "`load_export` removed" is this fix)
- **Status:** Awaiting Rob's decision on the assessment's IN49 (recommended: delete `load_export`). If IN49 is refused, the fallback fix in the entry needs no decision.
- **Priority:** unset
- **Source says it needs:** Rob's decision on IN49.

- **From:** devbox-install-2026-12-14.md, summary #5.
- **Kind:** fix
- **Status on 2026-12-25:** not started. `load_export2` is gone, but its successor has
  the same fault.
- **Now:** `lux_pipeline/process/base/loader.py:1350` `load_export`: "if not
  os.path.exists(fn): logger.error(fn); return None";
  `lux_pipeline/process/tasks/load_task.py:135-139` then returns
  `"load_export"` and the run exits 0.
- **To do:** IN49 in the assessment's architecture
  ("`load_export` removed") is this fix: with it, a `--type export` load of
  a source with no `export` entry logs "No configured file" and loads
  nothing. If IN49 is not taken, raise `FileNotFoundError` naming the path
  in `load_export` (test in `tests/test_load_task.py`) so the worker fails.
  `docs/loader-dsl.md` ("`--type export` with no `export` entry falls back
  to the older export loader") changes with either.
- **Size:** small.

- **Since 2026-12-25:** #668 renamed `load_export2` to `load_export` (duplication 2.8).

### DEV-11. `lux config set --local` refuses while any load runs

- **Ids:** `DEV-11` (outstanding)
- **Status:** Awaiting Rob's choice of rule ("worth narrowing the guard").
- **Priority:** unset
- **Source says it needs:** Rob's choice of rule.

- **From:** devbox-install-2026-12-14.md, summary #11.
- **Kind:** fix
- **Status on 2026-12-25:** not started.
- **Now:** `lux_pipeline/cli/config.py:414-415`: every writing action calls
  `Runs.of(cfgs).refuse_while_building("config", args.force)`;
  `lux_pipeline/progress.py:113` `NOT_BUILDS = ("download",)`, so a running
  `lux load` counts as a build and a `--local` edit to a record the load
  never reads is refused ("a build is running"); `--force` is the only way.
- **To do:** decide the rule: a load reads only its own sources' records,
  so either add `load` to `NOT_BUILDS` (then nothing refuses during a
  load, including `lux new-token`: check each caller of
  `refuse_while_building`), or let `lux config` pass when the only running
  runs are loads of other sources than the record being written. Test in
  `tests/test_cli_config.py` beside the existing guard tests.
- **Size:** small.

### DEV-25. A run killed outright is reported by every command for ever

- **Ids:** `DEV-25` (outstanding)
- **Status:** Not yet proposed to Rob; needs no decision.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** devbox-install-2026-12-14.md, summary #25.
- **Kind:** fix
- **Status on 2026-12-25:** not started.
- **Now:** `lux_pipeline/progress.py:763` `unfinished_workers` returns every
  `w*.status` not marked done, of any age; `refuse_while_building`
  (`:836-838`) warns "Unfinished workers with no update for over 60 min,
  probably killed: <prefix>: 12 worker(s) not done, last update 1177 min
  ago" each time any guarded command runs. Nothing closes the run:
  `Run.state_of` (`:624`) already tells `killed` from `running` by
  `pid_alive`.
- **To do:** when a run's record has a pid on this host that is not alive
  and no exit, close it: write `"exit"` (and a `"killed": true`) to its
  `run.json` and mark its status files done, once, with one warning, from
  `Runs` (the class that finds them); or a `lux runs --close PREFIX`.
  Tests in `tests/test_progress.py`: a
  dead-pid run is warned about once and not again; a live one still
  refuses. Runs are directories named in `progress.py`: no path built by
  hand.
- **Size:** small.

### DEV-9. rsync stops on the stale links in the Wikimedia mirror's `latest/`

- **Ids:** `DEV-9` (outstanding)
- **Status:** Awaiting Rob: (a) tolerate exit 23, or (b) resolve `latest/` to its dated directory; then databox_dev for a real run.
- **Priority:** unset
- **Source says it needs:** Rob: (a) or (b); databox_dev for a real run.

- **From:** devbox-install-2026-12-14.md, summary #9 and "21:38 wikimedia".
- **Kind:** fix
- **Status on 2026-12-25:** not started. databox_dev has a local override to the dated
  directory (`commonswiki/20261201/`, with `rsync.delete`), which must be
  rewritten by hand for every new dump.
- **Now:** `lux_pipeline/process/network/rsync.py:126` `BASE_OPTIONS =
  ("-rtL", "--partial", "--delay-updates")`; only exit 24 is tolerated
  (`:130` `VANISHED = 24`, `:165-171`): exit 23 ("symlink has no referent",
  a link in `latest/` left from the previous dump when part ranges change)
  raises and nothing is copied. pipeline-configs `wikimedia.json` still
  points at `.../commonswiki/latest/`.
- **To do:** in `RsyncTransfer`, either (a) treat exit 23 whose only errors
  are "symlink has no referent" as a warning naming the links (parse
  stderr as `check` does for 24), or (b) resolve `latest/` to the dated
  directory its links point into and sync that with `--delete`. Tests in
  `tests/test_rsync_downloader.py` with a scripted rsync (stderr and exit code).
  With (b), the loader must not read last month's parts beside this
  month's: that is what `delete` is for on the box. Then remove the box's
  local override.
- **Size:** small.

### Q26. BnF: a Person with only `foaf:familyName` is lost

- **Ids:** `Q26` (questions-for-rob, 2026-12/2027-01)
- **Status:** Open question to Rob (Q26): approve as a new bug, falling back to `foaf:familyName` / `foaf:givenName` when there is no `foaf:name`. Recommended: yes.
- **Priority:** unset
- **Source says it needs:** nothing; BUG18, BUG51 and BUG52 (same file) are merged.

Found by lane D while fixing the BnF mapper (#722, #753). `BnfXmlMapper.handle_person` (`sources/bnf/mapper.py:80`) names a Person that has no name yet with

```python
name = self.to_plain_string(me.xpath('./foaf:name/text()', namespaces=nss)[0])
```

(`:88`). A Person with only `foaf:familyName` (and perhaps `foaf:givenName`), e.g. `cb11885845q` (Michelangelo), has no `foaf:name`, so `[0]` raises `IndexError` and the record is dropped: 6,092 distinct BnF records in the last databox_dev build. `handle_group` has the same `[0]` on `foaf:name` (`:147`).

**Proposed.** When `foaf:name` is absent, build the name from `foaf:givenName` and `foaf:familyName` (or the family name alone); with neither, no name (as the other mappers leave a nameless record to the final mapper) rather than an exception.

**Verification.** A fixture test with a Person row that has only `foaf:familyName` (and one with both parts); `mapcmp2.py` for bnf on databox_dev: the only differing files are records that failed before.

### Q27. DNB: an activity period's end is the start of its end year

- **Ids:** `Q27` (questions-for-rob, 2026-12/2027-01)
- **Status:** Open question to Rob (Q27): approve using the end of the end year, as the other mappers do. Recommended: yes.
- **Priority:** unset
- **Source says it needs:** nothing; BUG29 (the `periodOfActivity` split, #731) is merged.

Found by lane D while fixing BUG28 / BUG29 (#731). `DnbMapper.handle_person` (`sources/dnb/mapper.py:70-91`) splits `periodOfActivity` `1800-1850` into two strings and does

```python
b, be = make_datetime(bs)
e, ee = make_datetime(es)
...
ts.begin_of_the_begin = b
ts.end_of_the_end = e
```

so `end_of_the_end` is `1850-01-01T00:00:00`, the start of the end year, where it should be the end of it (`ee`, `1850-12-31T23:59:59`).

**Proposed.** `ts.end_of_the_end = ee`.

**Verification.** A fixture test for `1800-1850`; `mapcmp2.py` for dnb: only `carried_out` timespans of persons with an activity range differ.

### Q33. BNE: Groups have no `_label`

- **Ids:** `Q33` (questions-for-rob, 2026-12/2027-01); follow-up of `BUG16` (assessment bugs, done in #720)
- **Status:** Open question to Rob (Q33): should BNE Groups get a `_label`? No recommendation was given.
- **Priority:** unset
- **Source says it needs:** nothing.

BUG16 (#720) made the BNE mapper map Groups. `BneMapper.handle_common` (`sources/bne/mapper.py:34`) sets a `PrimaryName` from each `prefLabel` but no `_label` on the record, so a BNE Group (unlike records of sources that set one) has none. If yes: set `top._label` from the first non-empty `prefLabel` in `handle_common` (which Persons share, so decide whether Persons get it too), checked by `mapcmp2.py` for bne.

### Q51. `Mapper.process_langs` answers the empty string

- **Ids:** `Q51` (questions-for-rob, 2026-12/2027-01); related `M19` (assessment structure)
- **Status:** Open question to Rob (Q51): approve a small item removing the `""` key from `process_langs`, after checking that no mapper relies on it. Recommended: yes (implied by the question).
- **Priority:** unset
- **Source says it needs:** nothing. M19 (`Mapper.language(code)`) should follow its answer.

`Mapper.__init__` (`process/base/mapper.py:38-48`) builds `process_langs` from every cromulent vocabulary `Language` instance, keyed by its `notation`. One instance has an empty notation, so `process_langs[""]` is a language (Serbo-Croatian), and any mapper that looks up an empty language code gets it. Found while fixing GBIF (#735), which now guards its own lookup; every other `process_langs.get(lang)` / `lang in self.process_langs` with a possibly empty code is exposed.

**Proposed.** Skip an empty notation when building `process_langs` (or delete the key after the scan). First: grep the mappers for lookups that could pass `""` and confirm none expects a language back; then `mapcmp2.py` for the sources that look up languages from data (wikidata, getty, lc, bne, bnf, gbif, pleiades, japan): only records with an empty language code differ, losing a wrong language.

### Q59. Collector: a missing date refuses the pair, even a record against itself

- **Ids:** `Q59` (questions-for-rob, 2026-12/2027-01); related `BUG27` (assessment bugs, which quotes it as a related finding)
- **Status:** Open question to Rob (Q59): a new bug, a reconcile behaviour change. Recommended: an empty date cannot be compared, so accept the pair (`return True`); measure with a ULAN reconcile.
- **Priority:** unset
- **Source says it needs:** Rob's approval (reconcile logic). Independent of BUG27's step 2, but in the same method.

From the databox_dev reconcile runs of 2026-12-26. `Collector.test_dates` (`process/collector.py:21-37`) starts

```python
if not botbr or not botbx:
    return False
```

so when either record's `begin_of_the_begin` is empty the pair is refused (`should_process_record` calls it at `:47`, `:52`, `:64`, `:75`). 47,613 pairs were refused this way, and 47,552 of them share a YUID anyway. 34,811 of them are a ULAN record refused against its own URI (a birth timespan with no begin), so the crawl from that record's own equivalents never runs.

**Proposed.** `return True` when either date is empty (no comparison possible).

**Verification.** A test in `tests/test_collector.py`: a pair where one side's birth has no begin is accepted; a ULAN record is no longer refused against itself. databox_dev: `lux reconcile --source ulan --no-finish` before and after, assertions diffed; report the pairs gained.
