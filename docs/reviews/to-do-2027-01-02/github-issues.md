# To do: github-issues

GitHub issues to close, comment on or keep open, with the comment drafted.

15 entries, most urgent first: Rob's "high priority", then the source's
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

### IS12. The dataset template asks for a purpose (#248)

- **Ids:** `IS12` (assessment issues); GitHub issue #248
- **Status:** Awaiting Rob's decision: approve the purpose field; and whether to relax the four required fields (recommended: both).
- **Priority:** 3
- **Source says it needs:** None.

Checked on main 2027-01-02: `.github/ISSUE_TEMPLATE/new-dataset.yml` unchanged (no `purpose`; labels `["dataset", "enhancement"]`).

**Now.** `.github/ISSUE_TEMPLATE/new-dataset.yml` (read) has Priority,
Dataset Name, Description, Data Access Method, Data Format, Entity Matching,
Technical Requirements, Known Limitations and Example Integration; all but
one required. Nothing asks what gap the dataset fills. Its `labels` are
`["dataset", "enhancement"]`, while the open dataset issues carry
`new-dataset`.

**Problem.** Of the 15 dataset proposals assessed here, 5 state no purpose
(#99, #228, #229, and in effect #1 and #10), and none measures a gap. #228's
author wrote "too many required fields :P" and filled them with "yes".

**Proposed.** A required `textarea` `purpose` after Description: "What gap
in LUX does this fill? Which records and classes would change, what would a
user see, and how would we measure it (for example: N Yale records link to
this dataset and to no source LUX has)?". Make Data Format, Entity Matching,
Technical Requirements and Example Integration optional: they are what the
assessment finds out, and requiring them produced placeholder answers. Label
`new-dataset` in place of `dataset` (confirm the repository's label list
first).

**Benefit.** Proposals that can be prioritised; #248 closed.

**Risk: L.** No code.

**Decision.** Approve the purpose field; and whether to relax the four
required fields (recommended).

**Task IS12. A purpose field in the dataset template (#248)**

**After.** None. Waits on IS12.

**Files and symbols.** `.github/ISSUE_TEMPLATE/new-dataset.yml`.

**Confirm first.** The repository's label list has `new-dataset` (GitHub
API, `GET /repos/project-lux/data-pipeline/labels`).

**Steps.** Add the required `purpose` textarea after `description` with the
wording in IS12. If approved: `required: false` on
`data-format`, `entity-matching`, `technical-requirements`,
`example-integration`; label `new-dataset`. Validate the YAML
(`python -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))"`).

**Must stay identical.** No code.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Ten lines.

### IS17. Voting in the merger (#30): keep, no work

- **Ids:** `IS17` (assessment issues); GitHub issue #30
- **Status:** Awaiting Rob's decision: keep #30 open as research (recommended), or close.
- **Priority:** 3
- **Source says it needs:** Nothing; if Rob wants evidence first, a count on databox_dev (below).

**Now.** `Merger` orders the external sources by `merge_order`
(`process/merger.py:70-74`, read) and merges pairwise in that order: the
first source to give a value wins. Voting exists only in identify, for
YUIDs (`_best_claim`).

**Problem.** The issue (research): for fields unlikely to repeat (gender,
place of birth, hierarchy), agreement between sources could beat precedence.
No case is cited where precedence gave a wrong value.

**Proposed.** Nothing. It would be a second merge algorithm for chosen
fields in the phase that is already IOPS-bound, with no comparison tool for
merge output. If Rob wants evidence first: count, on databox_dev, Persons
whose members disagree on birth year, and how often the `merge_order`
winner is the minority value.

**Benefit.** Unknown until measured. **Risk: H** if built (merge output for
every multi-member record).

**Decision.** Keep open as research (recommended), or close.

### IS18. Wikidata class guessing (#215): keep, no code

- **Ids:** `IS18` (assessment issues); GitHub issue #215
- **Status:** Awaiting Rob's decision: keep #215 (recommended) as the place misclassified items are collected (DS9's sample); and who adds the type-override row for the issue's record.
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `WdMapper.guess_type` (`sources/wikidata/mapper.py:122` on) is a
table of P31 values and a property count (per the report). A per-item
correction exists: an entity judgment with `type`, including AI-made
`class_override` rows (per the report).

**Problem.** The issue's record (an inquisition typed HumanMadeObject) is
one table entry away. Each such report is; the general fix is DS9, which is
deferred.

**Proposed.** No code. The issue's record is corrected by one row in the
type overrides. Keep #215 as the place where misclassified items are
collected: they are the sample DS9's measurement needs.

**Benefit.** Records fixed today; evidence gathered. **Risk:** none.

**Decision.** Keep (recommended); who adds the override row.

### IS6. Close #247 (empty arrays) and #170 (names losing their classifications), fixed by BUG19

> On 2027-01-02 #247 was closed (by Rob); only #170 is left to close or comment on.

- **Ids:** `IS6`, `IS7` (assessment issues); `BUG19` (assessment bugs); GitHub issues #247, #170
- **Status:** Not recorded as done: the sweep is merged (PR #734, merged 2027-01-02) but no commit says "Closes" and the issues' state on GitHub was not checked. #170: close with the draft comment after one look at the issue's record on the build server (put #734 in place of `#PR`). Rob's decision at BUG19 ("the sweep only") settles IS7's side question: a demoted sort name is not reclassified as an alternate name.
- **Priority:** unset
- **Source says it needs:** One look at #170's record on the build server.

**Draft closing comment for #170 (not posted): #170 Pipeline dropping some name cxns — close with the PR for #247**

> *Not a comment to post now. When the PR for IS6 merges, and after one look at this issue's record on the build server:*
>
> Cause found in the final mapper: when a record has several sort names, the Sort Name classification is removed from all but one, and a name whose only classification that was is left with an empty `classified_as`. Fixed by the empty-value sweep in #PR (see #247).

### IS8. Close #168 (polygons lost in place merging), fixed by BUG20 and BUG21

- **Ids:** `IS8` (assessment issues); `BUG20`, `BUG21` (assessment bugs); GitHub issue #168
- **Status:** Not recorded as done: the code is merged (PRs #738 and #742, merged 2027-01-02) but no commit says "Closes #168" and the issue's state on GitHub was not checked. Close it if still open. Open follow-up owned by BUG21: the largest `defined_by` values are now 774 KB (Russia); 362 of 1,010 MULTIPOLYGONs fail shapely validity; a point cap and `make_valid` repair were proposed to Rob.
- **Priority:** unset
- **Source says it needs:** Nothing.

### IS11. Close #60 (use super()), done by IS11a and IS11b

- **Ids:** `IS11` (assessment issues); GitHub issue #60
- **Status:** Not recorded as done: the code is merged (PRs #754 and #755, merged 2027-01-02) but no commit says "Closes #60" and the issue's state on GitHub was not checked. Close it if still open. Owed on databox_dev: `mapcmp2.py` on all sources (IS11a) and `mapcmp2.py` + `loadcmp2.py` for wikidata (IS11b).
- **Priority:** unset
- **Source says it needs:** Nothing.

### IS19. Japanese authority data (#12): close

- **Ids:** `IS19` (assessment issues); GitHub issue #12
- **Status:** Awaiting Rob's decision: close #12 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done. `EQUIVALENT_URIS` maps P349 to the `ndlna` URI with the
comment "the ndl_subject_redirects artifact renames the subjects
(artifacts/ndl.py)" (`sources/wikidata/base.py`, read); `japan.json` and
`japansh.json` are live source records (read by listing); names were added
by #618 and the weekly harvest by #619 (memory). The artifact's membership
of `entity_judgments` is per the report.

**Problem.** None remains. **Proposed.** Close with the comment.
**Benefit.** One fewer open issue. **Risk:** none.

**Decision.** Close.

**Draft closing comment (not posted): #12 Japan authority data is almost never reached — close**

> Done. Wikidata's P349 is always mapped to the ndlna URI, and the `ndl_subject_redirects` artifact (a member of the entity judgments, generated from the japansh datacache) renames every id that is a subject heading to its ndlsh URI in every record that references it. The name authorities are loaded from NDL's JAPAN/MARC file (source `japan`, #618) and kept up to date from the weekly files (`lux harvest --source japan`, #619). See docs/modules.md, `sources/japan/`.

### IS20. Incremental updates (#13): close

- **Ids:** `IS20` (assessment issues); GitHub issue #13
- **Status:** Awaiting Rob's decision: close #13 with the draft comment; and whether to open "incremental updates, version 2" now. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done as version 1: `lux update`, six steps (`docs/update.md`,
`docs/incremental.md`; memory: update test passed on databox_dev
2026-12-24). The delete cascade the issue works through is the reference
graph (per the report).

**Problem.** Version 1 does not split clusters or re-reconcile existing
records (`docs/incremental.md`, "What version 1 does not do", per the
report); those need a periodic full build. **Proposed.** Close; a new issue
for version 2 only if wanted. **Benefit / Risk.** None.

**Decision.** Close; and whether to open "incremental updates, version 2"
now.

**Draft closing comment (not posted): #13 Implement incremental update processing — close**

> Implemented as `lux update` (docs/update.md; design in docs/incremental.md): the change logs `lux harvest` writes are folded per record, changed records are re-mapped and reconciled, the assertions are applied to the live idmap without splitting clusters, affected clusters are merged again, the reference graph (a local QLever index of `lux export --type refs`) decides which merged records a delete leaves unreachable, and patch files are exported. What version 1 leaves to a periodic full build (cluster splits, re-reconciling existing records) is listed in incremental.md, "What version 1 does not do".

### IS21. Logic error in the reference manager (#197): close

- **Ids:** `IS21` (assessment issues); GitHub issue #197
- **Status:** Awaiting Rob's decision: close #197 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** The code the issue cites (`manage_identifiers`, "Saw ... in
existing, not setting") was removed with in-flight YUID minting; each build
reclusters from the assertions alone and a member no longer asserted is
marked missing (per the report and `docs/modules.md:457`, read: "`lux
pg-maintain --expire-yuids DAYS` deletes the long-missing, YUIDs and member
URIs").

**Problem.** None remains as filed. A stale equivalent seen after a full
build is being asserted by some record, which is a reconcile question.
**Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #197 [Bug]: Logic Error in Reference Manager — close**

> The reference manager no longer keeps or updates equivalents in flight (`manage_identifiers` was removed). Identify rebuilds every cluster from the assertions of the current reconcile, so a URI that is no longer asserted is in no cluster, and the member presence step marks it missing so merge does not write it. A stale equivalent that still appears after a full build is being asserted by some record; `lux show <uri>` shows what asserts it.

### IS22. Internal/external as configuration (#209): close

- **Ids:** `IS22` (assessment issues); GitHub issue #209
- **Status:** Awaiting Rob's decision: close #209 with the draft comment (recommended), or name the replacement words and it becomes a mechanical item. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done in substance: a source record's `type` is `internal` or
`external` (`config_schema.py`, `SOURCE_TYPES`, read) and code only groups
sources by it (`config.internal`, `config.external`, used as such in
`process/reconciler.py:21` and `process/merger.py:70-72`, read). No code
names a source as internal.

**Problem.** The issue also wanted the words gone. They are the roles the
pipeline needs (which records start the walk; which may be the base of a
merge). A rename would touch 59 sites (per the report) for no change in
behaviour. **Proposed.** Close; no rename. **Benefit / Risk.** None.

**Decision.** Close (recommended), or name the replacement words and it
becomes a mechanical item.

**Draft closing comment (not posted): #209 [Enhancement]: Make internal/external distinction configuration not code — close**

> The distinction is configuration: a source record's `type` is `internal` or `external` (config_schema.py), and the code only groups sources by it (`Config.internal`, `Config.external`); no code names a source as internal. An instance that builds the Getty vocabularies is a configuration with aat, tgn and ulan typed internal. The attribute names stay as they are.

### IS23. Document the three ways LUX gets data (#211): close

- **Ids:** `IS23` (assessment issues); GitHub issue #211
- **Status:** Awaiting Rob's decision: close #211 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Covered: `docs/codebase.md` (harvester, read at lines 73-86;
loader, fetcher), `docs/pipeline-workflow.md`, `docs/loader-dsl.md`,
`docs/rebuild.md` section 1, and `lux list --sources` prints each source's
harvester, fetcher and input files (the last four per the report).

**Problem.** No single per-source table exists as prose; `lux list`
generates it. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #211 [Enhancement]: Write documentation on the 3 ways LUX gets data — close**

> Covered by docs/codebase.md (harvester, loader, fetcher), docs/pipeline-workflow.md (what comes from where), docs/loader-dsl.md (dump files) and docs/rebuild.md section 1 (what each source needs). `lux list --sources` prints each source's harvester, fetcher and input files from the live configuration.

### IS24. Telling when an AAT reference is a Period (#212): close

- **Ids:** `IS24` (assessment issues); GitHub issue #212
- **Status:** Awaiting Rob's decision: close #212 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done by the design: a reference is mapped as the class the
referencing record gives it, so `occurs_during` with type Period makes
`aat:<id>##quaPeriod`, mapped as a Period; an id that should always be a
Period is a type override in the entity judgments (per the report; I did not
re-read `acquirer.py` or `sources/getty/mapper.py:318-329`).

**Problem.** None remains. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #212 [Enhancement]: Investigate how Pipeline can determine of AAT references are Periods — close**

> No AAT-side detection is needed. A reference is mapped as the class the referencing record gives it: `occurs_during` with type Period makes `aat:<id>##quaPeriod`, which the AAT mapper builds as a Period. An id that should be a Period wherever it is referenced is a type override in the entity judgments (the sheet's type_overrides tab).

### IS25. CSV copies of the reconciliation indexes (#213): close

- **Ids:** `IS25` (assessment issues); GitHub issue #213
- **Status:** Awaiting Rob's decision: close #213 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done differently: the indexes are artifacts, built by `lux
artifact` with a manifest, and `process/backup.py` (read) says "an index is
always copied as the file it is"; an upload record can send them (per the
report).

**Problem.** A CSV form would be a second format with its own loader.
**Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #213 [Enhancement]: Compressed CSV Versions of Reconciliation Indexes — close**

> The reconciliation indexes are artifacts now (docs/artifacts.md, "Source indexes"): built by `lux artifact` with a manifest, copied as files by `lux backup --index` and `lux restore`, and sendable by an upload record. Another instance restores the backup or builds them from its own datacaches, so a CSV form is not needed.

### IS26. Internal/external flag in triples (#218): close

- **Ids:** `IS26` (assessment issues); GitHub issue #218
- **Status:** Awaiting Rob's decision: close #218 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done where it was needed: the refs export writes
`<yuid> lux:internal true` and `lux update`'s cascade reads it;
the discovery triples carry `lux:source` (per the report: `docs/refgraph.md`,
`storage/qlever/refgraph.py`, `sources/lux/qlever/mapper.py`). A distance
literal is not written. The issue's target was MarkLogic, which is being
dropped.

**Problem.** None remains. **Proposed.** Close. **Benefit / Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #218 [Enhancement]: Add internal/external flag to triples — close**

> Done where it was needed. The refs export (`lux export --type refs`) writes `<yuid> lux:internal true` for a cluster with an internal member, and `lux update` reads it from the reference graph to decide what a delete leaves unreachable; the discovery triples carry `lux:source` for each internal source. A distance literal is not written: the graph answers reachability within max_distance directly.

### IS27. Empty sort name (#249): close

- **Ids:** `IS27` (assessment issues); GitHub issue #249
- **Status:** Awaiting Rob's decision: close #249 with the draft comment. Not recorded as posted.
- **Priority:** none (a comment, no code)
- **Source says it needs:** Nothing.

**Now.** Done: with no sort name, the English primary name (else the one
with no language, else the first) is also classified as Sort Name
(`sources/lux/final/mapper.py:563-574`, read:
`target["classified_as"].append(sortType)`). Names with empty content are
removed earlier (per the report).

**Problem.** One gap the code shows: with no primary name at all, `target`
is `{}` and nothing is classified ("no primary names, just skip"); such a
record has no name to sort by anyway. **Proposed.** Close. **Benefit /
Risk.** None.

**Decision.** Close.

**Draft closing comment (not posted): #249 [Bug]: Populate Empty Sort Name — close**

> Done in the final mapper since 2024-11-21 (e3040fa4): a record with no sort name has its primary name (English, else the one with no language, else the first) classified as Sort Name as well, and a name with empty content is removed before that. A record with no primary name at all is left without a sort name.
