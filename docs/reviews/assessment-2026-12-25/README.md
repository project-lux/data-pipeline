# Assessment of the codebase (2026-12-25): index

Proposals only. Nothing in this directory is implemented, and nothing starts
until Rob has approved it, item by item. The exceptions are the four items
approved on 2026-12-25 (below). This file is the index: read it first, then
the fragment an item lives in.

No code is changed by this directory. No GitHub comment has been posted:
`issue-comments.md` holds drafts.

## What was assessed, and how

**Covered.**

- **Security**: the web UI and the CLI entry; the core (what a record from
  outside can reach); SQL; the integrations that hold a credential (S3,
  Wikidata, QLever, Google Sheets, the chai database); the items left open by
  the scan of 2026-11-25; the installed packages against OSV.
- **Bugs**: every "this is wrong" finding of the other reviews, the open
  rows of the code-problems list of 2026-12-09 (now CP-1 to CP-3 and CP-9 of
  `docs/reviews/outstanding.md`), and the bugs behind six open
  issues.
- **Structure**: `process/` and the source mappers, which
  the structure review of 2026-12-24 left alone ("the insides of the mappers";
  the long merge methods; `docs/reviews/outstanding.md`, STRUCT-NOTES): long methods, copies, dead state, constructors
  that do work.
- **Architecture and infrastructure**: the abstractions (sources, phases,
  storage, configuration, tests) and the structure of `cli/`, `web/`,
  `artifacts/`, `storage/`, the loader and the configuration code.
- **Issues**: all 42 issues open on 2026-12-24, 15 of them dataset
  proposals, each against the code; and whether descriptions should come
  from Wikipedia.

**Left out**, as in the earlier reviews: `old/`, the MarkLogic export,
`yuid_personname` and its loader (Rob's standing instruction), and the
sources with no record in pipeline-configs except where an item says
otherwise. VIAF is reported on, and every VIAF item is marked as waiting on
Rob's decision about that source.

**How it was written.** Three passes.

1. *Review.* Review agents read the code in a read-only worktree at
   `origin/main` `f3e9c633` and wrote reports: each finding with the lines
   it rests on, marked CONFIRMED (read and so) or SUSPECTED (could not be
   settled, and why). The reports are not in the repository.
2. *Specification.* Five writers, one per fragment, re-read every finding
   at its cited lines, dropped what did not hold, corrected the reports
   where the code said otherwise (each fragment lists its corrections), and
   wrote two files: a review file for Rob (Now / Problem / Proposed /
   Benefit / Risk / Decision per item) and a tasks file for implementing
   agents (After / Files and symbols / Confirm first / Steps / Must stay
   identical / Docs / Not verifiable locally / Size).
3. *Assembly* (this file), at `origin/main` `2dba8fb9` (after #701 and
   #702). The fragments were written in parallel and cited each other by
   draft numbers, so: every cross-reference was mapped to the current ids;
   the four approved items were made consistent; findings that a fragment
   had listed as "looked at and not proposed" were written out as items, as
   Rob asked, with an honest recommendation (often "don't"); items that
   appear in two fragments were paired and one of each pair marked a
   duplicate; and a script checked that every task entry belongs to a
   review item, that every review item has a priority and a Decision line,
   and that the counts in each summary are right.

**Nothing was run** on databox_dev for this assessment: every count and
every comparison is a request to the coordinator, in the item that needs
it. Line numbers are from `f3e9c633` unless an item says `2dba8fb9`; they
will move, so find symbols by name.

**The shape of an item.** An id, a priority (1 first, 2 worth doing, 3 when
convenient, `-` no work), and a kind:

| Kind | Meaning |
|---|---|
| fix | something observable changes on purpose: a record, a log, a refusal, a message. The item says what and how it is measured |
| move | code is cut into methods or a copy replaced by a call; the output is the same bytes, and the item says how that is shown |
| feature | something new: a source, a key, a command option, a test or a comparison that does not exist |
| close | an issue to close with a comment; no code |
| decision | Rob's answer is the whole item: a question, or a finding written out with the recommendation "don't", "defer" or "not yet" |

A priority is the writer's, within their fragment: a priority 1 in
`structure.md` (a move) is not as urgent as a priority 1 in `security.md`.
"Recommended order" below puts them on one scale.

## The files

| File | Holds | Review entries | Task entries | Priority 1 / 2 / 3 / none |
|---|---|---|---|---|
| `security.md`, `security-tasks.md` | SEC1-SEC48 | 48 | 49 | 7 / 13 / 28 / 0 |
| `bugs.md`, `bugs-tasks.md` | BUG1-BUG54 | 54 | 54 | 7 / 17 / 30 / 0 |
| `structure.md`, `structure-tasks.md` | P0-P20, M1-M39 | 60 | 69 | 6 / 15 / 39 / 0 |
| `architecture.md`, `architecture-tasks.md` | AR1-AR19, IN1-IN60 | 82 | 82 | 5 / 26 / 51 / 0 |
| `issues.md`, `issues-tasks.md` | DS1-DS15, IS1-IS28, WP1-WP4 | 47 | 34 | 5 / 5 / 19 / 18 |
| `issue-comments.md` | draft comments for 25 issues; none posted | | | |
| **Total** | | **290** | **287** | **30 / 76 / 166 / 18** |

A review entry and a task entry do not always pair one to one. A review
item split into parts has one task per part (P0a, P0b; SEC43a, SEC43b;
IS4a, IS4b); AR5 and AR6 are split in the review file as well, which is why
`architecture.md` has 82 entries for 79 numbers. Twenty issues items have
no task (closures, questions for Rob): `issues-tasks.md` lists them. A task
entry for an item recommended "don't" is short: what would be done if Rob
decided otherwise.

By kind: 109 fixes, 103 moves, 21 features, 40 decisions, 17 closures. Of
the 290 entries, 13 are duplicates of an item in another fragment and are
not implemented separately (the register below); 1 is done (BUG8); 30
recommend "don't", "leave", "defer", "not now" or "not yet", and 2 more
keep an issue open with no work (IS17, IS18); 17 close an issue (three are
closed already; IS7, IS9 and IS10 close after a PR or a check, and IS9 and
IS10 are also among the duplicates); 7 architecture entries land inside a
plan that already exists (the DUP and STRUCT entries of
`docs/reviews/outstanding.md`: AR19, IN33, IN34, IN38, IN47, IN51, IN54).

## Approved on 2026-12-25

Four findings of the infrastructure review were approved before the
fragments were finished. They are not proposals and have no task here.

| Finding | What | State | Where it is cited |
|---|---|---|---|
| **STO-2** | The idmap's `_run` falls back to plain SQL when a PREPARE failed, as `_prepare` promised; `_db_get` no longer answers None for every key | **merged, PR #701**. It is BUG8, which is therefore done | `bugs.md` BUG8; `architecture.md` (IN2, IN41 to IN43 wait on it: met) |
| **CLI-1** | `Installation`, `Prompter` and `PostgresServer` for `lux initialize` and `lux testinstall` | **merged, PR #702** | `architecture.md` (IN23, IN28, IN29 wait on it: met) |
| **ART-1** | The `Artifact` class in `artifacts/artifact.py` | **merged, PR #703** | `architecture.md` (IN9 to IN16, IN18, AR5a, AR14 wait on it: met) |
| **INF-1** | The storage interface declared on the abstract bases, the probe sites made plain calls (identify's presence hooks and the backup's probes stay probes, with a comment: the option Rob took) | **merged, PR #704** | `architecture.md` (AR7, AR8, IN2 to IN8, IN32, IN35, IN41 wait on it: met); `structure.md` (P15 waits on it: met) |


Security items approved on 2026-12-25 (each marked at its heading in `security.md`, with any amendment):

| Item | Decision | State |
|---|---|---|
| **SEC1** | approved, with signing added | in progress: branch `signed-uploads` (paused under the one-agent rule) |
| **SEC2** | approved, as written | queued: branch `sec2-s3-paths` |
| **SEC3** | approved, as written | queued after SEC1 (same files) |
| **SEC5** | approved, as written | **PR #705** |
| **SEC6** | approved, amended (see the item) | **PR #706** |
| **SEC8** | approved, amended (see the item) | approved; not implemented |
| **SEC10** | approved, as written | approved; not implemented |
| **SEC11** | approved, `minConfidence` 0.75 to start | approved; not implemented |
| **SEC13** | approved, as written (namespace skip after the databox_dev check) | approved; not implemented |
| **SEC14** | approved, folded into DUP-3.2's PR 2 (delete `WmFetcher`'s browser agent there) | waits on DUP-3.2 |
| **SEC15** | approved, as written (`SECRET_KEYS` in `config_schema.py`) | approved; not implemented |
| **SEC16** | approved, with `extension_roots` (outside paths only under a listed root) | approved; not implemented |
| **SEC17** | approved, the `extension_roots` key (new optional system key); one PR with SEC16 | approved; not implemented |
| **SEC18** | approved, amended: same registrable domain (SEC6's `site_of`), 2 MiB record limit, records only, never downloads; inside DUP-3.2 | waits on DUP-3.2 |
| **SEC19** | approved: every call a timeout, read 60 s (DUP-3.2's `(10, 60)`); inside DUP-3.2 | waits on DUP-3.2 |
| **SEC20** | approved: User-Agent, retries, non-JSON rule (after the count); with SEC14, SEC18, SEC19 in DUP-3.2 | waits on DUP-3.2 |
| **SEC21** | approved, an extra guard beside SEC1's signing | approved; not implemented |
| **SEC22** | approved, `MAX_WAIT` an hour | approved; not implemented |
| **SEC23** | approved, the check (key kept) | approved; not implemented |
| **SEC24** | approved, built | approved; not implemented |
| **SEC25** | approved, after SEC2 | approved; waits on SEC2 |
| **SEC27** | approved, as written, **high priority** | approved; not implemented |
| **SEC32** | approved, as written, **high priority** (now `storage/postgres/server.py`) | approved; not implemented |
| **SEC33** | approved, as written | approved; not implemented |
| **SEC34** | approved, as written, **high priority**; before DUP-3.12 | approved; not implemented |
| **SEC35** | approved, as written; one PR with SEC32, SEC33 | approved; not implemented |
| **SEC36** | approved, as recommended: refuse; drop `data_dir` fallbacks after the build-server check | approved; not implemented |
| **SEC37** | approved, as recommended: warn now, refuse after the build-server check | approved; not implemented |
| **SEC38** | approved, **high priority**: collector + harvester now (after #706), fetchers in DUP-3.2 | approved; not implemented |
| **SEC39** | **not approved** (a free-space check before a download proposed instead) | not approved |
| **SEC40** | approved, as recommended: `--`; `options` retired | approved; not implemented |
| **SEC41** | approved, as written | approved; not implemented |
| **SEC42** | approved, after a check that each `http://` template upgrades to https and serves the same record | approved; not implemented |
| **SEC43** | approved: 43a now (one PR with SEC38); 43b after the databox_dev measurement, value to Rob | approved; not implemented |
| **SEC44** | approved as a bug: remove the fetcher requirement, then the bare template and sentinels | approved; not implemented |
| **SEC46** | **not approved**: full messages are kept, to trace events back | not approved |
| **SEC47** | noted, no change (as recommended) | closed |
| **SEC48** | approved (Rob's, in place of SEC39): free space checked before a download; after DUP-3.2 | approved; not implemented |

Bug items decided on 2026-12-26 (each marked at its heading in `bugs.md`):

| Item | Decision | State |
|---|---|---|
| **BUG1** | (a) AAT URI + event; baseline follow-up, **high priority** | approved; not implemented |
| **BUG2** | approved, **high priority** | approved; not implemented |
| **BUG3** | both equivalents, ISNI as bare URIs, **high priority** | approved; not implemented |
| **BUG4** | full records only | approved; not implemented |
| **BUG5** | keep both; per-source key; lifts only-parent rule, **high priority** | approved; not implemented |
| **BUG6** | drop closeMatch, seeAlso, P5024 | approved; not implemented |
| **BUG7** | count, then map the dump form, **low priority** | approved; not implemented |
| **BUG9** | approved; before M6, **high priority** | approved; not implemented |
| **BUG10** | approved | approved; not implemented |
| **BUG11** | approved, **high priority** | approved; not implemented |
| **BUG12** | approved | approved; not implemented |
| **BUG13** | keep the record without coordinates | approved; not implemented |
| **BUG14** | approved | approved; not implemented |
| **BUG15** | one name part kept, **high priority** | approved; not implemented |
| **BUG16** | handle Groups | approved; not implemented |
| **BUG17** | approved | approved; not implemented |
| **BUG18** | approved | approved; not implemented |
| **BUG19** | the sweep only, **high priority** | approved; not implemented |
| **BUG20** | approved; closes P6 | approved; not implemented |
| **BUG21** | multipolygons kept; five examples in the PR | approved; not implemented |
| **BUG22** | approved, **low priority** | approved; not implemented |
| **BUG23** | approved | approved; not implemented |
| **BUG24** | (b): refuse to load VIAF without Wikidata; closes M23 | approved; not implemented |
| **BUG25** | fix | approved; not implemented |
| **BUG26** | approved; with BUG20 | approved; not implemented |
| **BUG27** | different-from for 10+ years apart (count reported in the PR) | approved; not implemented |
| **BUG28** | approved | approved; not implemented |
| **BUG29** | approved | approved; not implemented |
| **BUG30** | approved | approved; not implemented |
| **BUG31** | approved | approved; not implemented |
| **BUG32** | drop nameless records | approved; not implemented |
| **BUG33** | approved | approved; not implemented |
| **BUG34** | approved | approved; not implemented |
| **BUG35** | (a): configure GBIFFetcher and make its calls work | approved; not implemented |
| **BUG36** | approved | approved; not implemented |
| **BUG37** | no change: the AI layer is wired in here later | no change |
| **BUG38** | approved; in DUP-3.2 with the network items | waits on DUP-3.2 |
| **BUG39** | approved, after the explanation | approved; not implemented |
| **BUG40** | approved | approved; not implemented |
| **BUG41** | accept them | approved; not implemented |
| **BUG42** | remove the duplicates (2027-01-01) | PR #746 open |
| **BUG43** | (b): repeated points dropped, in `simplify_ring` (2027-01-01) | PR #747 open |
| **BUG44** | approved (2027-01-01); already done by BUG21 (#742) | done |
| **BUG45** | moved (2027-01-01) | PR #748 open |
| **BUG46** | approved (2027-01-01) | PR #749 open |
| **BUG47** | done on its own (2027-01-01) | PR #750 open |
| **BUG48** | as M28 (2027-01-01) | PR #751 open |
| **BUG49** | approved (2027-01-01) | PR #752 open |
| **BUG50** | approved (2027-01-01) | PR #752 open |
| **BUG51** | approved (2027-01-01) | PR #753 open |
| **BUG52** | approved (2027-01-01) | PR #753 open |

Issue items decided (each marked at its heading in `issues.md`):

| Item | Decision | State |
|---|---|---|
| **IS11** | both IS11a and IS11b, `super()` everywhere (2027-01-01; not the recommendation to leave the four classes) | PRs #754 (IS11a), #755 (IS11b) open |

Rob's rule from 2026-12-25: further approvals are marked here and implemented only when Rob says.

Every item that follows one of the four begins its task with "read that
PR's diff": whatever the PR already did is struck from the item. The
architecture fragment was written before any of the four existed and was
not re-read against #701 or #702.

## Decisions that assembly raised

Read these before the per-fragment decisions: they are where two fragments
answer one question differently, and Rob's one answer settles both.

| # | Question | The two answers | Decided at |
|---|---|---|---|
| 1 | #246: a metatype with no YUID | `bugs.md` BUG1 recommends the AAT URI as the node's id, with an event; `issues.md` IS1 recommends dropping the node, with an event | BUG1 |
| 2 | `get_wikidata_qid` (a live API call in `mapper_utils`, used only by the unconfigured `fast`) | `structure.md` M27: move it into `sources/fast/` now; `bugs.md` BUG45: leave it until `fast` is decided | M27 |
| 3 | #162: a collector date refusal that does not constrain the cluster | `issues.md` IS9: "yes for dates, after the measurement"; `bugs.md` BUG27: no recommendation before the count | BUG27 (the count first, in both) |
| 4 | #168: multipolygons in the export | `issues.md` IS8: approve, and ask whether to cap sizes; `bugs.md` BUG21: decide after five rendered examples | BUG21 |
| 5 | The collector's crawl: three questions, one run | SEC43b (a cap on the number of equivalents, for cost), IS13 (#25: a cap on hops, against over-merging), BUG53 (repeat acquires of a refused record) all wait on one measurement of real crawls on databox_dev | SEC43b: approve the measurement once, recording size, depth and repeats |
| 6 | VIAF's future | BUG23, BUG24, BUG38, BUG47 (half), M22, M23, M32 wait on it | Rob; no item here asks it |
| 7 | The findings written out with "don't" | Rob asked for every finding in full. Thirty entries recommend no change: confirming "don't" is itself the approval | each item |

## The duplicates register

Where two fragments have an item for the same change, one is **kept** (it
has the PR) and the other is marked "duplicate of X; not implemented
separately" at its head. Neither was deleted. Pairs marked *new* were found
at assembly by comparing the files and lines every item cites.

| Kept | Duplicate | What | Why this one is kept |
|---|---|---|---|
| BUG1 | IS1 | #246, null metatype id | The bugs fragment has the PR for every fix behind an issue: its task names the comparison and the count. IS1 keeps the decision to comment on #246. Recommendations differ (table above) |
| BUG5 | IS2 | #394, YPM place hierarchies | As above. BUG5 has a third decision IS2 lacks (the only-parent rule in `Cleaner`) |
| BUG19 | IS6; IS7 closed by it | #247 and #170, empty arrays | As above. BUG19 is priority 2, IS6 priority 3: the bugs priority stands |
| BUG20 and BUG21 | IS8 | #168, multipolygons | As above; two PRs (merge, then the WoF mapper), each approved on its own |
| BUG27 | IS9b | #162's remainder, collector refusals | As above. IS9 keeps "close #162, open the new issue" |
| BUG7 | IS10a, IS10b | #187, BNE records without `@graph` | BUG7 is wider (every dump-loaded record, not only subjects) and its step 1 is IS10a's check |
| AR7 | P18 | Update-mode managers as subclasses (arch proposal C) | AR7 corrected the branch counts and fixes the order against DUP-3.11; P18 says itself that AR7 is followed |
| BUG24 | M23 | The VIAF load reads the Wikidata datacache | BUG24 holds the choice between (a) and (b); M23 is option (b) written as a move |
| M27 | BUG45 | `get_wikidata_qid` | M27 has the task; BUG45 has none. Recommendations differ (table above) |
| M28 | BUG48 | `validate_timespans` warns per record | *new.* BUG48 was written out at assembly from the bugs "not proposed" list; M28 already specified it |
| IN1 | M26 | `Mapper.extract_index_data` | *new.* IN1 (priority 1) deletes the method and the dead TSV files; M26 only rewords its docstring. M26 is done only if IN1 is refused |
| SEC4 and SEC26 | IN38 | `Runner`: the `FORBIDDEN` loops and the child environment | SEC4 is priority 1 and a fix (`Runner.check_tail` replaces both loops); SEC26 edits the environment in the same three places. *new:* the SEC26 half. If neither is approved, IN38 lands in STRUCT-A2b as it said |
| BUG20 with BUG26 | P6 | `merge_place`: the parse and the choice | Conditional. If BUG20 is approved it rewrites both halves into the two methods P6 names, and P6 is closed by it. If BUG20 is refused, P6 stands as a move and BUG26 is a change to `_parse_shapes` |

**Shared work, not duplicates.** Both items stay; the shared part is done
once.

| Items | Shared part | Who does it |
|---|---|---|
| SEC43b, IS13, BUG53 | One measurement of the collector's crawl on databox_dev | SEC43b's task; it records size, depth (IS13) and repeat acquires (BUG53) |
| SEC43a, P3 | `done` in `Collector.collect` becomes a set (*new*) | SEC43a first: one line, and it adds `tests/test_collector.py`. P3 then changes `base` only |
| SEC19, BUG38 | `timeout=` at `oclc/fetcher.py:17` (*new*) | Whichever is done first; both say DUP-3.2 (`HttpClient`) is the real home. BUG38's redirect recursion is its own |
| SEC38, M39 | Bare `except:` (*new*) | SEC38: the fetcher, collector and harvester sites. M39 (the 58 sites in mappers, merger, reidentifier): "don't" as a sweep |
| M1, M37 | `Cleaner.__init__` | One PR if both are approved: M1 the two files, M37 the unguarded `external["wikimedia"]`. AR2 and AR3 (the chain test's fixture) found M37 |
| BUG39, BUG50 | The same fault (`extend` on the row's own list) in two mappers | Both kept: `wikidata/mapper.py` and `getty/mapper.py`, one PR each, in each file's number order |
| P0a, AR12, AR3 | Tests that drive the `Cleaner` | All three stay. P0a: whole clusters through merge, `Reidentifier` and `Cleaner`. AR12: the `Cleaner` method by method. AR3: the build chain on 20 records. They can share fixture records |
| BUG52, M20 | A failure policy for XML that does not parse | BUG52 is the BnF site alone (recommended yes); M20 is the base-class version for ORCID and GeoNames (recommended no) |
| P19, SEC18, SEC19, SEC20, BUG38 | The base `Fetcher` and its session | All land in DUP-3.2's `HttpClient`; each says what it adds to that plan |
| P10, IN35, IS5 | `process/reconciler.py` | Different methods of one file (`call_reconcilers`; `enable_debug`; the trust-existing key): one at a time, P10 first |

**Pairs checked and found not to be duplicates:** BUG30 and IS24 (the same
lines of `getty/mapper.py`; IS24 closes #212 and changes nothing); BUG41
and P17 (`acquirer.py`; a fix to identifier case, and a "leave" on
splitting `acquire`); M29 and any bugs item (`test_birth_death`'s two
bodies: no bug was found in either); AR5b and the structure fragment's
note on the global reconciler (a pointer to AR5b, not an item).

## Cross-references corrected

`structure.md` and `structure-tasks.md` cited the bugs fragment by an
earlier draft's numbers. Each was mapped by what the citing sentence
describes.

| Cited as | The sentence describes | Now |
|---|---|---|
| BUG-M | the merge comparison | **P0** (`structure.md`). The bugs fragment dropped its own item in P0's favour |
| BUG1, BUG2, BUG3, BUG4, BUG5, BUG6 | #246; Getty `_label`; ROR; Wikidata Periods; #394; BNE `closeMatch` | unchanged |
| BUG7 ("STO-2") | the idmap's PREPARE fallback | BUG8 |
| BUG8 | BNE: places on the TimeSpan; a Group with nothing | **two items**: BUG17 and BUG16 |
| BUG9a | Getty: the unbound `lng` | BUG11 |
| BUG9b | WoF: the `mps:` typo and `point[0]` | **two items**: BUG12 and BUG13 |
| BUG9c | GeoNames: `pnames.values()[0]` | BUG14 |
| BUG9d | LC: the deathPlace label | BUG9 |
| BUG9e | DNB: `pn` unbound; `periodOfActivity` | **two items**: BUG28 and BUG29 |
| BUG9f | VIAF: the unbound `what` | BUG23 |
| BUG9g | YPM: the name drop before the Place block | BUG33 |
| BUG10 | BnF: the contentless Description; ORCID: "None Smith" | **two items**: BUG18 (BnF, cited by M12) and BUG15 (ORCID, cited by M14) |
| BUG12a | `merge_place` rewritten for multipolygons | BUG20; the short `shapes` list in the same lines is BUG26 |
| BUG12b | WoF: a real multipolygon | BUG21. The sentence also said it "deletes the dead duplicate-point removal": that is now its own item, BUG43, and the `float` test is BUG44 |
| BUG13 | the "Sort Name" label | BUG22 |
| BUG14 | the BC asymmetry in `merge_activity` | BUG25 |
| BUG16 | Pleiades `guess_type` | BUG36 |
| BUG17 | `llm_label_person_names` | BUG37 |
| BUG11 (once, in P0's list of fixes that need the comparison) | not described in the sentence | BUG19, **by elimination** (the list is now BUG1, BUG5, BUG19, BUG20, BUG22, BUG25, BUG26: the items whose tasks name the merge comparison) |

Elsewhere:

- `architecture.md` AR12 and its task cited "BUG1, BUG10, BUG16" as the
  fixes that touch the `Cleaner`, from another draft numbering. **Not
  settled id by id**: the text now names the current items that edit
  `Cleaner` (BUG1, BUG5, BUG19, and BUG37 if changed).
- `architecture.md` cited the merge comparison as "BUG-M in the bugs
  fragment": now P0.
- `issues.md` and `issues-tasks.md` cited the collector limit as "SEC20b":
  it is SEC43b. They cited the bugs fragment by description only; the ids
  are now written in (IS1 = BUG1, IS2 = BUG5, IS6 and IS7 = BUG19, IS8 =
  BUG20 and BUG21, IS9b = BUG27, IS10 = BUG7, DS2's Pleiades bugs = BUG36).
- `bugs.md` cites P0, P4, P5, P6, M6 and M7: checked, each names the item
  it means. `bugs-tasks.md` names structure items by description; a line
  in its rules now gives their ids.
- The fragments were first named `spec-<area>.md`; every such reference is
  now the file name in this directory.

## Items added at assembly

| Item | From | Recommendation |
|---|---|---|
| BUG46 `lux validate --strict` counts no-schema records as invalid | bugs "not proposed"; `outstanding.md` CP-9 | yes (a message) |
| BUG47 GeoNames and VIAF totals set in code | bugs "not proposed" | don't alone |
| BUG48 `validate_timespans` warns per record | bugs "not proposed" | duplicate of M28 |
| BUG49 Getty: a statement's language is the last short code, a name's the first | the structure writer (M10) | yes, after a count |
| BUG50 Getty: `broader` appended to the row's own `part_of` list | the structure writer | yes (output identical) |
| BUG51 BnF: gender read with `//foaf:gender` from the document root | the structure writer (M12) | yes |
| BUG52 BnF: `transform` returns None for unparseable XML with no event | the structure writer (M12) | yes |
| BUG53 The collector's three `continue`s skip `done.append` | the structure writer (P3) | don't yet; count first |
| BUG54 The nine "merge by id" copies disagree on a member with no id | structure "not proposed" (P4) | not yet; count after P4b and P0b |
| P20 `merge_slice` and `reconcile_slice`: 365 and 250 lines | structure "not proposed" | don't (the rule) |
| M37 `Cleaner.__init__` reads `external["wikimedia"]` unguarded | the architecture writer (AR3) | yes, in M1's PR |
| M38 `QleverMapper.transform`: 512 lines | structure "not proposed" | don't |
| M39 Bare `except:` at 58 sites in mappers, merger, reidentifier | structure "not proposed" | don't as a sweep |
| SEC47 A compressed dump member is inflated whole | security "not proposed" | don't |
| IS28 `PREF_MAP` keeps entries for the three closed datasets | issues "not proposed" | don't alone |

`Cleaner.__init__` opening `metatypes.json` and `yuid_personname.lmdb` was
already M1; only the `wikimedia` read was missing, and is M37. Neither
touches `yuid_personname`'s content or its loader.

**Checked and not written as items, because they no longer hold** (both were
rows of the code-problems list of 2026-12-09, and were dropped as done when
that list was sorted into `docs/reviews/outstanding.md`):

- the division by zero in `sources/oclc/index_loader.py`: the file was
  removed by 147be96d, and its successor guards the division
  (`process/base/index_loader.py:126`);
- the Redis default for a map with no `storeClass`: the default is
  `storage.idmap.postgres.IdMap` (`config.py:795`).

What stayed in the fragments' "Looked at and not proposed" lists are ideas
that were considered and rejected, things checked and found sound, and
pointers to another item.

## Recommended order

One scale across the fragments. Each fragment's own order (its
"Recommended order" or "Dependencies at a glance") gives the detail and the
files that must not be open in two PRs at once.

1. **Answers that cost nothing and unblock the most.** The seven rows of
   "Decisions that assembly raised". The architecture decisions D1 to D9
   (D8 is decided). The closures and status comments in
   `issue-comments.md` (IS19-IS27, DS8, DS12). WP1's first question (the
   licence), and disabling `wikipedia.json` meanwhile.
2. **What was approved is done.** ART-1 (#703) and INF-1 (#704) are merged;
   the third of the architecture items that waited on them can start, each
   first reading the merged diff and striking what it already did.
3. **Security, priority 1**: SEC1 to SEC7. SEC4 before SEC7 and SEC29 (one
   file); SEC26 with SEC4. None changes a record.
4. **The two nets, before anything moves.** P0a then P0b (the merge
   comparison: every merge and `Cleaner` item waits on it). AR1, AR2, then
   AR3 and AR4 (the build chain test). AR12 (the `Cleaner`'s tests) after
   AR2.
5. **Bugs, priority 1.** With no comparison to wait for: BUG2 (Getty
   `_label`), BUG3 (ROR), BUG4 (Wikidata Periods), BUG7's count on
   databox_dev, then BUG6 and BUG7's mapping. After P0: BUG1 (#246), then
   BUG5 (#394).
6. **Small and safe, any time**: P1, P2, M1 with M37, IN1, BUG46, SEC43a,
   SEC38's collector and harvester sites.
7. **Bugs, priority 2**, one file at a time in number order (the table in
   `bugs-tasks.md`), each before the structure move of the same lines.
   **DS1** (ISNI): the source is on main and needs its record.
8. **Security, priority 2**: SEC8 to SEC17 now; SEC18 to SEC20 as
   requirements of DUP-3.2.
9. **One trip to databox_dev for the counts** that several decisions wait
   on: the crawl measurement (SEC43b, IS13, BUG53); the `maps` event counts
   the mapper fixes name; IS14's and IS15's queries; BUG42's and BUG49's
   counts; BUG54's after P4b.
10. **The moves**, each after the fixes in its lines. Merge: P4a, P4b, P5,
    P7, M8a, M8b, M25, one at a time, each compared with P0b. Beside them,
    on other files: M3, M6 (after BUG9), M4 and M5 (one base-class
    approval), M7, P3, P10, P8, P9. Architecture: after INF-1, IN2 to IN8
    and AR8; after ART-1, IN9 to IN18; AR5, AR6, AR7; IN20, AR9, IN21,
    IN22.
11. **New sources and features**: DS2a (after BUG36), IS4, IS5, DS3; DS4
    and DS2b after their decisions.
12. **Priority 3** as convenient. The per-source moves M10 to M18 each wait
    for the bug fixes in their file.
13. **Not to be started**: the items recommended "don't", "leave", "defer"
    or "not now" (AR15 to AR18, IN46, IN56 to IN60, P15, P17, P20, M20,
    M38, M39, BUG37, BUG47, BUG53, BUG54, SEC47, IS28, DS5 to DS7, DS9 to
    DS11, WP3, WP4), unless Rob overrides the recommendation.

Rules that hold across all of it: one item is one PR, straight against
`main`, never stacked; two PRs never edit the same paragraph of a file at
once (each tasks file has a "one file at a time" list); a fix merges before
the move of the same lines, so the move stays byte-identical; nothing edits
a loop in `process/phases/` or a `with timer.stage(...)` block.

## Every item

290 entries. "File" is the review file; the task is in the matching
`-tasks.md`.

### Security (`security.md`, 47 entries)

| Id | Title | Priority | Kind | File |
|---|---|---|---|---|
| SEC1 | The Wikidata sender validates plan rows and the pointer | 1 | fix | `security.md` |
| SEC2 | An S3 key stays below the download directory | 1 | fix | `security.md` |
| SEC3 | The idmap backup pointer is guarded by host | 1 | fix | `security.md` |
| SEC4 | The web runner refuses option-shaped values; no abbreviations | 1 | fix | `security.md` |
| SEC5 | Completion never expands a configuration name | 1 | fix | `security.md` |
| SEC6 | The feed walk stays on the feed's host, with a timeout | 1 | fix | `security.md` |
| SEC7 | `lux serve` always has a token | 1 | fix | `security.md` |
| SEC8 | The QLever token is not logged or put in a URL | 2 | fix | `security.md` |
| SEC9 | The reference graph's port: loopback check | 2 | fix | `security.md` |
| SEC10 | `maxGrowth` and a per-tab diff for the Sheet | 2 | fix | `security.md` |
| SEC11 | A confidence floor and canonical check for AI links | 2 | fix | `security.md` |
| SEC12 | The web token leaves URLs and argv | 2 | fix | `security.md` |
| SEC13 | A feed item's id is checked before it is a line | 2 | fix | `security.md` |
| SEC14 | `WmFetcher` says who it is | 2 | fix | `security.md` |
| SEC15 | Secrets are not written to records or shown | 2 | fix | `security.md` |
| SEC16 | `*Class` paths resolve inside `lux_pipeline` only | 2 | fix | `security.md` |
| SEC17 | A configuration check does not import outside the package | 2 | fix | `security.md` |
| SEC18 | Fetch redirects stay on the host; a record has a size limit | 2 | fix | `security.md` |
| SEC19 | Every HTTP call has a timeout | 2 | fix | `security.md` |
| SEC20 | The base `Fetcher` names itself and retries | 2 | fix | `security.md` |
| SEC21 | A `--file` Wikidata send is checked against the latest plan | 3 | fix | `security.md` |
| SEC22 | `Retry-After` has a ceiling | 3 | fix | `security.md` |
| SEC23 | `BotEdits` reads only Wikidata's API | 3 | fix | `security.md` |
| SEC24 | `lux upload --dry-run` for Wikidata edits | 3 | feature | `security.md` |
| SEC25 | `FileUploader.directory()` checks its path | 3 | fix | `security.md` |
| SEC26 | The web token is not handed to runs | 3 | fix | `security.md` |
| SEC27 | A local override's key is checked | 3 | fix | `security.md` |
| SEC28 | The health stream has a limit and notices a closed client | 3 | fix | `security.md` |
| SEC29 | Cancel checks the pid is the run | 3 | fix | `security.md` |
| SEC30 | The build page follows a step through `full_prefix` | 3 | fix | `security.md` |
| SEC31 | `ArtifactCache` closed on two web paths | 3 | fix | `security.md` |
| SEC32 | `CREATE DATABASE` composed with `sql.Identifier` | 3 | fix | `security.md` |
| SEC33 | `pg-tune --idmap-table` validated | 3 | fix | `security.md` |
| SEC34 | The caches' key column is allow-listed | 3 | fix | `security.md` |
| SEC35 | `pg-tune`'s printed psql lines quote the database | 3 | fix | `security.md` |
| SEC36 | Google credential files must be private | 3 | fix | `security.md` |
| SEC37 | A readable `.env` holding a secret is reported | 3 | fix | `security.md` |
| SEC38 | No bare `except:` around network and record handling | 3 | fix | `security.md` |
| SEC39 | A download has a byte limit | 3 | fix | `security.md` |
| SEC40 | rsync: `--` before the source; `options` retired | 3 | fix | `security.md` |
| SEC41 | `git clone --` | 3 | fix | `security.md` |
| SEC42 | Fetch templates over https | 3 | fix | `security.md` |
| SEC43 | The collector's crawl is bounded | 3 | fix | `security.md` |
| SEC44 | The `activitystreams` source's bare template is explained | 3 | fix (docs) | `security.md` |
| SEC45 | An LMDB input is documented as trusted | 3 | fix (docs) | `security.md` |
| SEC46 | One merger event message is shortened | 3 | fix | `security.md` |
| SEC47 | A compressed member of a dump is inflated whole | 3 | decision (don't) | `security.md` |
| SEC48 | A download checks free space before it starts (added 2026-12-25, in place of SEC39) | 3 | fix | `security.md` |

### Bugs (`bugs.md`, 54 entries)

| Id | Title | Priority | Kind | File |
|---|---|---|---|---|
| BUG1 | A metatype with no YUID is written with `"id": null` (#246) | 1 | fix | `bugs.md` |
| BUG2 | Getty `_label` is never the English preferred term | 1 | fix | `bugs.md` |
| BUG3 | ROR's ISNI and Wikidata equivalents never reach a record | 1 | fix | `bugs.md` |
| BUG4 | Wikidata Periods never get the Period classification | 1 | fix | `bugs.md` |
| BUG5 | YPM place hierarchies are dropped (#394) | 1 | fix | `bugs.md` |
| BUG6 | BNE: `closeMatch` and `seeAlso` become equivalents | 1 | fix | `bugs.md` |
| BUG7 | BNE: dump records without `@graph` map to nothing (#187) | 1 | fix | `bugs.md` |
| BUG8 | After one failed PREPARE the idmap answers None for every key | 2 | fix (**done**, #701) | `bugs.md` |
| BUG9 | LC: a deathPlace with no label takes the birth place's | 2 | fix | `bugs.md` |
| BUG10 | Wikidata Events and Periods get each image twice | 2 | fix | `bugs.md` |
| BUG11 | Getty: empty coordinates drop the Place | 2 | fix | `bugs.md` |
| BUG12 | WoF: `mps:longitude` is paired with `lbl:latitude` | 2 | fix | `bugs.md` |
| BUG13 | WoF: a record with no shape and no point raises | 2 | fix | `bugs.md` |
| BUG14 | GeoNames: the name fallback raises TypeError | 2 | fix | `bugs.md` |
| BUG15 | ORCID: a missing name part is written as "None" | 2 | fix | `bugs.md` |
| BUG16 | BNE: a Group has no handler | 2 | fix | `bugs.md` |
| BUG17 | BNE: birth and death places are put on the TimeSpan | 2 | fix | `bugs.md` |
| BUG18 | BnF: a Description with no content | 2 | fix | `bugs.md` |
| BUG19 | Empty arrays left in records (#170, #247) | 2 | fix | `bugs.md` |
| BUG20 | `merge_place`: a MULTIPOLYGON is "unknown" (#168) | 2 | fix | `bugs.md` |
| BUG21 | WoF: a real multipolygon becomes its bounding box (#168) | 2 | fix | `bugs.md` |
| BUG22 | The alternate-name type is labelled "Sort Name" | 2 | fix | `bugs.md` |
| BUG23 | VIAF: an unknown gender code drops the cluster | 2 | fix | `bugs.md` |
| BUG24 | VIAF's load and mapping depend on the Wikidata datacache | 2 | fix | `bugs.md` |
| BUG25 | `merge_activity`: a BC timespan from a later member can never win | 3 | fix | `bugs.md` |
| BUG26 | `merge_place`: JSON that is not a FeatureCollection leaves `shapes` short | 3 | fix | `bugs.md` |
| BUG27 | A collector date refusal does not constrain the cluster (#162's remainder) | 3 | fix | `bugs.md` |
| BUG28 | DNB: the depiction label reads `pn` before it is bound | 3 | fix | `bugs.md` |
| BUG29 | DNB: `periodOfActivity` works by accident | 3 | fix | `bugs.md` |
| BUG30 | Getty: `broader` is tested on the incoming `rectype` | 3 | fix | `bugs.md` |
| BUG31 | Getty fetcher: a 200 that is not a list returns `{"data": None}` | 3 | fix | `bugs.md` |
| BUG32 | Getty: Ulan and Tgn mappers emit nameless records | 3 | fix | `bugs.md` |
| BUG33 | YPM: a Name's content is read before nameless names are dropped | 3 | fix | `bugs.md` |
| BUG34 | GBIF: a taxon with no rank or no name raises | 3 | fix | `bugs.md` |
| BUG35 | GBIF: the fetcher that adds descriptions is not the configured one | 3 | decision, then fix | `bugs.md` |
| BUG36 | Pleiades: `guess_type` returns classes, `transform` compares strings | 3 | fix | `bugs.md` |
| BUG37 | The person-name label fallback reads an attribute that is never set | 3 | decision (leave) | `bugs.md` |
| BUG38 | VIAF fetcher: no timeout, unbounded redirect recursion | 3 | fix | `bugs.md` |
| BUG39 | Wikidata: `P131` is appended to the row's own `P361` list | 3 | fix (output identical) | `bugs.md` |
| BUG40 | Wikidata: a class with no `process_` method raises | 3 | fix | `bugs.md` |
| BUG41 | Wikidata: `q123` is handled three ways | 3 | fix | `bugs.md` |
| BUG42 | Wikidata `guess_type`: two properties are counted twice | 3 | decision, then fix | `bugs.md` |
| BUG43 | WoF: the duplicate-point removal does nothing | 3 | fix | `bugs.md` |
| BUG44 | WoF: integer coordinates read as "not a polygon" | 3 | fix | `bugs.md` |
| BUG45 | `get_wikidata_qid`: a live API call inside mapping | 3 | move (duplicate of M27) | `bugs.md` |
| BUG46 | `lux validate --strict` counts records with no schema as "invalid" | 3 | fix (no record changes) | `bugs.md` |
| BUG47 | GeoNames and VIAF record totals are numbers in the code | 3 | decision (don't alone) | `bugs.md` |
| BUG48 | `validate_timespans` logs a WARNING per record | 3 | fix, log only (duplicate of M28) | `bugs.md` |
| BUG49 | Getty: the statement's language is the last short code, the name's the first | 3 | fix | `bugs.md` |
| BUG50 | Getty: `broader` is appended to the row's own `part_of` list | 3 | fix (output identical) | `bugs.md` |
| BUG51 | BnF: a Person's gender is read from the whole document | 3 | fix | `bugs.md` |
| BUG52 | BnF: `transform` returns None for XML that does not parse, with no event | 3 | fix (no record changes) | `bugs.md` |
| BUG53 | The collector acquires a refused record again each time it is named | 3 | decision (don't yet) | `bugs.md` |
| BUG54 | The nine "merge by id" copies disagree on a member with no id | 3 | decision (not yet) | `bugs.md` |

### Structure of `process/` and the mappers (`structure.md`, 60 entries)

| Id | Title | Priority | Kind | File |
|---|---|---|---|---|
| P0 | The merge comparison | 1 | feature (test and comparison) | `structure.md` |
| P1 | `Reidentifier`: dead state removed | 1 | move | `structure.md` |
| P2 | The dead `networkmap` chain removed | 1 | move | `structure.md` |
| P3 | `Collector.collect` as methods | 2 | move | `structure.md` |
| P4 | `RecordMerger`: the nine "by id" copies and the five dimension copies | 1 | move | `structure.md` |
| P5 | `merge_activity`: the timespan choice | 2 | move | `structure.md` |
| P6 | `merge_place`: the geometry choice | 3 | move (duplicate of BUG20 with BUG26) | `structure.md` |
| P7 | `Reidentifier.process_entity` as methods | 2 | move | `structure.md` |
| P8 | `IdentifyFiles`: the resolver's temporary files | 2 | move | `structure.md` |
| P9 | `apply_incremental` as its five steps | 2 | move | `structure.md` |
| P10 | The record reconciler | 2 | move | `structure.md` |
| P11 | The orchestrator renamed `RecordReconciler` | 3 | move | `structure.md` |
| P12 | One "already fetched since" check for the harvesters | 3 | move | `structure.md` |
| P13 | `Mapper.__init__`: tables built once | 3 | move | `structure.md` |
| P14 | `_make_datetime`: the date corpus, then `DateParse` | 2 | feature (date corpus), then move | `structure.md` |
| P15 | `ReferenceManager`: `Metatypes` and `DoneRefs` split out | 3 | decision (defer) | `structure.md` |
| P16 | `ValidationTally` | 3 | move | `structure.md` |
| P17 | `Acquirer.acquire`: six mode switches | 3 | decision (leave) | `structure.md` |
| P18 | Build mode and update mode in `ReconcileManager` and `MergeManager` | 2 | move (duplicate of AR7) | `structure.md` |
| P19 | The lifecycle of `process/base/` classes | 3 | fix (docs); session with DUP-3.2 | `structure.md` |
| M1 | `Cleaner` opens its files on first use | 1 | fix (rule; output identical) | `structure.md` |
| M2 | `QleverMapper` reads its idmap terms on first use | 2 | fix (rule; output identical) | `structure.md` |
| M3 | The unit mappers: one walk, one skeleton | 2 | move | `structure.md` |
| M4 | `Mapper.wrap`, and one `guess_type` contract | 2 | move | `structure.md` |
| M5 | `Mapper.drop_impossible_lifespan` | 2 | move | `structure.md` |
| M6 | `LcnafMapper.process_rwo` as methods | 1 | move | `structure.md` |
| M7 | `WdMapper`: tables as class constants, then sections | 2 | move | `structure.md` |
| M8 | `Cleaner.process_names` and `transform` as methods | 2 | move | `structure.md` |
| M9 | Reconcilers' name tables built once | 3 | move | `structure.md` |
| M10 | `GettyMapper`: three helpers and `UlanMapper.transform` | 3 | move | `structure.md` |
| M11 | `DnbMapper`: the home page block, and `handle_person` and `transform` as methods | 3 | move | `structure.md` |
| M12 | `BnfXmlMapper`: `_about` and `_first` | 3 | move | `structure.md` |
| M13 | `BneMapper.handle_person` as methods | 3 | move | `structure.md` |
| M14 | `OrcidMapper.transform` as methods | 3 | move | `structure.md` |
| M15 | `GnMapper.transform` as methods | 3 | move | `structure.md` |
| M16 | `PleiadesMapper.parse_place` as methods | 3 | move | `structure.md` |
| M17 | `WofMapper.transform` as methods | 3 | move | `structure.md` |
| M18 | `RorMapper.transform`: the hand-built TimeSpan, and methods | 3 | move | `structure.md` |
| M19 | `Mapper.language(code)` for three-letter codes | 3 | move | `structure.md` |
| M20 | ORCID's and GeoNames's own XML parsing beside `Mapper.parse_xml` | 3 | decision (no) | `structure.md` |
| M21 | `JapanMapper`: `time_span` narrows the base, and the twin preambles | 3 | move | `structure.md` |
| M22 | `ViafMapper.transform` as methods, and one `source_links` | 3 | move | `structure.md` |
| M23 | The VIAF dump load calls the Wikidata acquirer | 3 | move (duplicate of BUG24) | `structure.md` |
| M24 | The Cleaner's Commons licences through the wikimedia acquirer | 3 | fix | `structure.md` |
| M25 | Small things in the Cleaner | 3 | move | `structure.md` |
| M26 | `Mapper.extract_index_data`'s docstring | 3 | fix, docs (duplicate of IN1) | `structure.md` |
| M27 | `mapper_utils.get_wikidata_qid` | 3 | move | `structure.md` |
| M28 | `validate_timespans` warns once per record | 3 | move (log changes) | `structure.md` |
| M29 | `test_birth_death` has two bodies | 3 | move | `structure.md` |
| M30 | Dead code in `sources/wikidata/` | 3 | move | `structure.md` |
| M31 | `WdLoader` subclasses `WdFetcher` | 3 | move | `structure.md` |
| M32 | Dead tables in `ViafMapper.__init__` | 3 | move | `structure.md` |
| M33 | `YcbaMapper` takes a datacache it never uses | 3 | move | `structure.md` |
| M34 | `IpchMapper` copies the base's `should_merge_*` | 3 | move | `structure.md` |
| M35 | `YulMapper` housekeeping | 3 | move (log changes) | `structure.md` |
| M36 | `wikipedia/loader.py`: `Loader = WpLoader` | 3 | move | `structure.md` |
| P20 | `merge_slice` and `reconcile_slice`: 365 and 250 lines | 3 | decision (don't) | `structure.md` |
| M37 | `Cleaner.__init__` reads `external["wikimedia"]` unguarded | 2 | fix (rule; output identical) | `structure.md` |
| M38 | `QleverMapper.transform`: 512 lines | 3 | decision (don't) | `structure.md` |
| M39 | Bare `except:` in the mappers, the merger and the reidentifier | 3 | decision (don't) | `structure.md` |

### Architecture and infrastructure (`architecture.md`, 82 entries)

| Id | Title | Priority | Kind | File |
|---|---|---|---|---|
| AR1 | Filesystem `IdMap`: identify's write path | 1 | feature | `architecture.md` |
| AR2 | Fixture installation for a chain | 1 | feature (tests) | `architecture.md` |
| AR3 | The build chain test | 1 | feature (tests) | `architecture.md` |
| AR4 | One real child step | 1 | feature (tests) | `architecture.md` |
| AR5a | `Source(dict)` | 2 | move | `architecture.md` |
| AR5b | `Config.global_reconciler` | 2 | move | `architecture.md` |
| AR6a | `TaskManager.check` and `run_workers` | 2 | move | `architecture.md` |
| AR6b | `BUILD_PHASES` in `progress.py` | 3 | move | `architecture.md` |
| AR6c | `ready()`, `lux build --check`, testinstall | 2 | feature | `architecture.md` |
| AR7 | Update-mode managers as subclasses | 2 | move | `architecture.md` |
| AR8 | `SnapshotIdMap` is an `AbstractIdmap`; what arch D adds beyond INF-1 | 3 | feature | `architecture.md` |
| AR9 | Config keys: catalogue, warn, census | 2 | feature | `architecture.md` |
| AR10 | The run record keeps every failed worker | 3 | feature | `architecture.md` |
| AR11 | `lux_pipeline/__init__.py` | 3 | fix | `architecture.md` |
| AR12 | `Cleaner` unit tests | 2 | feature (tests) | `architecture.md` |
| AR13 | Tests: README, markers, the two skips, `sample_config` | 3 | feature (tests) | `architecture.md` |
| AR14 | What a build's artifact check covers | 3 | fix (docs) | `architecture.md` |
| AR15 | A `Phase` registry | 3 | decision (don't) | `architecture.md` |
| AR16 | `AbstractReferenceQueue` | 3 | decision (not now) | `architecture.md` |
| AR17 | Build a source's components on first use | 3 | decision (don't) | `architecture.md` |
| AR18 | `all_configs` as an attribute only | 3 | decision (not now) | `architecture.md` |
| AR19 | The update's export through the build's code | 3 | move (in DUP-4.4 / STRUCT-C2) | `architecture.md` |
| IN1 | Remove the dead TSV "index data" files | 1 | fix | `architecture.md` |
| IN2 | `strict` on `get_multi`; `strict.py` goes | 2 | fix | `architecture.md` |
| IN3 | `portable.py` calls what `AbstractCache` defines | 3 | move | `architecture.md` |
| IN4 | The subsidiary's Redis-era probes and fallbacks | 3 | move | `architecture.md` |
| IN5 | The loader's `hasattr` on its datacache | 3 | move | `architecture.md` |
| IN6 | Fifteen dead guards in `cli/` | 3 | move | `architecture.md` |
| IN7 | "Empty?" and "subsidiary?" asked of the store | 3 | move | `architecture.md` |
| IN8 | Real stores over a fake connection; nine guards go | 3 | move | `architecture.md` |
| IN9 | The build's artifact checks on `ArtifactCache` and `Runs` | 2 | move | `architecture.md` |
| IN10 | `artifact_path` and `index_path` on `Artifact` | 3 | move | `architecture.md` |
| IN11 | One artifact row; no second walk in the web | 2 | move | `architecture.md` |
| IN12 | `Making` for `lux artifact` | 3 | move | `architecture.md` |
| IN13 | `made_from` and `md5s` declared on `ArtifactGenerator` | 3 | move | `architecture.md` |
| IN14 | `Download.record_problems` | 3 | move | `architecture.md` |
| IN15 | `AiResults` uses the configuration's `ArtifactCache` | 3 | move | `architecture.md` |
| IN16 | `package_path` out of `copied.py` | 3 | move | `architecture.md` |
| IN17 | `SheetReader`; the generator owns the tabs | 2 | move | `architecture.md` |
| IN18 | `AiResults`: `LeftOut`, `how()`, the tail functions | 2 | move | `architecture.md` |
| IN19 | `ParentResolver` | 2 | move | `architecture.md` |
| IN20 | `Uris`, inherited by `Config` | 2 | move | `architecture.md` |
| IN21 | Base-record keys as `Config` attributes | 3 | move | `architecture.md` |
| IN22 | `Config.__init__` in three named steps | 2 | move | `architecture.md` |
| IN23 | Schema defaults and tables read, not restated | 3 | move | `architecture.md` |
| IN24 | `TEMPLATES` built from `required` | 3 | move | `architecture.md` |
| IN25 | `config_checks`: one `filed(kind)`; generator attributes | 3 | move | `architecture.md` |
| IN26 | `ConfigCache.get` reads each file once | 3 | fix | `architecture.md` |
| IN27 | `runtime.use_env` through `EnvFile.use` | 3 | move | `architecture.md` |
| IN28 | `InstallationChecks` | 2 | move | `architecture.md` |
| IN29 | No fake `Namespace` in the web | 2 | move | `architecture.md` |
| IN30 | `Uploads` | 2 | move | `architecture.md` |
| IN31 | `ReferenceGraph.update_problems` | 2 | move | `architecture.md` |
| IN32 | `pg_maintain`: expiry scope, token date, formatters | 2 | move | `architecture.md` |
| IN33 | The web server does not import Rich | 3 | move (in an existing plan) | `architecture.md` |
| IN34 | The web's counts do not import `cli/counts.py` | 3 | move (in an existing plan) | `architecture.md` |
| IN35 | `records.py`: `Ref` methods, `sample`, `identity_graph` | 2 | move | `architecture.md` |
| IN36 | The record lookup written once | 2 | move | `architecture.md` |
| IN37 | The web's config area: one `ConfigRecords` a request | 3 | move, one fix | `architecture.md` |
| IN38 | `Runner`: one child environment, one refusal | 3 | move (duplicate of SEC4, SEC26) | `architecture.md` |
| IN39 | Server state on `AppState` | 3 | move | `architecture.md` |
| IN40 | `lux build --dry-run` from the web is not an action | 3 | fix (docs) | `architecture.md` |
| IN41 | `YuidExpiry` | 2 | move | `architecture.md` |
| IN42 | The subsidiary idmap's copies | 2 | move | `architecture.md` |
| IN43 | `_remember` and `_forget` for the idmap's memory cache | 3 | move | `architecture.md` |
| IN44 | The catalogue on `PostgresStorage` | 2 | move | `architecture.md` |
| IN45 | `PooledCache._cursor()` and `_stream()` | 3 | move | `architecture.md` |
| IN46 | `PooledCache.set`'s non-overwrite branch | 3 | decision (not yet) | `architecture.md` |
| IN47 | `storage/lmdb`: the header, `merge_index`, `build_store` | 3 | move (in an existing plan) | `architecture.md` |
| IN48 | `IdMap.index_names` for `pg_tune` | 3 | move | `architecture.md` |
| IN49 | `load_export` removed | 2 | fix | `architecture.md` |
| IN50 | `Loader.child_name` | 3 | move | `architecture.md` |
| IN51 | `_ensure_dsl` and its guards | 3 | move (with the ashmol / mds decision) | `architecture.md` |
| IN52 | One hook signature for `post_process_*` | 3 | move | `architecture.md` |
| IN53 | One registry of containers and formats | 3 | move | `architecture.md` |
| IN54 | Dead `in_url`, `in_path` | 3 | move (with the ashmol / mds decision) | `architecture.md` |
| IN55 | `sniff.py` after D2 | 3 | move | `architecture.md` |
| IN56 | The main configuration directory as a store record | 3 | decision (don't) | `architecture.md` |
| IN57 | `IdMap.set` returns `(old, moved)` | 3 | decision (don't) | `architecture.md` |
| IN58 | One row estimate for caches and maps | 3 | decision (don't) | `architecture.md` |
| IN59 | One byte formatter for the CLI and the web | 3 | decision (don't) | `architecture.md` |
| IN60 | `lux update --step` as a command of its own | 3 | decision (don't) | `architecture.md` |

### Issues, datasets, Wikipedia (`issues.md`, 47 entries)

| Id | Title | Priority | Kind | File |
|---|---|---|---|---|
| DS1 | ISNI: configure the source that is already on main (#244) | 1 | feature | `issues.md` |
| DS2 | Pleiades: finish the source (#109) | 2 | feature | `issues.md` |
| DS3 | Nomenclature for Museum Cataloging: a new source (#4) | 3 | feature | `issues.md` |
| DS4 | BNCF Nuovo soggettario: a new source, after two preconditions (#17) | 3 | feature | `issues.md` |
| DS5 | LIBRIS, Swedish National Library (#1): defer | 3 | decision (defer) | `issues.md` |
| DS6 | Europeana (#5): defer | 3 | decision (defer) | `issues.md` |
| DS7 | KulturNav and SOCH / K-samsök (#10): defer | 3 | decision (defer) | `issues.md` |
| DS8 | Datasets from the Netherlands (#99): close and re-scope | - | close | `issues.md` |
| DS9 | YAGO 4.5 for the Wikidata class guesser (#223): defer, measure first | 3 | decision (defer) | `issues.md` |
| DS10 | National Library of Korea (#228): defer | 3 | decision (defer) | `issues.md` |
| DS11 | CERL Thesaurus (#229): defer | 3 | decision (defer) | `issues.md` |
| DS12 | Van Gogh Worldwide (#97): close | - | close | `issues.md` |
| DS13 | OpenStreetMap (#2): closed 2026-12-25 | - | close (closed 2026-12-25) | `issues.md` |
| DS14 | Bionomia (#8): closed 2026-12-25 | - | close (closed 2026-12-25) | `issues.md` |
| DS15 | GADM (#11): closed 2026-12-25 | - | close (closed 2026-12-25) | `issues.md` |
| IS1 | A metatype node is written with `"id": null` (#246) | 1 | fix (duplicate of BUG1) | `issues.md` |
| IS2 | YPM's place hierarchies are discarded (#394) | 1 | fix (duplicate of BUG5) | `issues.md` |
| IS3 | AAT's exactMatch links (#227): the proposed route does not exist | 1 (once answered) | decision | `issues.md` |
| IS4 | A history of YUID merges (#26) | 2 | feature | `issues.md` |
| IS5 | An opt-in for trusting an existing equivalent (#48) | 2 | feature | `issues.md` |
| IS6 | Empty arrays in exported records (#247) | 3 | fix (duplicate of BUG19) | `issues.md` |
| IS7 | Names losing their classifications (#170) | 3 | close (with BUG19's PR) | `issues.md` |
| IS8 | Polygons lost in place merging (#168) | 3 | fix (duplicate of BUG20, BUG21) | `issues.md` |
| IS9 | Ghost records (#162): close as superseded; one finding remains | 2 | close; its finding a duplicate of BUG27 | `issues.md` |
| IS10 | BNE (#187): done, but subjects may not be mapped | 3 | close after a check (duplicate of BUG7) | `issues.md` |
| IS11 | `super()` instead of explicit parent calls (#60) | 3 | move | `issues.md` |
| IS12 | The dataset template asks for a purpose (#248) | 3 | feature (issue template) | `issues.md` |
| IS13 | A bound on the collector's crawl (#25): ask Rob | 2 | decision, then feature | `issues.md` |
| IS14 | Relationships from cross-class records (#27): ask Rob | 3 | decision, then feature | `issues.md` |
| IS15 | Reconciler order in the configuration (#79): ask Rob | 3 | decision, then feature | `issues.md` |
| IS16 | Set data on works (#250): ask Rob | 1 (once answered) | decision | `issues.md` |
| IS17 | Voting in the merger (#30): keep, no work | 3 | decision (keep open) | `issues.md` |
| IS18 | Wikidata class guessing (#215): keep, no code | 3 | decision (keep open) | `issues.md` |
| IS19 | Japanese authority data (#12): close | - | close | `issues.md` |
| IS20 | Incremental updates (#13): close | - | close | `issues.md` |
| IS21 | Logic error in the reference manager (#197): close | - | close | `issues.md` |
| IS22 | Internal/external as configuration (#209): close | - | close | `issues.md` |
| IS23 | Document the three ways LUX gets data (#211): close | - | close | `issues.md` |
| IS24 | Telling when an AAT reference is a Period (#212): close | - | close | `issues.md` |
| IS25 | CSV copies of the reconciliation indexes (#213): close | - | close | `issues.md` |
| IS26 | Internal/external flag in triples (#218): close | - | close | `issues.md` |
| IS27 | Empty sort name (#249): close | - | close | `issues.md` |
| IS28 | `PREF_MAP` keeps entries for the three closed datasets | 3 | decision (don't) | `issues.md` |
| WP1 | The licence decision, and the inert `wikipedia` source | decides WP2-WP4 | decision | `issues.md` |
| WP2 | Design B: a `wikipedia` source harvested by title, applied by an artifact (only if WP1 is yes; recommended design) | - | feature | `issues.md` |
| WP3 | Design A: leads from the enwiki dump (only if WP1 is yes; not recommended) | - | decision (don't) | `issues.md` |
| WP4 | Design C: an LLM summary (only if WP1 is yes; not recommended as a first step) | - | decision (don't) | `issues.md` |

## Every decision, in one list

The decision tables of the five fragments, joined, in the fragments'
order. A row is one question for Rob, with the writer's recommendation.
An item with no row has no question beyond "approve or not". The rows
that assembly raised are in "Decisions that assembly raised" above and
come first. In the security rows the item is the SEC number; the
architecture rows D1 to D9 are the section "Decisions that unblock the
rest" of `architecture.md` (D8 is decided: ART-1).

| Item | Rob decides | Recommended |
|---|---|---|
| SEC1 | Validate plan rows and the pointer | yes |
| SEC1 | Confirm and record the bucket policy on `wikidata/prod/` | yes (outside the repo) |
| SEC2 | `Transfer.path_problem` (**BASE CLASS**) | yes |
| SEC3 | Host check on the idmap pointer, `--force` to take over | yes |
| SEC3 | `check_canonical` moves to `BaseUploader` (**BASE CLASS**) | yes |
| SEC3 | `lux upload --type idmap` requires `LUX_CANONICAL_IDMAP` | no |
| SEC4 | The runner check; `allow_abbrev=False` on every parser | yes; yes |
| SEC5 | Completion fix; a key outside `KEY_RE` refused at read | yes; later, `config check` first |
| SEC6 | Host check and timeout now, ahead of DUP-3.2; `harvest_hosts` key | now; no key |
| SEC7 | Always a token (minted), or a Unix socket | minted token |
| SEC8 | Redact; bearer header | yes |
| SEC9 | Check the servers' bind; warn or refuse off loopback | check; warn |
| SEC10 | `maxGrowth`; its value for the Sheet | yes; 0.25 to start |
| SEC11 | `minConfidence` value; `maxGrowth` for `ai_links`; `left_out` | Rob and William; 0.5; yes |
| SEC12 | `?token=` at `/login` only; `--token-file` replaces `--token`; no TLS | yes; yes; yes |
| SEC13 | Skip control characters; skip ids outside the namespace | yes; yes after a check |
| SEC14 | Reverse DUP-3.2's "keep the browser User-Agent" | yes |
| SEC15 | Redact `password`; `initialize` writes only the `.env` | yes |
| SEC16 | Classes outside `lux_pipeline`: none, or allowed roots | none |
| SEC17 | Follows 19: the test only, or `extension_roots` | the test only |
| SEC18 | Same-host redirects and `MAX_RECORD_BYTES` in DUP-3.2 | yes |
| SEC19 | Timeouts in DUP-3.2, or four sites now | in DUP-3.2 |
| SEC20 | User-Agent, retries in DUP-3.2; non-JSON body is an error | yes; yes after a count |
| SEC21 | `--file` plan's machine must match the latest plan's | yes |
| SEC22 | `MAX_WAIT` of an hour | yes |
| SEC23 | Check `api`, or drop the key | check |
| SEC24 | A Wikidata `--dry-run` | only if it would be used |
| SEC25 | `directory()` uses `path_problem` | yes |
| SEC26 | Pop the token from child environments | yes |
| SEC27 | Check local override keys | yes |
| SEC28 | Stream limit in DUP-3.8, or health alone now | in DUP-3.8 |
| SEC29 | `pid_is_this_run` | yes |
| SEC30 | `run_events` through `full_prefix` | yes |
| SEC31 | Two `finally` blocks | yes |
| SEC32 | Compose `CREATE DATABASE` | yes |
| SEC33 | Validate `--idmap-table` | yes |
| SEC34 | `KEY_COLUMNS` | yes |
| SEC35 | Quote the database in printed lines | yes |
| SEC36 | Refuse non-private Google files; drop `data_dir` fallbacks | yes, after checking the servers |
| SEC37 | Readable `.env` with a secret: warn or refuse | warn, then refuse |
| SEC38 | Narrow the bare excepts | yes |
| SEC39 | A byte limit on downloads; a per-entry key | class default only |
| SEC40 | `--`; retire rsync `options` | yes; retire |
| SEC41 | `git clone --` | yes |
| SEC42 | https templates; the config-check warning | yes |
| SEC43 | `done` as a set; measure, then limit the crawl | yes; measure first |
| SEC44 | Describe the bare template, or `fetch: null` | null if pages are never refetched |
| SEC45 | A sentence in `docs/modules.md` | yes |
| SEC46 | Shorten one merger message | yes |
| SEC47 | A limit on an inflated dump member | don't |
| BUG1 | AAT-URI fallback or skip; add the missing metatypes to the baseline | fallback; yes |
| BUG2 | yes/no | yes |
| BUG3 | yes/no; ISNI equivalents while ISNI is not a source | yes; yes |
| BUG4 | yes/no; references too | yes; full records only |
| BUG5 | keep both or prefer YPM's; key or fixed rule; lift the only-parent rule | keep both; key; yes |
| BUG6 | drop `closeMatch`/`seeAlso`; `P5024` | drop; drop until defined |
| BUG7 | run the count; then map the dump form or fetch-only | yes; map |
| BUG8 | approved 2026-12-25 | done, PR #701 |
| BUG9 | yes/no | yes, before M6 |
| BUG10 | yes/no | yes |
| BUG11 | yes/no | yes |
| BUG12 | yes/no | yes |
| BUG13 | keep without geometry, or None | keep |
| BUG14 | yes/no | yes |
| BUG15 | one-part names kept or dropped | kept |
| BUG16 | Groups handled or not mapped | handled |
| BUG17 | yes/no | yes |
| BUG18 | yes/no | yes |
| BUG19 | the sweep; a default classification for names left with none | sweep only |
| BUG20 | yes/no | yes |
| BUG21 | multipolygons in the export | after five examples |
| BUG22 | yes/no | yes |
| BUG23 | yes/no; now or with VIAF | yes |
| BUG24 | (a) unconditional or (b) explicit input | (b), with VIAF |
| BUG25 | fix or keep | fix, after P5 |
| BUG26 | yes/no | yes |
| BUG27 | the count; then different-from, leave, or remove the rule | count first |
| BUG28 | yes/no | yes |
| BUG29 | yes/no | yes |
| BUG30 | yes/no | yes |
| BUG31 | yes/no | yes |
| BUG32 | drop nameless records or keep | drop |
| BUG33 | yes/no | yes |
| BUG34 | yes/no | yes |
| BUG35 | configure `GBIFFetcher` or delete it | delete |
| BUG36 | yes/no | yes |
| BUG37 | delete, wire or leave | leave |
| BUG38 | yes/no; here or in DUP-3.2 | yes, with VIAF |
| BUG39 | yes/no | yes |
| BUG40 | yes/no | yes |
| BUG41 | accept lower-case ids or refuse them everywhere | accept |
| BUG42 | was the doubling meant | count; keep, commented |
| BUG43 | delete or apply | delete |
| BUG44 | yes/no | yes, or closed by BUG21 |
| BUG45 | move now or leave with fast (decided at M27, its duplicate) | leave |
| BUG46 | yes/no | yes |
| BUG47 | fix alone, or with STRUCT-D1 / M22 | don't alone |
| BUG48 | decided at M28 | (M28: an event) |
| BUG49 | yes/no; which of the two picks is right | yes, after the count |
| BUG50 | yes/no | yes |
| BUG51 | yes/no | yes |
| BUG52 | yes/no | yes |
| BUG53 | a `refused` set, or leave | don't; count repeats in SEC43b's measurement |
| BUG54 | one guard for all nine copies | not yet; count after P4b and P0b |
| P0 | Where the databox_dev comparison lives; stand-in merged cache or a scratch cache | `~/lux/restore-test/mergecmp.py`; stand-in; yes |
| P2 | Remove `networkmap` from `reconcile_slice`'s signature and one set-up line, or stop at `Reconciler` | remove the whole chain |
| P4 | Extract with every guard variant kept; collapsing is a later, separate fix | yes |
| P6 | Before or after BUG20 | after; closed by it |
| P8, P9 | Touch `IdentityResolver` beyond B1, #699 (attribute rename; `apply_incremental` as steps) | yes, with `day8.sh` and the update test |
| P10 | **BASE CLASS**: `base.Reconciler.debug_graph` a `DebugGraph` | yes |
| P11 | Rename the orchestrator `RecordReconciler` (changes an import and a set-up line in `phases/reconcile.py`) | yes |
| P12 | **BASE CLASS**: `HarvestProtocol.fetched_since` | yes |
| P13 | **BASE CLASS**: `Mapper`'s tables as class attributes; factory flags left | yes |
| P14 | The corpus test (a); `DateParse` (b), against the earlier "leave alone" | a yes; b yes after a |
| P15 | Split `ReferenceManager` (after INF-1) | defer |
| P17 | **BASE CLASS**: `Acquirer.acquire` as four stage methods, moving `timing.stage` blocks whole | leave |
| P18 | Build and update managers as subclasses | decided at AR7 (its duplicate) |
| P20 | Cut the two slice functions | don't |
| P19 | The lifecycle paragraph; **BASE CLASS** `Fetcher.session` lazy | paragraph yes; session with DUP-3.2 |
| M1 | Lazy open of `yuid_personname.lmdb` as well as `metatypes.json` | both |
| M3b | **BASE CLASS**: `UnitMapper.transform` template; the library's validation after its edits | yes |
| M4a | **BASE CLASS**: `Mapper.wrap(identifier, data)` | yes (small gain) |
| M4b | **BASE CLASS**: `Mapper.guess_type(data) -> str or None`; two overrides renamed | yes |
| M5 | **BASE CLASS**: `Mapper.drop_impossible_lifespan(top)` | yes |
| M6 | Wait for BUG9; `_label_text` inside the LC mapper (Rob dropped a cross-source one on 2026-12-23) | wait; yes |
| M9 | **BASE CLASS**: `base.Reconciler.extract_names` builds its table once | yes |
| M10-M18 | Each per-source move after the bug fixes in the same lines | yes |
| M19 | **BASE CLASS**: `Mapper.language(code)` | yes |
| M20 | **BASE CLASS**: `Mapper.parse_xml(xml, on_error=...)` | no |
| M22, M23 | VIAF's future; then (a) or (b), decided at BUG24 (M23's duplicate) | Rob's, pending; (b) |
| M24 | Wikimedia records through `post_mapping` (an output change) | yes |
| M25 | The three AAT literals from the globals | not now |
| M27 | Move `get_wikidata_qid` to `fast`, or delete with `fast` (settles BUG45 too) | move |
| M28 | An event, or add the classes to `time_rectype` | event |
| M37 | `wikimedia` read on first use; a warning or a refusal when the source is missing | yes, in M1's PR; warning |
| M38 | Split `QleverMapper.transform` | don't |
| M39 | Sweep the bare `except:`s | don't as a sweep |
| D1 | `Source`: dict subclass, wrapper, or leave; its module | `class Source(dict)` in `config.py` |
| D2 | Workers build every source, or lazily | keep; measure in AR5a |
| D3 | `strict` on `AbstractIdmap.get_multi` (IN2); `SnapshotIdMap` an `AbstractIdmap` (AR8) | yes to both |
| D4 | `Uris`: inherited by `Config`, held object with four loop lines edited, or leave | inherited; the rename later, if at all |
| D5 | `lux_pipeline/__init__.py` | yes, unless a second distribution installs into the package |
| D6 | End-to-end test in process plus one child step, or a subprocess build | in process plus one child |
| D7 | Catalogue stays open; `SourceCheck` warns; `master` alias and `tester` row go | yes to all |
| D9 | Readiness in `--dry-run`, or a new `--check` | `lux build --check` |
| AR1 | `delete_empty_yuids` declared on `AbstractIdmap` | yes |
| AR5b | Tests set the merged reconciler on `cfgs`, not on a mapper | yes |
| AR7 | Before or after DUP-3.11's `RecordPhaseManager` | before |
| AR13 | Does `lux initialize --samples` stay | ask; parts 1 to 3 do not wait |
| AR14 | A build checks only the artifacts its phases read | don't; one docs sentence |
| AR15 | A `Phase` registry | don't |
| AR16 | `AbstractReferenceQueue` | not now |
| AR17 | Lazy source building | don't |
| AR18 | `all_configs` as an attribute only | not now |
| AR19 | Update export through the build's code | with DUP-4.4 / STRUCT-C2 |
| IN1 | `Mapper.extract_index_data` removed | yes |
| IN3 | `portable_registry` class attribute | yes |
| IN10 | `Config.artifact_path` kept as a property | no |
| IN17 | The generator owns the sheet's parsers; credentials in `process/network/` | yes |
| IN21 | Attributes set from the schema table, or an explicit block | from the table |
| IN26 | `FsCache.get` raises for a non-JSON file | yes, after the check |
| IN29 | With DUP-3.6, or interim functions now | with DUP-3.6 |
| IN30 | The name `Uploads` | yes |
| IN33, IN34 | With DUP-3.7 / DUP-3.6 | yes |
| IN36 | Which rule text, where `lux show` and the web differ | `lux show`'s |
| IN37 | The web page shows derived index keys and local problems | yes |
| IN38 | In SEC4 / SEC26 (its duplicates), or STRUCT-A2b | SEC4 and SEC26 |
| IN39 | Server state on `AppState` | yes, when `web/app.py` is next edited |
| IN40 | Record a web dry run as an action | no; a docs sentence |
| IN41 | `missing_summary` / `missing_member_summary` | move with the class |
| IN46 | Retire `set`'s non-overwrite branch | not yet |
| IN47 | In STRUCT-G1 | yes |
| IN49 | `load_export`: delete, or a DSL entry | delete |
| IN51, IN54 | With the ashmol / mds decision | yes |
| IN52 | One hook signature `(data, identifier=None)` | yes |
| IN56 | Main directory as a store record | don't |
| IN57 | `set` returns `(old, moved)` | don't |
| IN58 | The cache takes the idmap's estimate formula | don't; parameterise only |
| IN59 | One byte formatter | don't |
| IN60 | `update --step` as its own command | don't |
| DS1 | Approve; ISNI's role; `merge_order`; names kept | Equivalents only, no index; 60; as mapped |
| DS2a | Approve enabling Pleiades places; CC BY 3.0 by URI | Yes |
| DS2b | One source or two for the place types; now or later | Two; later is acceptable |
| DS3 | Purpose enough? CC BY 4.0; index or pairs | Yes at priority 3; `reconcile_id` index |
| DS4 | Close matches; purpose; who gets the dump URL | Keep the rule, Wikidata bridge only |
| DS5 | Defer or close #1 | Defer, post the correction |
| DS6 | Defer or close #5 | Defer |
| DS7 | Defer #10; drop SOCH | Defer; SOCH not planned |
| DS8 | Close #99 and re-scope | Close |
| DS9 | Defer #223 with a 50-item measurement; CC BY-SA question | Defer |
| DS10 | Defer #228 | Defer |
| DS11 | Defer #229; write to CERL? | Defer; ask Beinecke for the purpose |
| DS12 | Close #97, or a six-record rule | Close |
| DS14 | Send Bionomia's YPM package links to YPM? | Rob's call |
| IS1 | Drop the node with an event, or AAT URI as id (decided at BUG1, which recommends the AAT URI) | Drop with an event |
| IS2 | Both hierarchies or YPM's only; key per source | Both; per source |
| IS3 | Ask Getty where exactMatch went | Ask; #227 stays open |
| IS4 | **BASE CLASS** `AbstractIdmap`; backup gains a file; CSV or triples; retention | Yes; optional third file; CSV; never expire |
| IS5 | Approve the key; first source; turn on? | Yes; ulan; after comparison |
| IS6 | Approve the sweep | Yes |
| IS7 | Close #170 with IS6; demoted sort names | Close; leave unclassified names as IS6 leaves them |
| IS8 | Approve; cap large geometries? | Yes; measure sizes first |
| IS9 | Close #162; refusals as cluster constraints | Close; yes for dates after measuring |
| IS10 | Close #187 after the check | Yes |
| IS11 | IS11a; IS11b **BASE CLASS** or leave four classes | IS11a yes; leave the four |
| IS12 | Purpose field; relax four required fields | Both |
| IS13 | Hop bound wanted? | Add depth to SEC43b's measurement, then decide |
| IS14 | Cross-class still a problem? | Run the query, then decide |
| IS15 | Does order still matter? | Count blocked events, then decide |
| IS16 | Which field, seen where | Rob |
| IS17 | Keep or close #30 | Keep |
| IS18 | Keep #215; who adds the override | Keep |
| IS19-IS27 | Close each with its comment | Close |
| IS28 | Remove `PREF_MAP`'s `osm`, `gadm`, `bionomia` entries | Don't alone; with the next edit of the table |
| WP1 | Questions 1-7 | Answer 1 first; disable `wikipedia.json` meanwhile |
| WP2 | Only after WP1: client, store, scope | Design B, artifact route |
| WP3 | Only after WP1 | Not now |
| WP4 | Only after WP1 and WP2 | No |

## Not verified, and what did not hold

Each fragment ends with its own "Not verified" list. Across them:

- **Nothing was run.** No count, comparison or build on databox_dev; no
  test suite for this document (it changes no code).
- **The architecture fragment against #701 and #702.** It was written
  before either merged. Its items say "confirm what the approved PR
  already did" and were not re-read against `main` at assembly.
- **The priority 3 `IN` items** are at the reviewers' lines and were not
  re-read by the architecture writer; each task's "Confirm first" is the
  check.
- **Two mappings of old ids could not be settled from the text** (see
  "Cross-references corrected"): "BUG11" in P0's list, taken as BUG19 by
  elimination; and AR12's "BUG1, BUG10, BUG16", replaced by the current
  items that edit `Cleaner`.
- **SUSPECTED on data** (the code is as described; whether any record of
  the shape exists is not known): BUG6, BUG7, BUG26, BUG29, BUG40, BUG44,
  BUG49, BUG51; SEC9 (QLever's bind address). BUG53's claim that a second
  pass cannot accept a record the first refused was read, not run.
- **Did not hold at `2dba8fb9`, so not items:** the `oclc/index_loader.py`
  division by zero and the Redis default (above). Two more rows of
  the code-problems list of 2026-12-09 were found fixed by the bugs writer
  (LC `post_process_json`; the cropped-image case mismatch).
- **The brief for assembly named two ids that do not exist as written**:
  "SEC20b" for the collector limit (it is SEC43b) and a "SEC
  `Runner.check_tail`" item (it is SEC4). Both are corrected above.
- The reviewers' source reports are not in the repository. Where a
  fragment says "per the report", that report was in the coordinator's
  scratch directory on 2026-12-25.
