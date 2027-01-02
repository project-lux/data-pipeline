# Outstanding work

Every piece of work that a review, audit, plan or to-do list in `docs/` asked
for and that is not done, in one place. It was made on 2026-12-25 by sorting
`docs/` into documentation (kept) and lists of work (removed, their open
entries moved here). Each entry was tested against the code first: what was
done or no longer applies was dropped, and is listed in the pull request
that made this file, not here.

The assessment of 2026-12-25 (`assessment-2026-12-25/`, beside this file) is
not repeated here: its items (`SEC`, `BUG`, `M`, `P`, `AR`, `IN`, `IS`, `DS`,
`WP`, ...) stay in its own files. Where an entry here is already specified
there, the entry is a pointer and the assessment's item is the
specification.

**Keeping it current.** A PR that does an entry deletes the entry, its row
in the summary and its line under "Decisions for Rob" in the same PR. An
entry is never ticked or struck through. New work found by a later review
goes in that review's own directory (`docs/reviews/README.md`), and moves
here only when the review is retired.

**153 entries.** 21 of them are another entry's work under a second id (the same line of code found by two documents) and point at it; 16 are specified in full by an item of the assessment and point there.

| Area | Entries |
|---|---|
| Build and phases | 21 |
| Incremental updates | 4 |
| Identity and idmap | 8 |
| Storage | 7 |
| Sources, loaders and mappers | 38 |
| Artifacts | 23 |
| Logs and events | 7 |
| CLI and web | 15 |
| Network and downloads | 4 |
| Tests and samples | 5 |
| Docs | 8 |
| Measurements and operations needing databox_dev or a build server | 13 |

## How to read an entry

- **From** is where the entry came from, so an old reference ("dup 3.2",
  "structure A2b", "code-problems row 9") finds it. Most of those documents
  are removed; `git log --diff-filter=D -- docs/<name>` finds them.
- **Now** was read at commit `5131a487` (main at `ca7c16a9`, after #704) on
  2026-12-25. Line numbers will move: find a symbol by name. A path with no
  leading directory is under `lux_pipeline/`; some entries write it in full.
- pipeline-configs was read at its `main` (`d475f7e`) and not changed.
- Nothing was checked on databox_dev or a build server, and no network call
  was made. **UNVERIFIED** marks what could not be settled from the
  repository.
- **Approved: yes** means Rob approved that entry. Nothing else here is
  approved: an entry that is not marked so is a proposal.
- Sizes: S (a day, covered by tests), M (several modules, or needs care with
  a protected area), L (needs a full-size run to check), or a plain
  estimate.

## Rules for doing an entry

`CLAUDE.md` binds all of them. These were in the removed documents and are
not there word for word:

- One entry is one PR, on a branch from current `main`, against `main`. Never
  stack PRs: where an entry depends on another, wait until that one is merged.
- Confirm the entry before changing anything: run its greps and compare with
  its **Now**. If the code has moved on, stop and report.
- The STRUCT entries are moves. Method bodies move verbatim unless the entry
  says otherwise. Where an entry names a set-up line in a phase file, that
  line and nothing else in the file changes.
- No shim: when a function becomes a method, the function is deleted and
  every caller (package, tests, docs) changes in the same PR. Check with
  `grep -rnw <old name> lux_pipeline tests docs`.
- No STRUCT or DUP entry renames a class a configuration record names.
  Confirm with
  `grep -rn '<ClassName>' ../pipeline-configs/subs ../pipeline-configs/system`
  and say "pipeline-configs: no change" in the PR.
- **BASE CLASS** marks a change to a base class: it needs Rob's approval of
  that entry specifically.
- Tests first; `python -m pytest tests/ -q` with
  `/Users/rs2668/Development/ENV/bin/python`; in a worktree set
  `PYTHONPATH=$PWD`, or a subprocess test imports the main checkout. Fixtures
  from `tests/webui_fixtures.py`.
- Correct each `docs/modules.md` section the change makes wrong in the same
  PR.
- Who writes what (the duplication list's rule, Rob 2026-12-23): **Fable
  writes** where a new base class is designed across code every record
  passes through; **Opus writes, Fable reviews** where the change is
  mechanical but a slip would alter records, ordering or something
  destructive; the rest is Opus with the tests. Each DUP entry says which.
  Nothing in DUP section 4 merges until a databox_dev load or build has
  compared the output.
- Homes (Rob, 2026-12-23): `process/base/` is only for classes a source's
  record instantiates (`*Class`). Clients and transfers live in
  `process/network/`, a module per protocol.
- Order of work the two lists gave, for what is left of them. STRUCT: D1
  when the load comparisons are read; A2b on Rob's go; C3, E3, F2 and G1 as
  convenient (they touch disjoint files); C2 when the MarkLogic export goes.
  DUP: section 1 (drifted copies), section 2 once Rob says "delete" or
  "`old/`" for each, section 3 starting with 3.2 and 3.3, section 4 only
  when a databox_dev build or load can compare the output before and after.
- Not assessed by the duplication list, by decision: `old/`,
  `process/phases/export.py` and `sources/lux/marklogic/` (MarkLogic is being
  dropped), `yuid_personname` and `LlmNameIndexLoader`, the loops in
  `process/phases/` and `with timer.stage(...)` blocks, very long mapper
  functions as such.
- Performance entries (PERF) assume: the build servers are bound by disk
  reads in merge (production ran merge at about 5% cpu against an 8,705 IOPS
  wall; databox_dev's volume is flat at about 3,200 tps), and reconcile is
  bound by round trips to Postgres. Rank a fix by the reads or round trips
  it removes, not by cpu. What was measured is kept in
  `docs/performance-backlog.md` §1 to §2.3.

## Where the ids come from

`<PREFIX>-<the source's own id>`. Where the source had no ids, its entries
were numbered in order; numbers missing from a series are entries that were
done or obsolete.

| Prefix | Source | Now | The id is |
|---|---|---|---|
| `STRUCT-` | `docs/structure-2026-12-24.md` and `docs/structure-2026-12-24-tasks.md`, the structure review (PR #689) | removed | the proposal's own id (`A2b`, `C2`, ...). Ten of its seventeen tasks are merged (A1 #690, A2a #692, A3 #693, B1 #699, B2 #691, C1 #694, D2 #695, E1 #696, E2 #697, F1 #700) |
| `DUP-` | `docs/duplication-2026-12-23.md`, the duplication list (PR #639) | removed | its section number: "dup 3.2" is `DUP-3.2` |
| `CP-` | `docs/code-problems-2026-12-09.md` | removed | its rows in order, table by table: 1 to 9 "Bugs in configured sources and the core", 10 to 18 "Dormant or unconfigured sources that cannot run", 19 to 35 "Dead or unreachable live code", 36 and 37 "Flaky tests", 38 and 39 "Stale comments left on purpose", 40 and 41 "Docs outside the comment pass" |
| `CA-` | `docs/comment-audit-2026-12-08.md` | removed | `<section>.<n>`, counted in order within each of its four sections: 0.1 to 0.22 (the table's rows), 1.1 to 1.26, 2.1 to 2.166 (straight through its subsections), 3.1 to 3.7. Its corrections were made in PRs #486 to #491 and #495 |
| `WS-` | `docs/warning-survey-2026-12-15.md` | removed | the number of its candidate event kind; `WS-F1` is its finding, `WS-M1` its measurement |
| `TODO-` | `docs/to-do.txt`, proposals to Rob for a fresh installation, about 2026-12-07; none was approved in the file | removed | its item number (A.1 is `TODO-1`), a letter for part of an item |
| `DET-` | `docs/determinism-audit.md` | removed; the rules it stated are in `docs/codebase.md`, "Determinism" | its open items in order |
| `PERF-` | `docs/performance-backlog.md` | trimmed to the measurements (§1 to §2.3) | its section number. `PERF-P1` and `PERF-P2` were in no document: the databox_dev plan of 2026-12-17 |
| `BCR-` | `docs/build-comparison-report.md` | removed | "What remains", in order. `docs/changes-report.md` (removed) has no entry of its own: its open item 8.1 is `BCR-1` |
| `INCS-` | `docs/incremental-update-spec.md` | removed; `docs/update.md` describes every step it specified | its step number; `V2` is its version 2 note |
| `INC-` | `docs/incremental.md` | trimmed; the design stays | "What version 1 does not do", in order |
| `IDM-` | `docs/idmap-migration.md` | trimmed | in order |
| `DEV-` | `docs/devbox-install-2026-12-14.md` | cut down to an operator's note for databox_dev | row `n` of its "Summary of what needs fixing"; `S<n>` is item `n` of its "Still to do" |
| `DF-` | `docs/data-files.md` | trimmed; its three tables stay | "Problems found", by number; `DF-6` and `DF-7` were found while sorting |
| `AIA-` | `docs/ai-artifacts.md` | trimmed | `B<n>` is item `n` of "Building it", `O<n>` of "Still open" |
| `SUB-` | about `docs/subsidiary-idmap.md` | kept, unchanged | in order |
| `ARTDOC-` | `docs/artifacts.md` | trimmed | in order. Not `ART-`: `ART-1` is the assessment's `Artifact` class, merged as #703 |
| `SAMPLE-` | `docs/sample_config/` | kept | |
| `IMG-` | `docs/architecture*.png` | kept | |

## Summary

Status: *not started*, *partly done* (the entry says what is done), *unverified*
(could not be checked from the repository). Entries that are the same work
as another, or a pointer to an assessment item, say so in the last column.

| Id | Title | Kind | Status | Approved | Needs |
|---|---|---|---|---|---|
| **Build and phases** | | | | | |
| PERF-P1 | `lux build --remap`: map stored records again without `--clear` | feature | not started | need agreed; no design | Rob: the design |
| PERF-P2 | Portal tags as a set beside merged, not `change` metadata | feature | not started | problem agreed; no design | Rob: where the store lives; a build server |
| PERF-4.8 | merge-refs `claim_member`: no query per cluster | fix | partly done | no | a build server for the comparison |
| PERF-4.3 | `reidentify`: one walk of the record, not two | measurement, then fix | partly done | no | timing figures from a build; a build server |
| BCR-1 | Reference discovery in generations (breadth first, with a barrier) | decision | partly done (unverified part) | no | nothing for the test; Rob and a build server for the rest |
| DET-1 | Reference pop order: a per-generation barrier for the distance frontier | decision, measurement first | partly done | no | databox_dev, two comparable builds; Rob if they differ; same work as BCR-1 |
| DUP-3.11 | The task managers, an update's label, live members, the portal's pool | move | partly done | n/a | Rob for bullet 5 (portal); databox_dev for bullet 2; after AR7 |
| DUP-3.9 | Namespace and class tables | move | partly done | n/a | nothing (Opus writes, Fable reviews) |
| DUP-4.2 | Reconcilers: the vote reconciler and `should_reconcile` | move | not started | n/a | databox_dev; the VIAF half waits on the VIAF decision |
| STRUCT-C3 | Index checks as methods of `LazyIndexes` **BASE CLASS** | move | not started | no | Rob's approval |
| STRUCT-C2 | `ExportFile` for the record and triple files | move | not started | no | Rob's approval and the answer to "when" |
| DUP-4.4 | The update's export restates the build's | move | not started | n/a | databox_dev (an update compared) |
| CA-2.79 | Dead try/except after `except: raise` in the merge of a cluster's members | fix | partly done | n/a | nothing |
| CP-20 | `process/merger.py`: `except: raise` followed by a try/except that cannot be reached | fix | not started | no | nothing (with M39 if approved); same work as CA-2.79 |
| CA-2.47 | "(run-identify.py)" in the reconcile loops | docs | partly done | n/a | as CP-38 |
| CA-2.54 | "run-merge sets it" in the reconcile loop | docs | partly done | n/a | as CP-38 |
| CP-38 | Stale comments in the verbatim loop of `phases/reconcile.py` | docs | not started, on purpose | no | Rob: may comment lines in the verbatim loops be corrected alone; same work as CA-2.47, CA-2.54 |
| CA-2.49 | "the insert_time guard above" in the merge loop | docs | not started | n/a | as CP-38 |
| CA-2.50 | "equivs is a redis set" in the merge loop | docs | not started | n/a | as CP-38 |
| CA-2.52 | Commented-out code in the merge loop | docs | not started | n/a | as CP-38 |
| CP-39 | Stale comments and commented-out code in the verbatim loop of `phases/merge.py` | docs | not started, on purpose | no | as CP-38; same work as CA-2.49, CA-2.50, CA-2.52 |
| **Incremental updates** | | | | | |
| INCS-7 | An Activity Stream of the changes an update makes | feature | not started | yes | Rob: where it is served; INCS-7a for full builds |
| INCS-V2 | Version 2: recompute affected clusters, so an update can split one | feature | not started | no | a design agreed with Rob |
| INC-1 | Changes to external records are logged and not acted on | feature | not started | no | Rob; INCS-V2 |
| INC-2 | An update does not re-tag the portal or patch the distribution stores | feature | not started | no | Rob |
| **Identity and idmap** | | | | | |
| SUB-1 | `idmap_sam` was meant to be a subsidiary of `idmap` and runs as a plain map | measurement, then a fix on the build server | not started (unverified part) | deferred by Rob | Rob; the build server |
| IDM-1 | The old Redis `redirects` database (db 7): find its owner before the instance goes | decision | unverified | n/a | Rob; the build server |
| DUP-2.6 | `IdentityResolver`'s in-memory path | decision | not started | no | Rob's decision |
| CP-29 | `IdentityResolver.fetch_prior` and `apply_assignments` are called by nothing | decision, then fix | partly done | no | AR13's decision on the skipped test; same work as DUP-2.6 |
| CP-26 | `PostgresIdMap._remove` has no callers | decision, then fix | not started | no | Rob: delete, or keep for update v2 |
| CP-30 | `load_diff_pairs` sets a local `prefix_in` that is never used | fix | not started | no | nothing |
| PERF-3.8 | Autovacuum storage parameters on the idmap tables | fix | not started | no | nothing; an operator runs the `ALTER` on each server |
| PERF-3.14 | The snapshot's encode pass on more than one core | feature | not started | no | a current production timing report first |
| **Storage** | | | | | |
| DUP-3.12 | Storage: cache iterators, VACUUM and `clear`, the subsidiary idmap, the distribution store, the sort | move | not started | n/a | databox_dev for bullet 5 |
| DUP-1.9 | The four named caches exist in both back ends and disagree | fix | not started | no | Rob's yes |
| STRUCT-G1 | `KeyFormat` for the distribution store | move | not started | no | Rob's approval |
| PERF-2.2 | `lux pg-tune` sizes `shared_buffers` for a merge that no longer reads Postgres | decision, then fix | not started | no | Rob; ideally a production merge timed at each setting |
| PERF-5.4 | Sampling a record cache by time sorts the whole table | fix | not started | no | nothing (Rob's preference between a and b) |
| PERF-5.1 | `defer_commits` docstring gives the wrong reason | docs | not started | n/a | nothing |
| PERF-3.13 | Leftover tables from removed caches | decision | partly done (unverified part) | n/a | production access; Rob: is a command wanted |
| **Sources, loaders and mappers** | | | | | |
| DUP-2.2 | Source packages with no record in pipeline-configs | decision | not started | no | Rob's decision per package |
| CP-11 | ashmol and mds: delete or fix (the decision IN51 and IN54 wait on) | decision | partly done | no | Rob: delete or fix |
| CP-15 | `sources/artic/`: reads a personal directory, imports a module that is not there | decision | partly done | no | Rob: delete or keep |
| CP-16 | `sources/yale/arches/harvester.py` defines nothing | decision | partly done | no | Rob: is an Arches source planned |
| CA-2.144 | FAST: the "Dormant" docstrings say `transform` returns None; it returns the record | docs | partly done | n/a | nothing for the docstrings; Rob for delete or keep |
| CA-1.26 | Dormant sources: two modules still do not say so | docs | partly done | n/a | nothing |
| DUP-2.4 | `BnfMapper`, the JSON-LD one | decision | not started | no | Rob's decision |
| CP-14 | The JSON-LD `BnfMapper.guess_type` reads an undefined `new` | decision | partly done | no | Rob: delete or keep; same work as DUP-2.4 |
| DEV-20 | VIAF is configured in pipeline-configs though it is off on purpose, and a never-loaded source blocks the build | decision, then a pipeline-configs edit | not started | no | Rob; the build server for the check |
| DEV-7 | VIAF's download answers 403 | decision | see DEV-20 | n/a | see DEV-20 |
| DUP-1.3 | VIAF's code tables are in three places | fix | not started | n/a | Rob: NDL, and the VIAF decision; databox_dev for NDL |
| CP-2 | Pleiades `transform` calls a `parse_concept` that does not exist | fix | not started | no | Rob's yes to BUG36 |
| CP-3 | Pleiades `guess_type` returns classes, `transform` compares strings | fix | not started | no | Rob's yes to BUG36; same work as CP-2 |
| CA-0.18 | Pleiades `transform` calls a missing `parse_concept` | fix | not started | no | Rob's yes to BUG36; same work as CP-2 |
| CP-1 | The person-name label fallback reads an attribute that is never set | decision | not started | no | Rob (BUG37) |
| CA-0.14 | The person-name label fallback reads an attribute that is never set | decision | not started | no | Rob (BUG37); same work as CP-1 |
| TODO-12 | French (any non-English) Wikipedia links are canonicalized to en.wikipedia | fix | not started | no | Rob: drop or keep other languages; databox_dev for the count |
| WS-F1 | bnf's dump has the same record in more than one file: load deadlocks, and which copy wins is a race | measurement, then fix | not started | no | databox_dev; then Rob: which copy wins |
| CA-2.132 | `wikidata/mapper.py`: the `if 0:` block (genre, movement, depicts, subject) | fix | partly done | n/a | nothing |
| CP-32 | `sources/wikidata/mapper.py`: an `if 0:` block | fix | not started | no | nothing (or with M7); same work as CA-2.132 |
| CA-2.158 | `yale/yuag/mapper.py`: the `if False:` block | fix | partly done | n/a | nothing |
| CP-33 | `sources/yale/yuag/mapper.py`: an `if False:` block | fix | not started | no | Rob's word, or M3's approval; same work as CA-2.158 |
| CP-34 | `sources/dnb/mapper.py`: an `isA` statement read and not mapped | decision | not started | no | Rob: is DNB's `isA` wanted |
| CP-35 | `Cleaner`: an unused `my_equivs` and an `elif ... broader: pass` | fix | not started | no | M25's approval |
| CA-2.90 | `Mapper.post_mapping`: the "fix_links killed record" log cannot run | fix | partly done | n/a | nothing |
| CP-23 | `Mapper.post_mapping` logs "fix_links killed record", which cannot happen | fix | not started | no | nothing; same work as CA-2.90 |
| CA-2.98 | `LmdbReconciler.get_keys_like`: a `pass` stub nothing calls | fix | partly done | n/a | nothing |
| CP-25 | `LmdbReconciler.get_keys_like` is a `pass` stub nothing calls | fix | not started | no | nothing; same work as CA-2.98 |
| CA-2.82 | `xpath_ops.py`'s `__main__` demo that makes a network request | fix | partly done | n/a | nothing |
| CP-31 | `process/utils/xpath_ops.py` has a `__main__` demo that makes a network request | fix | not started | no | nothing; same work as CA-2.82 |
| CA-1.5 | `Mapper.extract_index_data`: a hook nothing implements, and a docstring that is stale again | fix | partly done | yes (IN1) | nothing (IN1 is approved) |
| CA-2.145 | `lc/mapper.py`: one leftover question comment | docs | partly done | n/a | nothing |
| STRUCT-D1 | `InputEntry` and `IdentifierRule` out of `Loader` **BASE CLASS** | move | not started | yes | DUP-4.1's ORCID and Wikidata comparisons read; databox_dev |
| DEV-14 | The `graph`, `dict` and `array` containers read a whole file in every worker; Postgres is the OOM killer's victim | fix | partly done (unverified part) | no | Rob: one 10 GB worker, or streaming; sudo on the box |
| DEV-5 | `lux load --type export` with no file reports success having loaded nothing | fix | not started | no | Rob's decision on IN49 |
| DEV-4 | The internal sources have no `export` entry | fix | not started | no | Rob: the export URLs; databox_dev |
| DEV-21 | `"slice": "files"` gives each worker every Nth file up front | feature | not started | no | Rob: worth it or not |
| DEV-19 | A load-fed index cannot be made from a datacache loaded before the index was load-fed | decision | not started | no | Rob |
| **Artifacts** | | | | | |
| ARTDOC-1 | One artifact record both generated and downloaded (publishing) | feature | not started | no | Rob: three questions |
| TODO-1 | Artifacts a new machine cannot make | decision, then fix | partly done | no | Rob; overlaps AR14 |
| TODO-2 | A fresh instance with no access to the Google Sheet | decision | partly done | no | Rob |
| ARTDOC-2 | `rsync` and `s3` downloads for an artifact that is a directory | feature | not started | no | an artifact that needs it |
| ARTDOC-3 | `place_parentheticals`: LCNAF's own place headings, and a Wikidata parent where LC has no heading | feature | not started | no | the build server's `unresolved.tsv`; Rob: worth it or not |
| ARTDOC-4 | Default `maxAgeDays` of a source index | decision / measurement | not started | n/a | Rob; build-server load history |
| ARTDOC-5 | Members the stores were designed for that have not arrived | feature / data | partly done | design names them; not scheduled | the chai task (AIA-B3); Rob: which others |
| AIA-B3 | `class_override` has no record in pipeline-configs | feature | partly done | yes | a chai workflow writing `class_override` rows |
| AIA-B4 | Further processors: name parts and the sort name, descriptive additions, vectors | feature | not started | the pattern, yes | a chai task for each; Rob for the new stores |
| AIA-O1 | Tasks about a merged record | decision | open | n/a | Rob; a first task |
| AIA-O2 | How a record shows AI-made content | decision | partly done | n/a | Rob, with the first descriptive-text processor |
| AIA-O3 | Records that change after the model saw them | decision | open | n/a | Rob |
| ARTDOC-6 | `lib_enhance_places.json` to be done again as an artifact | feature | not started | no | Rob: redo through chai, convert once, or drop |
| DF-7 | `lib_enhance_places.json`: the LLM's place enhancements, to be made again as an artifact | feature | see ARTDOC-6 | no | see ARTDOC-6 |
| ARTDOC-7 | `yuid_personname.lmdb` replaced by parsed names as `record_fixes` rows | feature | not started | no (held) | Rob's go-ahead (held); data keyed by member URI; a build |
| DF-2 | `yuid_personname.lmdb` is keyed by YUID and built by a one-off LLM run | decision | see ARTDOC-7 | no (held) | see ARTDOC-7 |
| DF-5 | Files that exist only because someone made them: the disaster-recovery gap | fix | partly done | n/a | ARTDOC-6 and ARTDOC-7 |
| ARTDOC-9 | `--my-worker` for index artifacts (the merge-only half) | feature | not started | no | a reason |
| STRUCT-E3 | A source index's rows and loader as one class (`IndexOf`) | move | not started | no | Rob's approval and the `write_slice` answer |
| DUP-3.10 | Artifacts: compiled stores, generators, datacache reads, sheets | move | not started | n/a | Rob for bullets 2 (base class) and 4 (sheets) |
| DUP-2.11 | `getty.ReplacementUris`, `getty.SparqlUriJudgments`, `copied.TableFile` | decision | not started | no | Rob's decision |
| TODO-14 | Fixes-sheet rows whose source is `lux` are never applied | fix | unverified | n/a | sheet access (Rob or a curator) |
| TODO-16 | VIAF in `bnf_links` | decision | not decided | no | Rob |
| **Logs and events** | | | | | |
| WS-2 | `maps`: the one mapping warning left out of the event kind | fix | partly done | yes in kind | nothing |
| WS-4 | `refs`: references that cannot be fetched or built, as an event kind | feature | not started | no | Rob's yes to the kind; WS-M1's counts |
| WS-5 | `fixes`: a curator's fix that did not apply, as an event naming the sheet row | feature | not started | no | Rob's yes to the kind |
| WS-6 | Authority disagreements (record's own Wikidata/VIAF id against the reconciler) into `diffs` | feature | not started | no | Rob's approval |
| WS-7 | Merge oddities into `merges` at a lower level | feature | not started | no | WS-M1's counts |
| WS-8 | `loads`: records a load skipped, as an event kind | feature | not started | no | Rob's yes to the kind |
| WS-9 | Names with `None` language or classification | feature | not started | no | nothing |
| **CLI and web** | | | | | |
| STRUCT-A2b | `DetachedRun`: one class for a `lux` command started as a process of its own | move | not started | yes, waiting for go | Rob's go |
| DUP-3.8 | Library logic that lives in `cli/`, and the web's copies | move | partly done | n/a | bullet 1 is STRUCT-A2b; bullet 2 after DUP-3.6 |
| STRUCT-F2 | `RunView` for the web's runs area, and `LogLine` | move | not started | no | Rob's approval and the answer |
| DUP-3.6 | Store-target commands (`Target`, `TargetsHandler`) | move | not started | n/a | nothing (Opus writes, Fable reviews) |
| DUP-3.4 | Which sources does a name select | move | not started | n/a | nothing (Opus writes, Fable reviews) |
| DUP-3.7 | Command metadata: what #698 left | move | partly done | yes | nothing |
| CP-22 | `CommandHandler.process`: the `except NotImplementedError` fallback, with a `print` | fix | not started | no | nothing |
| CP-9 | `lux validate --strict` counts records with no schema as "invalid" | fix | PR #749 open (BUG46 approved 2027-01-01) | no | remove when #749 merges |
| CA-2.38 | Retired script names in `lux export`'s usage text | docs | partly done | n/a | Rob, for the unlisted files |
| DEV-11 | `lux config set --local` refuses while any load runs | fix | not started | no | Rob: which rule |
| DEV-25 | A run killed outright is reported by every command for ever | fix | not started | no | nothing |
| TODO-17b | The web UI's configuration page writes the record's own file, not a local override | feature | not started | no | Rob's yes, and whether local is the web's default |
| TODO-5 | "Zero to dataset" as one path: data-gathering steps in `lux build`, or one numbered list | decision, then feature or docs | partly done | no | Rob; TODO-6 before option (b) |
| TODO-6 | A "ready to build" check | feature | not started | no | AR6c's decision |
| TODO-15 | The remaining legacy root scripts | decision | partly done | no ("assess, don't delete") | Rob: who runs them |
| **Network and downloads** | | | | | |
| DUP-3.2 | One HTTP client | move | written, not on main | yes in substance | Rob: how to land `origin/network-clients` |
| DUP-3.3 | One SPARQL client | move | written, not on main | yes in substance | as DUP-3.2 |
| DEV-9 | rsync stops on the stale links in the Wikimedia mirror's `latest/` | fix | not started | no | Rob: (a) or (b); databox_dev |
| DEV-8 | BNE's downloads answer 403 | fix | unverified | no | network; Rob if the answer is "by hand" |
| **Tests and samples** | | | | | |
| SAMPLE-1 | Decide what `docs/sample_config/` is, then refresh it and move the tests off it | decision, then move + fix | not started | no | Rob: keep `--samples` or drop it |
| TODO-8 | An end-to-end test: initialize → load → index → artifacts → build → export | feature | not started | no | AR1, AR2 (it is AR3) |
| DET-3 | Determinism tested through the pipeline with real data | feature | not started | no | AR3 for part 1; databox_dev for part 2 |
| CP-37 | `test_a_builds_stream_passes_to_the_next_step` is a timing race | fix | not started | no | AR13's approval |
| TODO-17a | The flaky `test_a_builds_stream_passes_to_the_next_step` | fix | not started | no | AR13's approval; same work as CP-37 |
| **Docs** | | | | | |
| SUB-2 | subsidiary-idmap.md still describes a Redis master and a deleted script | docs | not started | n/a | nothing (IN4 covers it) |
| CP-40 | `docs/subsidiary-idmap.md` names `migrate-idmap.py`, which was deleted | docs | not started | n/a | nothing (IN4 covers it); same work as SUB-2 |
| CP-41 | `docs/subsidiary-idmap.md`'s `masterMap` row says the sample `map_idmap.json` is Redis | docs | not started | n/a | nothing (IN4 covers it); same work as SUB-2 |
| DF-6 | data-files.md's tables are out of date in places | docs | not started | n/a | nothing |
| TODO-4 | install.md does not say how to get Python 3.11+ on Ubuntu 22.04 | docs | partly done | no | nothing |
| TODO-11 | install.md as one straight path, with time and disk per step | docs | partly done | no | databox_dev for the numbers |
| DEV-23 | Running one failed slice of a load again is possible, and nothing says how | docs | not started | no | nothing |
| IMG-1 | The architecture diagrams show the 2024 pipeline | docs / decision | not started | n/a | Rob: redraw or remove |
| **Measurements and operations needing databox_dev or a build server** | | | | | |
| DUP-4.1 | Loader DSL: the full-size load comparisons | measurement | partly done | yes | databox_dev, then a build server with the full dumps |
| DUP-4.3 | Mapper helpers: the before-and-after comparison | measurement | code done; the comparison unverified | yes | databox_dev |
| INCS-7a | The churn measurement: does an unchanged record hash the same across two full builds? | measurement, then a decision | partly done | yes | databox_dev, two full builds with #636 |
| PERF-2.1 | Statement-level measurements of a current build | measurement | partly done (unverified part) | n/a | a build on a server with `pg_stat_statements` loaded |
| PERF-4.5 | Reference claim: confirm the fix on a build; the tail and the probes | measurement | partly done (unverified part) | n/a | timing reports from builds after 2026-12-20 |
| PERF-4.9 | More workers on production | measurement | partly done (unverified part) | n/a | the production build server |
| PERF-3.4 | Batched writes for the loaders | measurement, then fix | not started | no | databox_dev (a load timed twice) |
| WS-M1 | Count the warnings by pattern on the build server | measurement | not started | n/a | databox_dev or the build server |
| TODO-3b | How long harvesting pmc, getty_museum and yuag from the start of their streams takes | measurement | not started (unverified part) | no | databox_dev |
| TODO-3c | The full ORCID download and split, and the wikimedia rsync, have never been run on a fresh machine | measurement | unverified | n/a | databox_dev |
| AIA-O4 | Is a full pull fast enough at millions of rows? | measurement | partly done | n/a | chai's database with a large task |
| DEV-S4 | The Postgres settings that need a restart on databox_dev | measurement | unverified | n/a | databox_dev, sudo |
| ARTDOC-8 | Unread files left in the build server's `data_dir` | cleanup, on the build server | unverified | no | the build servers; Rob |

## Decisions for Rob

One list from all the entries, each naming the entries it settles. A
recommendation is given where a source made one.

### Sources

1. **The dormant sources: delete, move to `old/`, or fix, for each.**
   `sources/artic`, `fast`, `nomisma`, `snac`, `homosaurus`, `mds`, `ashmol`,
   `ethan`, `sources/yale/arches` (2,290 lines; no configuration names any).
   DUP-2.2 is the decision; CP-11 (ashmol, mds), CP-15 (artic), CP-16
   (arches: is an Arches source planned?), CA-2.144 (FAST) and CA-1.26 give
   each one's state. Recommended: delete all but FAST. The assessment's IN51
   and IN54 wait on ashmol and mds; BUG45, M27 and M29 on FAST.
2. **The JSON-LD `BnfMapper` and `BnfFetcher`**: delete (recommended: the
   dump is RDF/XML) or `old/`. DUP-2.4, CP-14.
3. **VIAF.** It has been left out of builds on purpose for months. One
   decision settles: `"disabled": true` in pipeline-configs (DEV-20, DEV-7);
   one code table, and whether NDL identifiers are asked for or no longer
   indexed (DUP-1.3); the VIAF half of the vote reconciler (DUP-4.2); VIAF
   in `bnf_links`, where the record's note already says no (TODO-16:
   confirm and close). The assessment's VIAF items (BUG38 and others) wait
   on the same answer.
4. **The carried bugs** are decided in the assessment, not here: BUG36
   (CP-2, CP-3, CA-0.18), BUG37 (CP-1, CA-0.14), BUG46 (CP-9).
5. **DNB's `isA`**: map it as a classification, or delete the read (CP-34).
6. **The two switched-off blocks**: delete, or leave one rationale line
   (CA-2.132 and CP-32, Wikidata's `if 0:`; CA-2.158 and CP-33, YUAG's
   `if False:`). They are also parts of M7 and M3.
7. **Non-English Wikipedia links** (TODO-12): dropped, or kept as their own
   URIs.
8. **bnf's duplicated records** (WS-F1): after the measurement, which copy
   wins.
9. **Pleiades**: is one 10 GB worker acceptable, or are streaming
   containers wanted (DEV-14; the assessment's DS2a assumes the first).
10. **The loader.** Where each Yale unit's export is published (DEV-4); IN49,
    which is DEV-5's fix; whether a free worker should take the next file
    (DEV-21); whether a load-fed index may be built from the datacache
    (DEV-19: or close it, reloading is the answer).

### Identity, the idmap and updates

11. **Code nothing calls**: `IdMap._remove` (CP-26: delete, or keep for
    update version 2); `IdentityResolver`'s in-memory path (DUP-2.6, CP-29:
    move into the tests as the reference, or delete with the skipped test;
    goes with AR13's decision on that test).
12. **`idmap_sam`** (SUB-1): the go-ahead for the checks on the build server,
    then for a fresh subsidiary.
13. **The old Redis `redirects` database** (IDM-1): whose it is, before the
    instance goes.
14. **Updates.** Where the Activity Stream is served and whether its files
    join the manifest (INCS-7); after the churn measurement, per-record
    activities for a full build or one full-refresh activity (INCS-7a); a
    design for version 2, cluster splits (INCS-V2); what a changed external
    record means for an update (INC-1); whether updates carry portal tags
    (INC-2).

### Build and storage

15. **Reference discovery in generations** (BCR-1, DET-1): only if the
    comparison shows the result still depends on order.
16. **`lux build --remap`** (PERF-P1): the design, before any code.
17. **Portal.** Tags as a store beside merged, and where it lives
    (PERF-P2); whether the portal step should be a reference-graph query,
    and whether its workers should be visible (DUP-3.11, bullet 5).
18. **Comment lines inside the verbatim loops** (CP-38, CP-39; CA-2.47,
    CA-2.49, CA-2.50, CA-2.52, CA-2.54): may comment-only lines there be
    corrected in a PR of their own, or only with a change to the loop, as
    `CLAUDE.md` reads now? The same for the two set-up lines of
    `phases/reconcile.py` in DUP-3.9.
19. **`lux pg-tune`'s `shared_buffers` rule**, now that merge reads the
    snapshot (PERF-2.2): keep 1.75 times the idmap, or the 25% floor with
    the rule under a flag.
20. **Leftover tables of removed caches** (PERF-3.13): by hand, or a
    `lux pg-maintain` option.
21. **Workers.** A production build at 32 (PERF-4.9), and a per-phase worker
    setting if merge wants fewer than reconcile.
22. **Sampling a cache by time** (PERF-5.4): no order, or refuse `since` on
    a cache without the index.
23. **New event kinds** `refs`, `fixes`, `loads` (WS-4, WS-5, WS-8): yes or
    no each. WS-6, WS-7 and WS-9 reuse `diffs`, `merges` and `maps` and need
    only approval.

### Structure

24. **STRUCT-A2b** (`DetachedRun`): approved; waiting for the go.
25. **The structure review's other five**: STRUCT-C2 (now, or with the
    removal of the MarkLogic export: recommended with), STRUCT-C3 (two
    methods on `LazyIndexes`, a base class: recommended yes), STRUCT-E3
    (`write_slice` on `IndexLoader`, a base class, or left a function),
    STRUCT-F2 (a class in a web area at all: recommended yes, for `runs`
    only), STRUCT-G1.
26. **The HTTP and SPARQL clients** (DUP-3.2, DUP-3.3): port
    `origin/network-clients` onto main as PRs straight against `main`, or
    rewrite.
27. **The four named caches** (DUP-1.9): yes or no.
28. **Unconfigured Getty generators and `TableFile`** (DUP-2.11): keep for
    Getty's return, or delete with their tests.
29. **Artifacts' duplication** (DUP-3.10): bullet 2's `generate` wrapper on
    `ArtifactGenerator` (a base class); bullet 4, the stores as the only
    checker of sheet rows, which changes what lands in `left_out`.

### Artifacts and AI results

30. **Publishing artifacts** (ARTDOC-1): where, which command, how an
    installation chooses, and the manifest-with-files rule.
31. **A fresh installation**: what it does about `ai_links` (TODO-1);
    whether a build may run with no sheet (TODO-2); data gathering inside
    `lux build`, a `lux bootstrap`, or documentation only (TODO-5).
32. **`place_parentheticals`** (ARTDOC-3): is either extension worth it.
33. **Default `maxAgeDays` of a source index** (ARTDOC-4).
34. **Members the stores were designed for** (ARTDOC-5): which of the
    `part_of` / `broader` removals and bad equivalent links is wanted.
35. **`lib_enhance_places.json`** (ARTDOC-6, DF-7): redo through chai,
    convert the old file once, or drop it.
36. **`yuid_personname`** (ARTDOC-7, DF-2): held by Rob's standing
    instruction; lift the hold or not.
37. **Unread files in the build servers' `data_dir`** (ARTDOC-8): archive
    them.
38. **AI results**: the new stores (`record_additions`, vectors) as they
    arrive (AIA-B4); tasks about a merged record (AIA-O1); how a record
    shows AI-made content (AIA-O2); values made from an older version of a
    record, for the sheet's rows and the caches too (AIA-O3).

### CLI, web, network

39. **"Replaces `<old script>`" lines in the `cli/` docstrings** (CA-2.38):
    the audit listed `export.py`; seven more files have the same kind of
    line. All, or only the listed one?
40. **The remaining root scripts** (TODO-15): `checkDataUpdates.py`,
    `populate-timestamps.py`, `fix-place-cycles.py`, `requirements.txt`.
41. **`lux config set --local` during a load** (DEV-11): which rule.
42. **Web configuration saves as local overrides** (TODO-17b), and whether
    that is the default.
43. **rsync and stale links** (DEV-9): tolerate exit 23, or resolve
    `latest/` to its dated directory. **BNE** (DEV-8), if the answer is
    "fetched by hand".

### Tests and docs

44. **`docs/sample_config/`** (SAMPLE-1; the same decision as the
    assessment's AR13 part 4): keep `lux initialize --samples`, and then
    the samples are a product that tracks the code and moves out of
    `docs/`; or drop it. `CLAUDE.md`'s "(out of date)" is corrected with
    whichever is chosen.
45. **The architecture images** (IMG-1): one redrawn diagram, or none.
46. **The fixes sheet's `lux` rows** (TODO-14): needs Rob or a curator at
    the sheet.
47. **Left from this sort.** (a) The appendix below ("looked at and not
    proposed"): keep it, or should this file hold work only? The assessment
    cites it. (b) `docs/idmap-migration.md`'s "Migration" and "Tools"
    sections are history: cut them, or leave. (c)
    `docs/performance-backlog.md` now holds measurements only: rename it
    (`docs/performance.md`), which means editing twelve lines of
    `pg_tune.py`. (d) `docs/devbox-install-2026-12-14.md` was kept as the
    only operator's note for databox_dev: keep, or move its content
    elsewhere.

## Unverified

Entries whose **Status** or **Needs** says UNVERIFIED, and what else could
not be settled from the repository:

- Needs a server: PERF-2.1, PERF-3.13, PERF-4.5, PERF-4.9, BCR-1, INCS-7a
  (whether the spike files are still on the box), IDM-1, DEV-14 (the
  systemd drop-in), DEV-S4, SUB-1, ARTDOC-8, TODO-3b, TODO-3c, DUP-4.3
  (whether the comparison was run for #658 to #661), DUP-4.1 (`day9.log`
  not read).
- Needs the network or the sheet: DEV-8, TODO-14.
- DUP-3.12 bullet 3: the methods are there; the repeated SQL was not re-read
  line by line.
- CA-2.90: whether `trash_different_from` can return None (the similar log
  at `process/base/mapper.py:389-390`) was not checked; the entry leaves
  those lines.
- CP-26: that nothing outside the repository (a one-off script on the build
  server) calls `IdMap._remove`.
- CP-34: what DNB's `isA` values are.
- TODO-12: whether `wikipedia.org` is in `other_external_matches` in the
  live system record; how many records carry a non-English Wikipedia
  equivalent; whether pipeline-configs' `wikipedia.json` class paths
  (written without the `lux_pipeline.` prefix) still load.
- WS-F1: the deadlock counts are the survey's own (databox_dev,
  2026-12-15). WS-8: line numbers in the per-source loaders were not
  re-derived.
- DET-1, BCR-1: that any order dependence remains is reasoning, not a
  measurement.
- The comment audit's long line lists (its rows 2.135, 2.145, 2.150 to
  2.152, 2.162 to 2.164) were checked by grepping for each audited line's
  text at HEAD, not by reading every surrounding line. The determinism
  audit's 29 "fixed" rows were spot-checked, not re-tested one by one.

## Build and phases

Reconcile, merge, portal and export, their managers, and the references pass.

### PERF-P1. `lux build --remap`: map stored records again without `--clear`

- **From:** not in a document: the databox_dev plan of 2026-12-17
  ("incremental-build findings", agreed with Rob), named in this sorting's
  brief as still to do
- **Kind:** feature
- **Status:** not started. The guard is in (#528): a build that would
  reconcile with changed stores and no full clear is refused unless
  `--force` (`cli/build.py:198-275`: "lux build --clear maps every record
  again ...; --force builds with them as they are").
- **Approved:** the need was agreed 2026-12-17; the design is not written
- **Now:** a record is mapped once, when reconcile first acquires it;
  `post_mapping` applies the entity judgments, rule tables and record fixes
  then. A changed store reaches stored records only through
  `lux build --clear`, which also refetches nothing but empties every
  recordcache. The pieces exist: `Acquirer.acquire(..., cached=False)`
  (`process/base/acquirer.py:130-145`) maps a datacache row without looking
  in the recordcache, `lux reconcile --fresh` uses it for the main loop
  (`process/phases/reconcile.py:284`, "Safe without [a clear], only slower:
  a record already there is mapped again", `cli/reconcile.py:50-54`), and an
  update's reconcile maps its changed records again from the datacache
  (`--work-dir`).
- **To do:** write it up for Rob before coding (CLAUDE.md, "Fit the
  architecture"): `--remap` as a `lux build` option that runs reconcile with
  `--fresh` and without the clear phase, and lets the guard pass. Open
  points to settle in that note: the external records the references pass
  and `collect()` read from their recordcaches are also mapped with the old
  stores, so either those recordcaches are cleared (cheap: they are remapped
  from the datacache, not refetched) or the references pass also runs
  uncached; records no longer in a source stay in its recordcache without a
  clear; which stores' changes need it (`cli/build.py:172-196` compares
  `content_digest`s against the last reconciling build's `run.json`). Tests
  in `tests/test_cli_build.py` beside the guard's; `docs/cli.md` and
  `docs/rebuild.md`.
- **Needs:** Rob's decision on the design.
- **Size:** a few days with the write-up.

### PERF-P2. Portal tags as a set beside merged, not `change` metadata

- **From:** not in a document: the same plan of 2026-12-17, named in this
  sorting's brief as still to do
- **Kind:** feature (a change to what export reads)
- **Status:** not started
- **Approved:** the problem was agreed 2026-12-17; no design
- **Now:** `PortalTagger.set_tags` (`process/phases/portal.py:170-181`)
  writes each reached record's tags with
  `merged.set_metadata(recid, "change", tags)`, a row update per tagged
  record in the merged recordcache, and the MarkLogic and QLever mappers
  read `change` (`PortalTagger.tags`, `:86-88`). Nothing clears a tag: a
  record that falls out of a portal's reach keeps it until merge rewrites
  the record, and a tag change needs a re-export.
- **To do:** a YUID -> tags store beside the merged records, written whole
  by each `lux portal` run (so stale tags cannot survive) and read by the
  exporters in place of `change`. Where it lives is the question for Rob:
  it is a build intermediate like the idmap snapshot (an LMDB under
  `indexes_dir`, read in memory by export) rather than an artifact. The
  exports must come out identical for the same tags: compare an export
  before and after on databox_dev. MarkLogic's export is to be dropped, so
  ask whether only QLever's reader is worth changing.
- **Needs:** Rob's decision; a build server for the comparison.
- **Size:** two to three days.

### PERF-4.8. merge-refs `claim_member`: no query per cluster

- **From:** performance-backlog.md §4.8
- **Kind:** fix
- **Status:** partly done. The existence queries are chunked and the answers
  kept by YUID (`ClusterClaims`, `process/merger.py:33-110`, `CHUNK = 100`,
  `CACHE_SIZE = 20000`). The better option, no query at all, is not done.
- **Approved:** no
- **Now:** the references pass asks for every reference
  (`process/phases/merge.py:349-350`,
  `with timer.stage("claim_member"): (_, claim_src) = claim_member(equivs, key=yuid)`),
  which looks for each internal member in its recordcache. It was 62% of a
  27-minute merge-refs on databox_dev (2026-12-16) and 69% of 8 minutes on
  production.
- **To do:** `ReferenceManager.write_done_refs`
  (`process/reference_manager.py:157`), the one process that already
  resolves each reference's YUID, also works out which internal source, if
  any, owns the cluster (the same rule: the smallest internal member that is
  in its recordcache, batched per source with `identifier = ANY(...)`), and
  writes it as a fourth field of `reference_uris.txt` (now `dist|yuid|uri`).
  `merge_slice`'s references loop reads the field and skips the lookup;
  `iter_done_refs`/`_split_done_ref` parse it, and a file without the field
  fails loudly, as a file without the YUID does now. The loops in
  `process/phases/` are not otherwise edited (CLAUDE.md): the change there
  is the one call. The set of records the references pass builds must be
  identical: compare the merged recordcache's keys and a sample of records
  from a `lux merge` before and after on a build server.
  `docs/modules.md` (merge, reference manager) and `docs/data-files.md`
  (the file's format) change with it. Do it last: the phase is 8-27 minutes.
- **Needs:** a build server for the comparison.
- **Size:** a day or two.

### PERF-4.3. `reidentify`: one walk of the record, not two

- **From:** performance-backlog.md §4.3, step 3 (steps 1 and 2 are in the
  Done table)
- **Kind:** measurement, then fix
- **Status:** partly done. Step 1, the instrumentation, is in (#533:
  `reidentify.collect`, `.lookup`, `.walk`, `.miss`,
  `process/reidentifier.py:136-191`, `:355`). Step 2 (a larger idmap memory
  cache) and the unprepared `get_multi` no longer matter for merge: its
  lookups are the snapshot's, microseconds each.
- **Approved:** no
- **Now:** `Reidentifier._collect_keys` (`process/reidentifier.py:109`)
  walks the whole record to collect the keys to look up, then
  `process_entity` (`:194`, under `_reidentify`, `:350`) walks it again to
  rewrite them; `_node_keys` (`:79`) "MUST stay in step with
  process_entity" (`:85`), and a counter at `:16` exists to catch the two
  drifting apart.
- **To do:** first read `reidentify.collect` against `reidentify.walk` in a
  current build's timing report: both are client cpu, and merge is disk
  bound, so this pays only if together they are a large share of merge's
  cpu-hours. If so: have the first walk keep, for each node it visits, the
  keys it computed (a list in visit order, or a dict by `id(node)`), and
  have the second walk read them instead of recomputing; or make one walk
  that yields nodes and is driven twice. This is merge logic: the change
  must leave every rewritten record identical. Check by running merge over a
  fixed set of records before and after and comparing the merged records
  byte for byte (`tests/test_merge_batch.py` style stubs for the unit
  level; `lux merge --recid` on a build server for real ones).
- **Needs:** timing figures from a build; a build server for the comparison.
- **Size:** a day, most of it the comparison.

### BCR-1. Reference discovery in generations (breadth first, with a barrier)

- **From:** build-comparison-report.md "What remains" 1; changes-report.md §8
  first bullet (CHG-8.1 is this entry). `docs/determinism-audit.md:108-109`
  says the same.
- **Same work as:** DET-1 (the same question, found by two documents). Do them as one: this entry's step 1 test and DET-1's comparison of the `w*.distance` files, then one decision.
- **Kind:** decision (then feature)
- **Status:** partly done, and the reason given for it may be gone.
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
- **Approved:** no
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
- **Needs:** step 1's test needs nothing; the rest needs Rob and a build
  server.
- **Size:** the test: half a day. Generations: a week.

### DET-1. Reference pop order: a per-generation barrier for the distance frontier

- **From:** `docs/determinism-audit.md` "Still open", first bullet
- **Same work as:** BCR-1, which has the fuller account of what has changed since and the stub-queue test. One decision for both.
- **Kind:** decision, measurement first
- **Status:** partly done. The queue is no longer popped at random: `storage/idmap/postgres.py:1919-1953` (`popitems`) claims "Nearest first, through the (dist, uri) index, from where this process's last claim ended" (`_claim_from`, `:1955-1991`, `ORDER BY dist, uri LIMIT %s FOR UPDATE SKIP LOCKED`; 3c6fe211). Distances are merged min-wise (`ReferenceManager`, `process/reference_manager.py:440-462`, `all_refs.merge_refs`), and a done reference found again at a shorter distance is re-queued (`to_undone`). It is still not a barrier between generations: workers claim concurrently, each with its own cursor, so a reference can be processed at distance d+1 before the path that gives it d is found. Without the claim index (`_popitems_unordered`, `:1993`) the order is arbitrary.
- **Approved:** no ("Assessed as best done inside the task manager, where the per-generation barrier has a natural home")
- **Now:** the residual risk as the audit states it: "a concept discovered at distance `max_distance+1` in one exploration order and `max_distance` in another can still differ between builds in pathological graphs". Because a shorter distance re-queues a done reference, the case left is narrower than when written: a reference dropped beyond `max_distance` is dropped again only if no shorter path is ever found, which does not depend on order. Whether any order dependence remains has not been shown.
- **To do:** measure before building anything. Each reconcile worker writes the references it dropped beyond `max_distance` to `w<n>.distance` (`progress.py:540-543`; PR #396). On databox_dev, take two builds of the same inputs (or two `lux reconcile` runs with different `--max-workers`), union and sort each run's `w*.distance`, and diff; also diff the sets of recordcache keys. If identical: close this, and say in `docs/modules.md` (reference manager section) why order does not matter. If not: specify the barrier (the reference phase of `ReconcileManager` processes all of distance d before claiming d+1: a condition in `_claim_from` on `dist <= current generation` plus a driver-side advance when the generation drains), which changes reconcile's reference loop and so needs Rob's approval as a behaviour change. The assessment's AR16 (`AbstractReferenceQueue`, "not now") is where a queue interface would be declared.
- **Needs:** databox_dev, two comparable builds; Rob's decision if a difference is found
- **Size:** measurement an hour once two runs exist

### DUP-3.11. The task managers, an update's label, live members, the portal's pool

- **From:** `docs/duplication-2026-12-23.md` 3.11 (five bullets).
  Assessment: AR7 "before dup 3.11's `RecordPhaseManager`"; AR6a and AR5a
  touch `_task_manager.py` before "dup 3.11's helpers".
- **Kind:** move; the portal bullet is a decision
- **Status:** partly done. Done: `UpdateWork` exists as
  `process/update/work.py` `WorkDir(WorkFiles)` (#633, #690): the file-name
  constants (`:26-37`), `read(name, missing=)` / `write`, `merge_list`,
  `deleted_clusters`, `time_label` / `label`; `CHANGES_FILE` is gone from
  `tasks/reconcile_task.py` (`:113` reads `WorkDir.CHANGES`); the strict
  chunked lookup is `UpdateStep.yuids_of` / `members_of`
  (`process/update/base.py:88-108`). `snapshot_held` is gone (#694:
  `PortalTagger.run` asks `IdmapSnapshot.usable_path`).
  `AbstractIdmap.is_token` exists (`storage/idmap/abstract.py:222`).
- **Approved:** n/a; the portal question is Rob's.
- **Now / To do:**
  1. **The run label** `%Y-%m-%d-%H%M%S` is still written four times:
     `progress.py:722` (`Runs.default_prefix`; parsed at `:643`),
     `process/update/work.py:96` (`WorkDir.time_label`),
     `process/tasks/export_task.py:90` (`baseline_label`),
     `cli/backup.py:143`. One constant and formatter in `progress.py`.
  2. **`ReconcileManager` and `MergeManager`**
     (`process/tasks/reconcile_task.py:127-215`, `merge_task.py:77-180`)
     share `recid` parsing, the single worker for a list, `unsliced`
     (`:167`, `:114`), `hide_idle_workers`, `maybe_add` (`:180`, `:132`),
     `names`, the errors in `check` ("Can only build individual records from
     a single source"), `work_dir` handling and
     `recids_by_source[name][n::self.max_workers]` (`reconcile_task.py:257`,
     `merge_task.py:259`). Owner: a `RecordPhaseManager(TaskManager)` base.
     The `select_sources` functions in `process/phases/reconcile.py:34` and
     `merge.py:42` are set-up, not the loops, and share name validation and
     order. **Source order decides processing order and must be kept
     exactly.** About 90 lines. The assessment's AR7 (update-mode managers
     as subclasses) goes first, so this base is written once.
  3. **`TaskManager` helpers**: "append if not there" in seven managers
     (`refetch_task.py:65`, `validate_task.py:82`, `load_task.py:73`,
     `export_task.py:231`, `reconcile_task.py:189`, `merge_task.py:141`,
     `harvest_task.py:104`; the base `maybe_add`, `_task_manager.py:254`,
     does not de-duplicate); `self.sources[n::self.max_workers]` in four
     (`upload_task.py:73`, `download_task.py:57`, `harvest_task.py:171`,
     `export_task.py:296`); capping workers to `len(self.sources)` in four
     (`download_task.py:72-75`, `export_task.py:255-256`,
     `harvest_task.py:133`, `upload_task.py:87-88`); `summary()` summing
     count dicts in three; "unsliced when one worker" rebuilt in export,
     validate and refetch. Owner: `add_source`, `my_share(n, items)`,
     `cap_workers`, `sum_results(keys)` on `TaskManager`. About 60 lines.
  4. **Members of a YUID without update tokens**: `UpdateStep.members_of`
     uses `AbstractIdmap.is_token`; the test `m.startswith("__") and
     m.endswith("__")` is still written out at
     `process/identity_resolver.py:79, 1391, 1592` and `records.py:411`.
     Owner: `AbstractIdmap.live_members(yuids)` (strict lookup, tokens
     left out), or at the least `is_token` at the four sites. Identify
     logic: the helper only, results identical.
  5. **Portal.** `PortalTagger.parallel` runs its own `ProcessPoolExecutor`
     (`process/phases/portal.py:183-188`), so its workers have no log,
     status or run files; `process/tasks/index_task.py:161` has another.
     Three walkers find "the ids a record references"
     (`process/reference_manager.py:492` and `:578`, with `SKIP_PROPS`
     `:17`; `process/phases/portal.py:91-104`, with `SKIP_KEYS` `:52`, the
     same three names). Portal's hop walk is the reachability the reference
     graph already answers: **an architect's question before any code**
     (should the portal step be a reference-graph query). The structure
     review's C1 option (b), a `PortalManager(TaskManager)` whose workers
     get logs (a multi-pass manager: **BASE CLASS**), is the follow-up if
     Rob wants the portal's workers visible.
- **Needs:** Rob's answer for bullet 5 (then **Fable writes** it). Bullet
  2: **Opus writes, Fable reviews**, with a databox_dev reconcile and merge
  of a small source set compared. Bullets 1, 3: Opus, tests. Bullet 4:
  Opus, Fable reviews.
- **Size:** M; one PR per bullet.

### DUP-3.9. Namespace and class tables

- **From:** `docs/duplication-2026-12-23.md` 3.9, fourth bullet.
- **Kind:** move
- **Status:** partly done. Done: the component table (#643,
  `config_schema.COMPONENTS` `:140`), the settings table (`31009692`,
  `config_schema.SETTINGS` `:314`, `Config.settle_settings`), the record
  kinds (`24dbfd3e`, `config_schema.RECORDS` `:57`), all on main through
  #657; and of this bullet, the "is this key typed" rule: one
  `AbstractIdmap._typed_key` (`storage/idmap/abstract.py:287`, #704's
  commit `135314f0`), called by the Postgres, filesystem and subsidiary
  maps.
- **Approved:** n/a
- **Now:**
  - the internal-namespace tuple is built five times:
    `process/reference_manager.py:40` (`internal_uris`) and `:570-572`,
    `process/merger.py:69` (`ClusterClaims.namespaces`),
    `process/reidentifier.py:29` (`ignore_ns`),
    `storage/idmap/snapshot.py:125`, and by loop in
    `process/reconciler.py:96`;
  - the sixteen classes: `ok_record_types` (config), `RECORD_CLASSES`
    (`artifacts/ai_classes.py:28`), `PREFIX_BY_TYPE`
    (`sources/lux/qlever/mapper.py:31`), `SCHEMA_FILES` / `SCHEMA_ALIASES`
    (`process/validator.py:13, 25`);
  - "3… is AAT, Q… is Wikidata, http is a URI": `config.py:767-772`,
    `process/reidentifier.py:46-52`, `process/phases/reconcile.py:52, 57`
    (the last is set-up in a phase file: not edited without Rob's yes);
  - `RecordMerger.should_merge` (`process/merger.py:1287-1304`) hand-rolls
    `Config.source_config`;
  - `RELATIONS` is at `artifacts/ai_links.py:25` and
    `artifacts/stores/pairs.py:26`.
- **To do:** `Config.internal_namespaces` (a tuple, in configuration
  order), read by the five; one table of the record classes with their
  prefix and schema file, read by the four; one "what kind of identifier is
  this global" helper on `Config`; `should_merge` calls
  `self.configs.source_config`; one `RELATIONS`. Tests first: the tuples
  the reidentifier and the merger get today, element for element, in order.
- **Needs:** **Opus writes, Fable reviews** (the reidentifier and merger
  must get the same tuples in the same order). No configuration change.
- **Size:** S to M.

### DUP-4.2. Reconcilers: the vote reconciler and `should_reconcile`

- **From:** `docs/duplication-2026-12-23.md` 4.2 ("[checked]").
- **Kind:** move (of reconcile logic)
- **Status:** not started
- **Approved:** n/a. CLAUDE.md: no behaviour change to reconcile logic
  unless that is the change; this is a verbatim move.
- **Now:** `WdReconciler.reconcile` (`sources/wikidata/reconciler.py:25-103`)
  and `ViafReconciler.reconcile` (`sources/oclc/reconciler.py:44-136`) are
  one method: they differ in the truth marker (`wikidata.org/` against
  `/viaf/`), in log wording ("WD:" / "Wikidata value ..." against "VIAF:" /
  "VIAF value ..."), and in Wikidata alone dropping `viaf:` and `geonames:`
  votes. `should_reconcile` has four near copies:
  `sources/lc/reconciler.py:5` (`LcshReconciler`) and `:34`
  (`LcnafReconciler`), `sources/getty/reconciler.py:43` (`AatReconciler`)
  and `:70` (`UlanReconciler`), differing in the type list and a URI
  prefix. `process/base/reconciler.py` has no `truth_marker`,
  `reconcile_types` or `already_prefix`.
- **To do:**
  1. Tests first, pinning both vote reconcilers and the four
     `should_reconcile`s on fixed records (each branch: truth present and
     agreeing, present and disagreeing, absent; the dropped prefixes).
  2. A vote reconciler in `process/base/reconciler.py` with `truth_marker`,
     `ext_hash` and `distrusted_prefixes = ()` class attributes; the two
     sources subclass it. Log wording per class attribute, unchanged.
     About 90 lines.
  3. `reconcile_types` and `already_prefix` class attributes on
     `LmdbReconciler` for the four. About 60 lines.
  4. A reconcile run compared after it. `lux reconcile --source ycba` is
     not deterministic from run to run even on main (two main runs differed
     by 32 lines in 166k): compare against the spread between two main
     runs, not for byte identity.
- **Needs:** databox_dev. **Opus writes, Fable reviews.** The VIAF half
  waits with Rob's VIAF decision (see DUP-1.3). Class paths
  (`sources.wikidata.reconciler.WdReconciler`,
  `sources.oclc.reconciler.ViafReconciler`, the LC and Getty ones) do not
  change.
- **Size:** M.

### STRUCT-C3. Index checks as methods of `LazyIndexes` **BASE CLASS**

- **From:** `docs/structure-2026-12-24.md` C3; tasks "C3. Index checks on
  `LazyIndexes`".
- **Kind:** move
- **Status:** not started
- **Approved:** no. Decision asked: two new methods on `LazyIndexes` (a base
  class; recommended yes).
- **Now:** `process/base/reconciler.py` has `INDEX_KINDS` (`:354`) and four
  module functions: `index_unusable(cache, name)` (`:357`),
  `reconciler_indexes(cfgs)` (`:370`), `unusable_indexes(cfgs)` (`:389`),
  `skip_unusable_indexes(reconcilers, cfgs)` (`:405-426`). The last reaches
  into each reconciler's private state from outside:
  `r._ensure_index_state()`, `r._index_paths.get(which)`,
  `r._indexes.get(which) is not _UNOPENED`, `r._indexes[which] = None`.
  Callers: `process/reconciler.py:32-35` (`skip_unusable_indexes`);
  `process/tasks/reconcile_task.py:58-59` (import), `:93-94`
  (`reconcile_files`: `reconciler_indexes` and `index_unusable`; **a caller
  the review did not list**, it came with the pinned-files work), `:222`
  (`ReconcileManager.check_indexes`: `unusable_indexes`);
  `tests/test_index_artifacts.py:23-24, 252-283`. Since #703 an artifact is
  an object (`artifacts/artifact.py:90` `Artifact`, with `entry` `:127` and
  `stale()` `:320`), which `index_unusable` already uses
  (`cache.artifact(name, check_sources=False)`).
- **To do:**
  1. Tests: `tests/test_index_artifacts.py` to the methods; the same
     results, word for word.
  2. `index_unusable` is a question about one artifact. The review put it on
     `ArtifactCache.unusable(name)`; at HEAD the nearer home is the object:
     `Artifact.unusable()` (why it cannot be reconciled against, or None; a
     stand-in is usable), with `ArtifactCache.unusable(name)` a one-line
     call if the callers read better with it. Say which in the PR.
  3. `LazyIndexes.configured_indexes(cfgs)` (classmethod): today's
     `reconciler_indexes`.
  4. `LazyIndexes.skip_unusable(cache, artifacts)`: does to itself what
     `skip_unusable_indexes` does from outside; returns `[(source, which,
     artifact)]` for this reconciler. `process/reconciler.py` loops over its
     reconcilers and calls it on each that is a `LazyIndexes`.
  5. `ReconcileManager.unusable_indexes()` (today's function; its callers
     are `check_indexes` and the test). `reconcile_files` calls
     `LazyIndexes.configured_indexes` and the artifact's `unusable`.
  6. Delete the four functions.
  - Must stay identical: which indexes are skipped or refused, and the
    messages. No existing method of `LazyIndexes` changes.
  - Docs: `docs/modules.md` "`process/tasks/reconcile_task.py`,
    `cli/reconcile.py`", "`artifacts/indexes.py`, ...".
- **Needs:** Rob's approval (base class).
- **Size:** S. Reconcile set-up, not reconcile logic.

### STRUCT-C2. `ExportFile` for the record and triple files

- **From:** `docs/structure-2026-12-24.md` C2; tasks "C2. `ExportFile`".
- **Kind:** move
- **Status:** not started
- **Approved:** no. Decision asked: now, or with the removal of the
  MarkLogic export (recommended: with the removal).
- **Now:** `process/phases/export.py` has `TripleFile` (`:216`, a class:
  path, open, write, counts; subclasses `RefsFile` `:266`, `NtFile` `:287`)
  for the N-Triples files, and module functions for the other files:
  `EXTENSIONS` (`:78`), `export_stem` (`:85`), `export_path(out_dir, stem,
  fmt, gz, my_slice, max_slice)` (`:92`), `stale_patterns(out_dir, stem,
  fmt)` (`:100`), `_open(fn, gz, gzip_level)` (`:110`), `_line(fmt, key,
  text)` (`:116`). `export_used` (`:394`; `:419-442`) and
  `export_cache_slice` (`:508`; `:531-545`) each write "open, write lines,
  remove the file when empty, log". `out_dir`, `fmt`, `gz`, `gzip_level`
  travel together through five functions and `ExportManager`
  (`process/tasks/export_task.py`: `plan_stores` `:260`, `outputs` `:280`,
  `_gzip_kw` `:298`, `clear_stale` `:374-399`). `export_slice` (`:124`, the
  MarkLogic loop, **not to be edited**) calls `export_path` (`:158`) and
  `_open` (`:168`) in its body.
- **To do:**
  1. Tests: `tests/test_export_*.py` unchanged in meaning; add unit tests of
     `ExportFile` (the name for each format, sliced and unsliced, gz and not;
     the stale globs; an empty file removed on exit).
  2. In `process/phases/export.py`:

     ```python
     class ExportFile:
         def __init__(self, out_dir, stem, fmt, gz=True, gzip_level=GZIP_LEVEL,
                      my_slice=-1, max_slice=-1): ...
         @staticmethod
         def stem(source, cache, mapper=None, used=False): ...
         @property
         def path(self): ...
         def stale_patterns(self): ...
         def __enter__(self): ...
         def __exit__(self, *exc): ...      # closes; removes the file when nothing was written
         def write(self, key, text): ...    # the jsonl or tabjson line
     ```

     `TripleFile(ExportFile)` keeps `lines(rec)` and its counts.
     `ExportManager.outputs` returns `ExportFile`s.
  3. If done before the MarkLogic export is removed: `export_path` and
     `_open` stay as they are for `export_slice` alone (two ways to name a
     file for a few months). If done with the removal: they go in the same
     PR that removes `export_slice`.
  - Must stay byte-identical: every file name and every line written.
    `export_triples_slice`'s loop (`:312`) and its `timer.stage` blocks are
    not edited.
  - Docs: `docs/modules.md` "`process/phases/export.py`",
    "`process/tasks/export_task.py`, `cli/export.py`".
  - Assessment: AR19 lands here and in DUP-4.4 (add as a test the drift it
    confirmed: the event key for a row with no `yuid`,
    `process/update/export.py:312` against `process/phases/export.py`'s
    `row_key`).
- **Needs:** Rob's approval and the answer to "when". MarkLogic is to be
  dropped "in the next few months" (Rob, 2026-12-22).
- **Size:** S; one module and its manager.

### DUP-4.4. The update's export restates the build's

- **From:** `docs/duplication-2026-12-23.md` 4.4. Assessment AR19 "lands in
  dup 4.4 / C2".
- **Kind:** move
- **Status:** not started
- **Approved:** n/a; the MarkLogic half waits for MarkLogic to go.
- **Now:** `process/update/export.py:309-321` (`marklogic_line`) and
  `:323-334` (`discovery_lines`) restate the per-record steps of
  `process/phases/export.py` (`export_slice`'s loop; `TripleFile.write`,
  `NtFile` `:287`), with small drift: the event key
  (`uuid_of(yuid)`, `update/export.py:312, 332`, against `row_key(rec)`,
  `phases/export.py:449`), and the update always hands the mapper a deep
  copy (`update/export.py:266, 272`).
- **To do:** the QLever half: `NtFile.lines` made callable without a file
  (a static or class method taking the mapper and the row), called by both;
  one event wording and key. The MarkLogic half goes when
  `export_slice` goes (with STRUCT-C2). Tests first, including AR19's: the
  event key for a row with no `yuid` is the same from both. Output must be
  byte-identical (`tests/test_update_export.py`, `tests/test_export_*.py`).
  `export_triples_slice`'s loop and `timer.stage` blocks are not edited.
- **Needs:** **Opus writes, Fable reviews.** An update on databox_dev
  compared (the update test of #633).
- **Size:** S for the QLever half.

### CA-2.79. Dead try/except after `except: raise` in the merge of a cluster's members

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/*.py`, `merger.py:179-187, 253, 261, 285, 740, 814, 1134-1136, 1150-1153` (Noisy: dead try/except, prints, a stale FIXME; [REMOVE]). The same block is the `process/merger.py:179-187` row of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code)
- **Status:** partly done. #495 removed the commented prints and the stale FIXME (`git show 59178252 -- lux_pipeline/process/merger.py`; `grep -n -E '# *print|^\s*print' process/merger.py` finds nothing). The dead try/except is still there.
- **Approved:** n/a
- **Now:** `process/merger.py:401-409`:
  ```python
  try:
      # This returns record, but it's mutated directly so no need to assign it
      self.merger.merge(record, ext_rec2)
  except:
      raise
      try:
          logger.error(f"****** Failed to merge {record['data']['id']}")
      except:
          logger.error(f"****** Failed to merge {to_do}")
  ```
- **To do:** replace the nine lines with the comment and the bare call `self.merger.merge(record, ext_rec2)`. Behaviour is identical (the handler only re-raises). It is not inside a `with timer.stage(...)` block in this method, but check whether the caller in `phases/merge.py` wraps the call in one before treating it as free to edit. `python -m pytest tests/test_merge_batch.py tests/test_determinism_fixes.py -q` before and after.
- **Needs:** nothing. The same code as CP-20; M39 in `docs/reviews/assessment-2026-12-25/structure.md` (bare `except:`) edits the same file.
- **Size:** minutes.

### CP-20. `process/merger.py`: `except: raise` followed by a try/except that cannot be reached

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 2 (`process/merger.py:179-187`); the same lines as part of CA-2.79.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no ("Harmless. Each one is left in place.")
- **Now:** `process/merger.py:401-409`: `try: self.merger.merge(record, ext_rec2)` / `except: raise` / then an unreachable `try: logger.error(f"****** Failed to merge {record['data']['id']}") except: logger.error(f"****** Failed to merge {to_do}")`.
- **To do:** the same lines as **CA-2.79** below, where the edit is specified (the nine lines become the bare call `self.merger.merge(record, ext_rec2)`; behaviour identical). `to_do` in the dead branch is P2's subject in `docs/reviews/assessment-2026-12-25/structure.md` (the dead `networkmap` chain): do not remove the parameter here.
- **Needs:** nothing. Do it with M39 (bare `except:` in the mappers, the merger and the reidentifier, `structure.md`) if that is approved, so the file is edited once.
- **Size:** five lines.

### CA-2.47. "(run-identify.py)" in the reconcile loops

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/reconcile.py:7-8,12-13,318-319,403-404`, `phases/merge.py:8-10`, `phases/export.py:10-12`, `phases/identify.py:10-11,36` (Wrong: "the legacy script calls these", "run-identify.py")
- **Kind:** docs
- **Status:** partly done. #495 fixed every module docstring: `phases/reconcile.py:7-8,12-13` name `ReconcileManager` and "the identify step (`phases/identify.py`)"; `phases/merge.py:8-9` names `MergeManager`; `phases/identify.py:11` says "Called by `ReconcileManager.finish` and ``lux identify``". The two comments inside the loops were left on purpose (CP-38).
- **Approved:** n/a
- **Now:** `process/phases/reconcile.py:350-351` and `:436-437`: "# Log equivalence assertions; identity is resolved after all / # slices complete (run-identify.py)".
- **To do:** at both places, `(run-identify.py)` becomes `(lux identify, phases/identify.py)`. Comment only; nothing inside a `with timer.stage(...)` block changes (the comment sits just above `with timer.stage("assertions"):`).
- **Needs:** only together with a change to the loop (CLAUDE.md rule: the loops in `process/phases/` were moved verbatim and are not edited). The same lines as CP-38.
- **Size:** minutes.

### CA-2.54. "run-merge sets it" in the reconcile loop

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/reconcile.py:35,41,44,288-290` (Noisy: script flags; "run-merge sets it")
- **Kind:** docs
- **Status:** partly done. #495 rewrote `select_sources`' docstring (`phases/reconcile.py:36-48` now says "``lux reconcile --source all`` names them", "``lux reconcile --baseline``"). The loop comment is unchanged.
- **Approved:** n/a
- **Now:** `process/phases/reconcile.py:320-322`: "# get() stamps this on every row it returns and the mappers and / # reconciler read it; the iterators don't, so set it here. Same / # reason run-merge sets it after switching to an iterator." Also, not listed by the audit, `:300`: "the change run-merge already made (iter_records_slice there)".
- **To do:** `:322` "Same reason `MergeHandler.prefetched` sets it." (the audit said `merge_batch.prefetched`; `merge_batch.py` was folded into `MergeHandler` in `process/merger.py` by 68df47f9, where `prefetched` is at `:174` and the stamp at `:218`). `:300` "the change merge already made (`iter_records_slice` in `phases/merge.py`)".
- **Needs:** only together with a change to the loop (CLAUDE.md rule). The same lines as CP-38.
- **Size:** minutes.

### CP-38. Stale comments in the verbatim loop of `phases/reconcile.py`

- **From:** `docs/code-problems-2026-12-09.md`, "Stale comments left on purpose", bullet 1; the same lines as CA-2.47 and CA-2.54.
- **Kind:** docs (comments)
- **Status:** not started, on purpose
- **Approved:** no: CLAUDE.md says the loops in `process/phases/` are not edited
- **Now:** `process/phases/reconcile.py:322`, "# reason run-merge sets it after switching to an iterator."; `:351` and `:437`, "# slices complete (run-identify.py)".
- **To do:** the same lines as **CA-2.47** and **CA-2.54** below, which give the replacement text for each line. Comment-only lines: no behaviour, but the rule is the rule.
- **Needs:** a change to the loop, or Rob's word that comment lines inside the verbatim loops may be corrected alone.
- **Size:** three lines.

### CA-2.49. "the insert_time guard above" in the merge loop

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:321-323` (Misleading: no such guard is left)
- **Kind:** docs
- **Status:** not started (left on purpose, see CA-2.47).
- **Approved:** n/a
- **Now:** `process/phases/merge.py:226-230`: "# Deterministic cross-slice claim: when several internal records / # share this YUID, the insert_time guard above is a check-then-act / # race between slices (whichever wrote first used to win). Instead, / # only the lexicographically-smallest internal member ...". There is no insert_time guard above it.
- **To do:** replace the middle with the audit's text: "# Deterministic cross-slice claim: when several internal records share this YUID (an insert_time comparison used to decide this, a race between slices): only the lexicographically smallest internal member that still exists in its recordcache builds the merged record."
- **Needs:** only together with a change to the loop (CLAUDE.md rule). The same lines as CP-39.
- **Size:** minutes.

### CA-2.50. "equivs is a redis set" in the merge loop

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:442` (Wrong)
- **Kind:** docs
- **Status:** not started (left on purpose, see CA-2.47).
- **Approved:** n/a
- **Now:** `process/phases/merge.py:355`: "# equivs is a redis set; sort so the chosen base record (and thus".
- **To do:** "# equivs is a set; sort so the chosen base record (and thus" (rest of the comment unchanged).
- **Needs:** only together with a change to the loop (CLAUDE.md rule). The same lines as CP-39.
- **Size:** minutes.

### CA-2.52. Commented-out code in the merge loop

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/phases/`, `phases/merge.py:481,483` (Noisy: [REMOVE])
- **Kind:** docs
- **Status:** not started (left on purpose, see CA-2.47).
- **Approved:** n/a
- **Now:** `process/phases/merge.py:401`: "# raise ValueError()" and `:403`: "# print(f\" ... Processing equivs for {recid}\")", either side of the `else:` of `if rec2 is None:`.
- **To do:** delete both lines.
- **Needs:** only together with a change to the loop (CLAUDE.md rule). The same lines as CP-39.
- **Size:** minutes.

### CP-39. Stale comments and commented-out code in the verbatim loop of `phases/merge.py`

- **From:** `docs/code-problems-2026-12-09.md`, "Stale comments left on purpose", bullet 2; the same lines as CA-2.49, CA-2.50 and CA-2.52.
- **Kind:** docs (comments)
- **Status:** not started, on purpose
- **Approved:** no (as CP-38)
- **Now:** `process/phases/merge.py:227`, "the insert_time guard above is a check-then-act" (there is no such guard); `:355`, "# equivs is a redis set; sort so the chosen base record ..."; `:401`, "# raise ValueError()"; `:403`, `# print(f" ... Processing equivs for {recid}")`.
- **To do:** the same lines as **CA-2.49**, **CA-2.50** and **CA-2.52** below, which give the replacement text for each line.
- **Needs:** as CP-38.
- **Size:** four lines.

## Incremental updates

`lux update` as built is in `docs/update.md`; its design and limits in `docs/incremental.md`.

### INCS-7. An Activity Stream of the changes an update makes

- **From:** incremental-update-spec.md "Step 7: an Activity Stream of the
  changes (PR 7)"; incremental.md "Publishing the changes: an Activity
  Stream" and "Order of work" item 7.
- **Kind:** feature
- **Status:** not started. Nothing in `lux_pipeline/` or `tests/` names an
  activity stream of LUX's own (`git grep -i 'activity-stream\|activity_stream'`
  finds nothing). The file-feed writer it is to grow from exists:
  `lux_pipeline/process/base/file_feed.py:146` `write_feed(directory,
  activities, records=None, page_size=PAGE_SIZE)`.
- **Approved:** yes (Rob, 2026-12-21), for the update half. The full-build
  half waits on INCS-7a.
- **Now:** `ExportStep` (`lux_pipeline/process/update/export.py:173`) writes
  six patch files to `<exports_dir>/updates/` and nothing else. Its inputs
  already hold the facts: `identity.json` (`new_yuids`, `absorbed`),
  `to_merge.txt` (built), `cascade.json` (`deleted`).
- **To do:**
  1. Activities: `Create` for a built YUID in `identity.json`'s
     `new_yuids`; `Update` for every other built YUID; `Delete` for every
     YUID in `cascade.json`'s `deleted`. A `Delete` of a YUID in
     `identity.json`'s `absorbed` carries the surviving record as `target`,
     and the survivor is an `Update`. `object` is the LUX record URI and its
     class; `endTime` is the update run's finish time, so the stream is
     ordered by it.
  2. Shape: the paged `OrderedCollection` the Yale units publish
     (`collection.json` with `first` / `last`, pages of activities), so
     `ASHarvester` reads it unchanged. Extend `file_feed.write_feed` (or a
     class beside `FileHarvester`) to append a page to an existing
     collection; it writes a whole feed today.
  3. Where: static files in `<exports_dir>/activity-stream/`; the export
     step appends one page per update, after the manifest is committed and
     before the change logs move to `done/` (a failure must leave the logs
     taken, as for the patch files).
  4. An upload record in pipeline-configs `subs/uploads_cache/` (`"type":
     "upload"`, `"after": "update"`) pushing the directory to S3; a
     companion PR, checked with `lux config check`.
  5. Tests first: `tests/test_update_export.py` (the page's activities for
     a built, a new, a deleted and an absorbed YUID; a rerun does not
     append the page twice); a test that `ASHarvester` over the written
     directory yields the same activities (the "free integration test").
     `tests/test_update_patterns.py` must pass unchanged.
  6. Docs: `docs/update.md` ("The export step", "Files", "The uploads"),
     `docs/modules.md` (`process/update/`), `docs/cli.md`.
- **Needs:** Rob: the serving location (still to be chosen); whether the
  stream's files join the manifest. INCS-7a for full builds.
- **Size:** medium: about 200 lines and tests for the update half.

### INCS-V2. Version 2: recompute affected clusters, so an update can split one

- **From:** incremental-update-spec.md "Version 2 note"; incremental.md
  "What version 1 does not do" (kept there as a limit of version 1).
- **Kind:** feature
- **Status:** not started.
- **Approved:** no. Rob approved version 1 with this as a note (2026-12-21).
- **Now:** `IdentityResolver.apply_incremental` takes every touched live
  cluster's members as given and only adds to them ("a live cluster is
  never split", `docs/update.md` "The identify step"): an update that
  withdraws an equivalence leaves the two members in one cluster until the
  next full build, and a changed external record is not re-reconciled
  against the others in its cluster.
- **To do:** recompute every affected cluster from its members' current
  assertions: re-reconcile the members, and resolve them as a replacement
  of the cluster, not an addition to it. The place is step 3's expansion
  in `apply_incremental`: instead of taking the live cluster's members,
  re-derive them. It changes the update's first rule ("never splits a
  cluster") and so its tests (`tests/test_update_identify.py`,
  `tests/update_patterns/`: new patterns for a withdrawn equivalence, with
  the full-build oracle); which half of a split cluster keeps the YUID is
  `_best_claim`'s question.
- **Needs:** a design agreed with Rob before any code (it writes the live
  idmap).
- **Size:** large.

### INC-1. Changes to external records are logged and not acted on

- **From:** incremental.md "What version 1 does not do", third item.
- **Kind:** feature
- **Status:** not started.
- **Approved:** no (a stated limit of version 1).
- **Now:** `lux_pipeline/process/update/changes.py:130` `external_done`
  takes every external source's change log and moves it to `done/` unread:
  "change(s) of an external source not acted on (version 1 updates internal
  records only); moved to done". Getty's feed delivered 49,788 AAT updates
  in one day (incremental.md, "The feeds").
- **To do:** decide what a changed external record means for an update: it
  is in the recordcache already, so it would be mapped again from the
  datacache and its cluster rebuilt, without re-reconciling (that is
  INCS-V2). Until then the next full build picks the change up.
- **Needs:** a decision from Rob; depends on INCS-V2 for anything that
  changes equivalences.
- **Size:** medium once designed.

### INC-2. An update does not re-tag the portal or patch the distribution stores

- **From:** incremental.md "What version 1 does not do", second item.
- **Kind:** feature
- **Status:** not started (`git grep portal -- lux_pipeline/cli/update.py
  lux_pipeline/process/update` finds nothing).
- **Approved:** no (a stated limit of version 1).
- **Now:** a record an update builds gets no portal tag until the next full
  build's portal phase; the LMDB distribution stores are a full build's
  output (the middle tier applies `update_<label>_records.jsonl.gz` to an
  overlay of its own). Records that only reference a changed record are not
  re-exported, by design (nothing of the target is embedded).
- **To do:** if wanted: a `portal` step after `merge` that tags the built
  records reachable from portal sources (`lux portal`'s rule, over the
  built YUIDs only).
- **Needs:** a decision from Rob on whether updates should carry portal
  tags.
- **Size:** small to medium.

## Identity and idmap

### SUB-1. `idmap_sam` was meant to be a subsidiary of `idmap` and runs as a plain map

- **From:** not in subsidiary-idmap.md; the item is from 2026-12-09
  (deferred by Rob: the build server was not set up for `idmap_sam` then).
- **Kind:** measurement, then a fix on the build server
- **Status:** not started. UNVERIFIED: the build server cannot be asked
  from here.
- **Approved:** deferred by Rob, 2026-12-09.
- **Now:** as found on 2026-12-09: the live database had no
  `idmap_sam_origin` / `idmap_sam_changes` tables, which a subsidiary
  creates every time it opens, so `idmap_sam` has been a plain
  `storage.idmap.postgres.IdMap` from a record on the server (not in
  pipeline-configs). Before PR #393 (2026-11-12) a plain map with no
  `tableName` wrote into the `idmap` tables, so the master may hold sandbox
  records.
- **To do:** the checks first, on the build server:
  1. `lux config show idmap_sam --effective` (class, `masterMap`,
     `tableName`, which file).
  2. Sample its YUIDs against the master:
     `SELECT count(*) FILTER (WHERE m.uri IS NULL) only_in_sam, count(*)
     FILTER (WHERE m.yuid = s.yuid) same_yuid, count(*) FILTER (WHERE m.yuid
     <> s.yuid) different_yuid FROM (SELECT uri, yuid FROM idmap_sam
     TABLESAMPLE SYSTEM (0.1)) s LEFT JOIN idmap m USING (uri);`
  3. Do not convert in place: a subsidiary trusts its local rows and
     absorbs a master class on first lookup, which can move URIs that
     already have a local YUID. The likely fix is a fresh subsidiary with a
     new `tableName` by a local override (`storeClass:
     storage.idmap.subsidiary.IdMap`, `masterMap: idmap`); its first
     identify copies the master in (about 10 minutes of `fetch_prior` last
     time).
  Never delete a YUID while doing it.
- **Needs:** Rob; the build server.
- **Size:** the checks minutes; the fix a build's identify.

### IDM-1. The old Redis `redirects` database (db 7): find its owner before the instance goes

- **From:** idmap-migration.md "What is left in Redis" (section removed).
- **Kind:** decision
- **Status:** UNVERIFIED: whether the Redis instance still exists on the
  build server cannot be checked from here.
- **Approved:** n/a
- **Now:** no pipeline code reads or writes Redis (it is in `old/redis/`;
  the `redirects` and `record_refs` records were removed from the samples
  in PR #399). The note was that db 7 held about 7,000 old-YUID to new-YUID
  pairs "that look like retired-URI redirects for the public site", never
  read by this repository.
- **To do:** before the Redis instance is shut down or its data deleted,
  dump db 7 and ask whoever runs the public site's redirects whether it is
  theirs. If redirects are to live in the idmap, that is the assessment's
  IS4a / IS4b (`docs/reviews/assessment-2026-12-25/issues-tasks.md`).
- **Needs:** Rob; the build server.
- **Size:** minutes.

### DUP-2.6. `IdentityResolver`'s in-memory path

- **From:** `docs/duplication-2026-12-23.md` 2.6.
- **Same work as:** CP-29 (two of its four methods).
- **Kind:** decision
- **Status:** not started
- **Approved:** no. Rob left identify "alone beyond B1" (2026-12-24).
- **Now:** `process/identity_resolver.py`: `cluster(edges, diffs)` (`:447`,
  "in-memory reference"), `assign(clusters, prior)` (`:525`),
  `fetch_prior(members)` (`:560`), `apply_assignments(clusters, yuids,
  prior)` (`:574`): about 150 lines. Called only by tests
  (`tests/test_identity.py`, 11 call lines; `tests/test_identity_streaming.py`),
  and the test that compares it with the streaming path,
  `test_identity_streaming.py::test_stream_partition_matches_reference`
  (`:282`), is the one marked skip ("Known failure on main: the partition
  run writes no assertions-0.tsv").
- **To do:** one of: move the four methods into the tests as the reference
  implementation (a helper class in `tests/`), or delete them with the
  tests that use them and the skipped test. Either way no production code
  changes.
- **Needs:** Rob's decision. (The assessment's P8 and P9 also ask to touch
  `IdentityResolver` beyond B1.)
- **Size:** S.

### CP-29. `IdentityResolver.fetch_prior` and `apply_assignments` are called by nothing

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 11 (`process/identity_resolver.py`); the docstrings were CA-1.4.
- **Same work as:** DUP-2.6, which covers all four in-memory methods (`cluster`, `assign`, `fetch_prior`, `apply_assignments`) and gives the two options. One decision.
- **Kind:** decision, then fix
- **Status:** partly done: the docstrings now say so (`process/identity_resolver.py:560-563`, "In-memory reference for the streaming path (`_fetch_prior_stream`); not called by the pipeline."; `:574-576`). The methods are there.
- **Approved:** no
- **Now:** `process/identity_resolver.py:560` `fetch_prior`, `:574` `apply_assignments`. `git grep -n "fetch_prior(\|apply_assignments(" lux_pipeline tests experiments` finds only the definitions (the source said `experiments/` called them; it no longer does).
- **To do:** delete both, and `tests/test_identity_streaming.py::test_stream_partition_matches_reference` with them if it is the test that compared the streaming path with these references (it is skipped as a known failure; AR13 in `docs/reviews/assessment-2026-12-25/architecture.md` says "revive in an hour or delete"). If AR13 revives the test, the two methods are its reference and stay.
- **Needs:** AR13's decision on the skipped test.
- **Size:** 60 lines.

### CP-26. `PostgresIdMap._remove` has no callers

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 8 (`storage/idmap/postgres.py:1059`).
- **Kind:** decision, then fix
- **Status:** not started
- **Approved:** no
- **Now:** `storage/idmap/postgres.py:1200-1201`, `@_changes_members def _remove(self, key, value)`. Its one caller is the override `storage/idmap/subsidiary.py:871-876` (`out = super()._remove(key, value)`), which nothing calls either. The memory map's own `_remove` (`storage/idmap/memory.py:114`) is called by that class (`:134`, `:233`) and stays.
- **To do:** delete both (`postgres.py` `_remove`, `subsidiary.py` `_remove`), with whatever in `tests/` exercises them directly (`git grep -n "\._remove(" tests`). Removing one member from a class is what `lux update` will need if a cluster split is ever done (v2 of the incremental plan): if Rob wants it kept for that, say so in its docstring instead and close this.
- **Needs:** Rob: delete, or keep for update v2.
- **Size:** 30 lines.

### CP-30. `load_diff_pairs` sets a local `prefix_in` that is never used

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 12.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `process/identity_resolver.py:365`, `prefix_in = self.prefix_in`; nothing between `:365` and the end of the method (`:404`) reads the local.
- **To do:** delete the line. BUG27 and IS9 in the assessment change this method (collector date refusals as different-from pairs): do it in the same PR if that is approved.
- **Needs:** nothing.
- **Size:** one line.

### PERF-3.8. Autovacuum storage parameters on the idmap tables

- **From:** performance-backlog.md §3.8 ("still worth adding"; §3.10 made it
  "much less urgent"); original §4.12 second half
- **Kind:** fix (low priority)
- **Status:** not started
- **Approved:** no
- **Now:** "The table carries no storage parameters, and autovacuum's
  default 20% scale factor means a 50M-row map needs ~10M dead tuples before
  it fires" (`storage/idmap/postgres.py:1373-1376`). Identify vacuums both
  tables itself when it ends (`IdMap.optimize`, `:1370`), and no longer
  rewrites unchanged rows, so the dead tuples of a normal build are few. The
  cases left: an update (`lux update`) or `lux pg-maintain --expire-yuids`
  between builds, and the first `member_presence` run (27M dead tuples on
  production, 2026-12-19).
- **To do:** set, on `<table>` and `<table>_yuid`,
  `autovacuum_vacuum_scale_factor = 0.02, autovacuum_vacuum_threshold = 10000,
  autovacuum_vacuum_cost_delay = 0`: in the `CREATE TABLE` (as `REF_STORAGE`
  is for the reference queues, `storage/idmap/postgres.py:1612-1664`) and,
  for the tables that exist, as an `ALTER TABLE` that `lux pg-tune --sql`
  prints (it already prints the reference queues' when they lack them,
  `storage/postgres/pg_tune.py:672-689`: extend that method). Test beside
  `tests/test_idmap_vacuum.py` and the pg-tune tests. Table names and
  columns do not change.
- **Needs:** nothing; the `ALTER` is run by an operator on each server.
- **Size:** small (20 lines and tests).

### PERF-3.14. The snapshot's encode pass on more than one core

- **From:** performance-backlog.md §3.14 ("parallel over the dump it would
  take the build to about 7 minutes, if it is ever worth it")
- **Kind:** feature (optional)
- **Status:** not started
- **Approved:** no
- **Now:** `IdmapSnapshot.build` (`storage/idmap/snapshot.py:477`) dumps,
  encodes in one Python process (`_dump`, `:518`; 349 s of 12m21s on
  databox_dev, and the snapshot took 19 minutes of production's identify on
  2026-12-19), sorts (`_sort`) and writes (`_write`).
- **To do:** split the dump by line ranges, encode the parts in a process
  pool to hex part files, and let `_sort` merge them (it sorts the hex lines
  anyway). The file must be byte-identical to the one-process build: a test
  that builds both from the same dump and compares, beside the existing
  snapshot tests. Only worth it if a build's `snapshot` step is still more
  than a few minutes after the idmap is cleaned.
- **Needs:** a look at the `snapshot` step in a current production
  `lux timing-report` first.
- **Size:** a day.

## Storage

### DUP-3.12. Storage: cache iterators, VACUUM and `clear`, the subsidiary idmap, the distribution store, the sort

- **From:** `docs/duplication-2026-12-23.md` 3.12 (five bullets).
  Assessment: IN44 and IN45 go after "dup 3.12's iterators" (IN45 is
  `PooledCache._cursor()` and `_stream()`); IN42 sends the subsidiary's
  `clear` / `optimize` through this entry's `_tables()` if it exists; AR8
  names part of its plan as "already planned as dup 3.12"; SEC34 is not
  done while this has a PR open on `storage/cache/postgres.py`.
- **Kind:** move
- **Status:** not started. (`_slice_predicate`, `storage/cache/postgres.py:644`,
  already holds the slice arithmetic once.)
- **Approved:** n/a
- **Now / To do:**
  1. **Postgres cache iterators.** One loop written nine times
     (`storage/cache/postgres.py:670-787`: `iter_records_slice`,
     `iter_keys_with_type`, `iter_keys_slice`, `iter_keys_since`,
     `iter_records`, `iter_keys`, `iter_records_type`,
     `iter_keys_type_slice`, `iter_keys_type`), differing in column list,
     WHERE, ORDER BY, cursor size and whether `_read_barrier()` is called
     (`iter_keys_since` and the three type ones do not; no comment says
     why). The type filter is built three times (`:738-742`, `:759-763`,
     `:779-783`) with the concept list as a literal, repeating
     `CONCEPT_TYPES` (`storage/cache/abstract.py:55`). Owner:
     `PooledCache._stream(columns, where, params, order, size, keys_only)`
     and `_type_predicate(t)`. `FsCache`'s `iter_records` and
     `iter_records_slice` (`storage/cache/filesystem.py:416, 426`) are
     `get()` over the key iterator and can be `AbstractCache` defaults.
     **SQL text stays identical; adding the barrier where it is missing is
     a separate change.** About 80 lines.
  2. **VACUUM, `clear`, table statistics per store**:
     `storage/idmap/postgres.py:1370-1430` (`optimize`), `:1473` (`clear`),
     `:1484` (`backup_tables`), `:2196-2200` and `:2318-2322` (the two maps'
     `clear` / `backup_tables`); `storage/idmap/subsidiary.py:1104`
     (`clear`), `:1111-1122` (`optimize`); `storage/cache/postgres.py:1010`
     (`clear`), `:1123-1148` (`optimize`). `ReferenceMap`
     (`idmap/postgres.py:1627`) and `NetworkOperationMap` (`:2234`) also
     repeat `__init__`, `clear`, `backup_tables`, `iter_keys`,
     `_export_state`, `delete`, `has_item`. Owner: on `PostgresStorage`
     (`storage/postgres/base.py:245`), `_tables()` (default
     `backup_tables()`), `clear()`, `table_stats()`, `optimize()` with a
     hook for the autocommit connection; a single-table map base for the
     two maps. Maintenance only. About 80 lines.
  3. **Subsidiary idmap** (besides 1.1, done): `remint`
     (`storage/idmap/subsidiary.py:723`) repeats `mint`'s two INSERTs;
     `_local_yuids` (`:541`) is half of `get_multi`'s SQL; "delete a YUID
     with no members" is written at several sites in
     `storage/idmap/postgres.py` although `_delete_empty` (`:1153`) exists.
     UNVERIFIED line by line: the methods are there; the repeated SQL was
     not re-read.
  4. **The distribution store is read without its class**:
     `process/base/loader.py:445-481` (`_lmdb_env` `:449` calls `lmdb.open`
     directly; `lmdb_count_entries`, `iterate_lmdb`) and
     `process/utils/sniff.py:576` (`DirectorySniffer`'s LMDB part, left
     unchanged by D2 for this item), although `docs/modules.md` says only
     `storage/lmdb/distribution.py` opens such a file. Owner:
     `DistributionStore.items_with_prefix(prefix, raw=True)` and
     `count_prefix` (`LmdbFile.items_with_prefix` exists already,
     `storage/lmdb/base.py:547`). About 35 lines. Load output identical
     (`tests/test_loader_dsl.py`'s LMDB cases, `tests/test_sniff.py`).
  5. **External sort**: `storage/idmap/snapshot.py:216-225` (`_sort_file`:
     `LUX_SORT_BUFFER`, `LUX_SORT_PARALLEL`, `LC_ALL=C`) repeats
     `process/identity_resolver.py:318-321` (and the sort command built
     further down). One helper in `process/utils/`. The sort's arguments and
     environment must be the same, byte for byte, in both.
- **Needs:** bullets 1 and 2: **Opus writes, Fable reviews** (every phase
  reads through the first; the second truncates tables). Bullets 4 and 5:
  Opus, tests. Bullet 5 touches identify's sort: a databox_dev identify
  compared.
- **Size:** M; one PR per bullet.

### DUP-1.9. The four named caches exist in both back ends and disagree

- **From:** `docs/duplication-2026-12-23.md` 1.9.
- **Kind:** fix
- **Status:** not started
- **Approved:** no. Rob left this one (2026-12-23).
- **Now:** `storage/cache/filesystem.py:447-470`: `DataCache`,
  `InternalRecordCache`, `ExternalRecordCache`, `MergedRecordCache`, each
  only setting a default `tabletype` (`data_cache`, `record_cache`,
  `ext_record_cache`, **`record2_cache`**). `storage/cache/postgres.py:1316-1364`:
  the same four names, setting `pk_defn`, `key` and `tabletype`; merged is
  **`merged_record_cache`** there. pipeline-configs names only
  `storage.cache.filesystem.FsCache` (5 records) and
  `storage.cache.postgres.MergedRecordCache` (1); the other Postgres three
  are the defaults in `config_schema.py:141-154` (`COMPONENTS`). In the
  package and tests the filesystem four are used only by
  `tests/test_cache_abstract.py:16` (`MergedRecordCache`).
- **To do:** drop the four filesystem subclasses (move the test to
  `FsCache` with a `tabletype`); the Postgres ones keep their class paths
  (backups name them: `process/backup.py:130`, `tests/test_backup.py:368`),
  with `pk_defn`, `key` and the default `tabletype` as class attributes read
  in one base `__init__`. Table names must not change (`<source>_<tabletype>`).
- **Needs:** Rob's yes. **Opus writes, Fable reviews** (backups name the
  class paths).
- **Size:** S.

### STRUCT-G1. `KeyFormat` for the distribution store

- **From:** `docs/structure-2026-12-24.md` G1; tasks "G1. `KeyFormat`".
- **Kind:** move
- **Status:** not started
- **Approved:** no (no decision was asked; the proposal itself waits).
- **Now:** `storage/lmdb/distribution.py:88-122`: `uuid_key(identifier)`,
  `text_key(source, identifier)`, `make_key(key_format, source,
  identifier)`, `decode_key(key_format, key)`, `split_block(key_format,
  block)`. Each switches on the string `key_format`, which is also passed to
  `StoreRunWriter` (`:146-159`), `_IndexBlocks` (`:189-209`, three more
  switches), `build_store` (`:218-277`) and read by `DistributionStore`
  (`:312`, `:321`, `:336`, `:343`); `process/phases/export.py:487-495`
  (`export_lmdb_runs`) passes the name through. Outside the module, tests
  import `uuid_key`, `make_key` and `decode_key`
  (`tests/test_distribution.py:51-64, 170-253`,
  `tests/test_export_task.py:794, 883`).
- **To do:**
  1. Tests: `tests/test_distribution.py`, `test_export_task.py`,
     `test_export_installation.py`; keys and blocks byte for byte.
  2. In `storage/lmdb/distribution.py`:

     ```python
     class KeyFormat:
         name = None
         @staticmethod
         def named(name): ...               # ValueError as make_key raises now
         def make(self, source, identifier): ...
         def decode(self, key): ...
         def split(self, block): ...
         def join(self, keys): ...

     class UuidKeys(KeyFormat): name = "uuid"
     class TextKeys(KeyFormat): name = "text"
     ```

     `StoreRunWriter`, `_IndexBlocks`, `build_store` and `DistributionStore`
     accept the name (as now) and resolve it once with `KeyFormat.named`.
     `uuid_key` stays importable (tests use it), or the tests change to
     `UuidKeys().make`.
  3. `export_lmdb_runs` is not a timed loop, but change only the argument it
     hands on, if at all.
  - Must stay byte-identical: keys, index blocks, the store's meta (`keys`
    is still the name). Store class paths and the manifest are not touched.
  - Docs: `docs/modules.md` "`storage/lmdb/distribution.py`".
  - Assessment: IN47 lands in this PR (`storage/lmdb/base.py`'s header as a
    docstring; `merge_index` becomes `IndexRuns.merge_into`, `build_store`
    `StoreRuns.build`, four call sites).
- **Needs:** Rob's approval.
- **Size:** S; small benefit, removes the switches.

### PERF-2.2. `lux pg-tune` sizes `shared_buffers` for a merge that no longer reads Postgres

- **From:** performance-backlog.md §2.2 (and §3.14, which changed its premise)
- **Kind:** decision, then fix
- **Status:** not started
- **Approved:** no
- **Now:** `PgTune` sizes `shared_buffers` to 1.75x the measured idmap
  because "Merge is read-bound on the idmap: at 25% it ran at 12.2% iowait
  with 58.9% of active statements in IO/DataFileRead"
  (`storage/postgres/pg_tune.py:420-475`), and its SQL prints a `REINDEX` and
  a `pg_prewarm` "at the start of merge" (`pg_tune.py:696-730`). Since #530
  merge, write-refs and portal read the idmap's LMDB snapshot, held in
  memory (#540), and Postgres' idmap is read by merge only with
  `lux merge --live-idmap` (`docs/rebuild.md:301-319`). So the rule gives
  the idmap up to half the machine's RAM in `shared_buffers` (32 GB of 72 on
  production) during the phase that also needs 4.5-11 GB locked for the
  snapshot and the page cache for the record caches it streams.
- **To do:** decide what `shared_buffers` should be sized from now. The
  phases that still read the idmap in Postgres are identify (`assign_bulk`,
  `record_presence`, the snapshot's dump: sequential) and updates
  (`lux update`). Options: (a) keep 1.75x idmap (safe for `--live-idmap` and
  updates, costs page cache in merge); (b) back to the 25% floor, with the
  1.75x rule only under a `--live-idmap` flag of `lux pg-tune`. Then change
  `PgTune.shared_buffers` and its `why` text, the prewarm advice in
  `PgTune.sql` (`pg_tune.py:696-730`), the module docstring
  (`pg_tune.py:36-40`), `docs/idmap-migration.md:165-176` and
  `docs/performance-backlog.md` §2.2's last paragraphs; tests in
  `tests/test_pg_tune*.py` pin the present numbers and change with it.
- **Needs:** a decision from Rob; ideally one production merge timed at each
  setting (merge's `read` and `write_merged` stages, iowait, major faults).
- **Size:** half a day of code and docs after the decision.

### PERF-5.4. Sampling a record cache by time sorts the whole table

- **From:** performance-backlog.md §5, last bullet (`TIME_INDEX`: "if a new
  caller starts reading `insert_time` in an order on another cache it will
  seq-scan silently"). Testing it found such a caller.
- **Kind:** fix
- **Status:** not started
- **Approved:** no
- **Now:** `TIME_INDEX = False` on `PooledCache`
  (`storage/cache/postgres.py:201`), `True` only on `DataCache` (`:1320`).
  `PooledCache.iter_keys_since` (`:703-708`) runs
  `SELECT {key} FROM {name} WHERE record_time >= %s ORDER BY insert_time DESC`,
  and `AbstractCache.sample(since=...)` (`storage/cache/abstract.py:305-306`)
  calls it for any cache: `lux show --since` (`cli/show.py:190`) and the web
  UI's record sample (`web/api/records.py:168`). On a record cache or the
  merged cache (44M rows, no index on either column) that is a full scan and
  a sort to return a handful of keys. `latest()` is only asked of data
  caches (harvesters, uploaders, `artifacts/cache.py:219`), as the document
  said.
- **To do:** decide between (a) `sample` does not need an order: give it a
  query without `ORDER BY` (still a scan for the `record_time` filter, but it
  stops at `n` rows), keeping `iter_keys_since`'s order for its other
  callers (check there are none: `git grep iter_keys_since`); (b) refuse
  `since` on a cache without `TIME_INDEX`, saying so. Test in
  `tests/` with the filesystem cache and a stub cursor asserting the SQL.
  Not build logic: only `lux show` and the web UI call it.
- **Needs:** nothing (Rob's preference between a and b, if any).
- **Size:** small.

### PERF-5.1. `defer_commits` docstring gives the wrong reason

- **From:** performance-backlog.md §5, first bullet ("should be corrected
  before it misleads someone")
- **Kind:** docs (a comment)
- **Status:** not started
- **Approved:** n/a
- **Now:** `storage/cache/postgres.py:227-228`: "Stop committing inside every
  set(). Committing per write cost an fsync per write -- for merge, ~5 per
  record per worker." and `:264`: "Deferring already removed the fsync per
  write". The servers run `synchronous_commit = off`, so there is no fsync
  per commit: what deferring saves is the `COMMIT` round trip.
- **To do:** reword both sentences: a commit per write is a round trip per
  write (and an fsync only on a server with `synchronous_commit` on). No
  code change; `docs/modules.md`'s cache section if it repeats the reason.
- **Needs:** nothing.
- **Size:** minutes.

### PERF-3.13. Leftover tables from removed caches

- **From:** performance-backlog.md §3.13 ("Drop the old table by hand") and
  §4.6 ("the tables are left for an operator to drop")
- **Kind:** decision (operator task or a command)
- **Status:** partly done. databox_dev's were dropped by hand with SQL
  (~347 GB, 2026-12-18). UNVERIFIED for production: needs the server.
- **Approved:** n/a
- **Now:** nothing in the code names `marklogic_merged_record_cache`,
  `marklogic_data_cache`, `marklogic_rewritten_record_cache`,
  `*_rewritten_record_cache` or the `*_reconciled_record_cache` tables
  (removed in #525-#527), and `lux pg-maintain` has no option that lists or
  drops tables no configured store owns (`cli/pg_maintain.py`).
- **To do:** on production, list the tables no store is configured for
  (`\dt+` against the caches `lux config` shows) and drop them. If this
  should be repeatable, it is an option of `lux pg-maintain` that reports
  (and with a flag drops) tables in the database that no configured cache,
  map or store names: it must never touch an idmap table (`idmap`,
  `idmap_yuid`, a subsidiary's) or anything it cannot attribute.
- **Needs:** production access; Rob's say on whether a command is wanted.
- **Size:** minutes by hand; half a day as a `pg-maintain` option with tests.

## Sources, loaders and mappers

In order: the dormant sources, VIAF, bugs in configured sources, dead code, the loader.

### DUP-2.2. Source packages with no record in pipeline-configs

- **From:** `docs/duplication-2026-12-23.md` 2.2 ("[checked]").
- **Same work as:** CP-11 (ashmol, mds), CP-15 (artic), CP-16 (arches) and CA-2.144 (fast) give each package's state at HEAD and what deleting or fixing it takes; CA-1.26 the two modules not yet marked. This entry is the decision for all of them.
- **Kind:** decision
- **Status:** not started
- **Approved:** no: Rob decides delete or `old/` for each. Rob, 2026-12-23,
  on their loaders: "when we get back to them, we'll update or delete".
- **Now:** `sources/artic` (520 lines), `fast` (836), `nomisma` (291),
  `snac` (210), `homosaurus` (71), `mds` (172), `ashmol` (135), `ethan`
  (38), `sources/yale/arches` (17): 2,290 lines. No class path of any is in
  `../pipeline-configs/subs` or `system` (checked at pipeline-configs
  `d475f7e`). `NullMapper` is defined twice (`sources/ethan/mapper.py:7`,
  `sources/mds/mapper.py:17`). Their loaders keep a `load()` nothing calls
  (`sources/ashmol/loader.py:33`, `fast/loader.py:40`, `mds/loader.py:25,
  98`, `ethan/loader.py:20`): the legacy path went in #656. No test file is
  named for any of them; `tests/test_small_source_fixes.py` imports some.
  `sources/artic/mapper.py:128` is one of the bare `requests.get` calls of
  DUP-3.2. **Not isni**: unconfigured but recent, its record is pending.
- **To do:** for each package Rob says delete, move to `old/`, or keep.
  Then one PR: remove or move, with `tests/test_small_source_fixes.py`'s
  cases for them; `docs/modules.md` and `docs/codebase.md` where they are
  listed. Nomisma, snac and homosaurus are also on the list of unconfigured
  fetchers to ask about before deleting.
- **Needs:** Rob's decision per package. The assessment hangs several items
  on it (BUG45, M27 and M29 for `fast`; IN51 and IN54 for ashmol and mds).
- **Size:** S once decided.

### CP-11. ashmol and mds: delete or fix (the decision IN51 and IN54 wait on)

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 2 (`sources/ashmol/mapper.py:14`) and the table's instruction "Fix them or delete them". `docs/reviews/assessment-2026-12-25/architecture.md` IN51 and IN54 name "the ashmol / mds decision in `docs/code-problems-2026-12-09.md`": this entry is that decision.
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision
- **Status:** partly done. Both are marked: `sources/ashmol/mapper.py:1-2` ("Not configured; not runnable: `transform` takes no ``reference``, which the acquirer passes."), `sources/mds/mapper.py:1`, `sources/mds/loader.py:3` (PR #495). The MDS row of the same table (CP-12) no longer holds. Neither is fixed or deleted.
- **Approved:** no
- **Now:** `sources/ashmol/mapper.py:14`, `def transform(self, rec, rectype):` (the acquirer calls `transform(rec, rectype, reference=...)`: TypeError). `sources/ashmol/loader.py:18` and `sources/mds/loader.py:18, 78` have their own `__init__` and `load()` (`:33`, `:25`, `:98`) and do not call `Loader.__init__`, which is why `process/base/loader.py` keeps `_ensure_dsl` and its `hasattr` guards (IN51) and `in_url` / `in_path` (IN54). No record in `../pipeline-configs/subs/sources_cache/` names either (read on its `main`).
- **To do:** one of:
  - **delete** `lux_pipeline/sources/ashmol/` and `lux_pipeline/sources/mds/` and any test that imports them (`git grep -n "ashmol\|sources.mds\|MdsLoader\|MdsMapper" tests lux_pipeline docs`), their rows in `docs/modules.md` and `docs/loader-dsl.md` if any, and `forceReload` in `config_schema.py` if only they read it (AR9 lists it); then IN51 and IN54 land;
  - **fix**: `transform(self, rec, rectype=None, reference=False)` in ashmol; both loaders rewritten as input_files containers over the DSL (`docs/loader-dsl.md`), calling `Loader.__init__`, with a loader test each on a three-record file; then IN51 and IN54 land.
  Tests first either way: `python -m pytest tests/ -q` before and after, same counts less the removed tests. No pipeline-configs edit (neither is configured).
- **Needs:** Rob: delete or fix. Recommend delete: no configuration, no data, and the base loader carries guards for them.
- **Size:** delete: an hour. Fix: a day for the two.

### CP-15. `sources/artic/`: reads a personal directory, imports a module that is not there

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 6 (`sources/artic/`).
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision (delete or fix)
- **Status:** partly done: both modules are marked "Not configured; not runnable" (`sources/artic/exhrequests.py:1`, `sources/artic/mapper.py:1`, PR #495). Not fixed or deleted.
- **Approved:** no
- **Now:** `sources/artic/exhrequests.py:8`, `from ..mapper import ArticMapper` (no `sources/mapper.py`); `:11-31` read `/Users/kd736/Desktop/artic/` at import. `sources/artic/mapper.py:163, 241, 303, 326, 340` open files under the same directory; `transform` returns a cromulent object, not a record.
- **To do:** delete `lux_pipeline/sources/artic/` (`git grep -n "artic" lux_pipeline tests docs ../pipeline-configs` first: `docs/reviews/assessment-2026-12-25/structure.md` and `issues.md` mention it and say what else goes with it). To keep it instead: move `exhrequests.py` out of the package (it is a one-off script), the five data files into the source's configuration (`input_files`), and `transform` returns `{"identifier", "data", "source"}`.
- **Needs:** Rob: delete (recommended) or keep; if kept, the five data files, which are on nobody's machine here.
- **Size:** delete: minutes.

### CP-16. `sources/yale/arches/harvester.py` defines nothing

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 7.
- **See also:** part of DUP-2.2, the one decision for every dormant source. This entry gives this package's state and what deleting or fixing it takes.
- **Kind:** decision (delete or fix)
- **Status:** partly done: marked (`sources/yale/arches/harvester.py:1`, "Not configured; not runnable: no harvester is defined here.", PR #495).
- **Approved:** no
- **Now:** the module is a docstring and `from lux_pipeline.process.base.harvester import ASHarvester`; no class.
- **To do:** delete the file (and `sources/yale/arches/` whole if Arches is not coming: `mapper.py` there is a pass-through, "Not configured"), or write `ArchesHarvester(ASHarvester)` with a protocol that takes only Updates (what the docstring describes), with a harvester test over a canned stream.
- **Needs:** Rob: is an Arches source planned?
- **Size:** delete: minutes.

### CA-2.144. FAST: the "Dormant" docstrings say `transform` returns None; it returns the record

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, ..., `fast/loader.py:13,16-21,51,55-57,79`, `fast/mapper.py:11-17,99,696` (Wrong: see §0 [CA-0.17]; attributes and Raises sections wrong; "transform returns None"; mark FAST as unfinished, or delete it). The same claim is the row `sources/fast/mapper.py` ("`FastMapper.transform` never returns the record") of `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources".
- **See also:** its delete-or-keep half is part of DUP-2.2; the docstring fix stands alone.
- **Kind:** docs (or a decision: delete FAST)
- **Status:** partly done. #495 marked both modules "Dormant and unfinished ... Not configured; not runnable as is" and rewrote the loader's docstrings (`fast/loader.py:1-5, 16-24`). But the reason the marks give is false at HEAD, and was false when written.
- **Approved:** n/a
- **Now:** `sources/fast/mapper.py:1-6`: "Dormant and unfinished: no live configuration names a fast source, and transform builds the record but returns None"; `:19-21` (class docstring): "Unfinished: transform returns None"; `sources/fast/loader.py:3-4`: "FastMapper.transform returns nothing". The code, `sources/fast/mapper.py:698-725`: `def transform(self, record, rectype=None):` ... `return {'identifier': identifier, 'data': model.factory.toJSON(rec), 'source': 'fast'}` (the last line of the file; in place since at least b12406a0, 2026-10-23). What is true: the signature has no `reference` parameter, and the acquirer calls `self.mapper.transform(rec, rectype, reference=reference)` (`process/base/acquirer.py:186`), so mapping through the pipeline raises TypeError; and no configuration names a fast source.
- **To do:** in the three docstrings replace the "returns None / returns nothing" clause with the true reason, e.g. mapper module: `Dormant: no live configuration names a fast source, and transform takes no ``reference`` argument, which the acquirer passes. Not configured; not runnable as is.`; class: `Unfinished: transform lacks the ``reference`` parameter.`; loader module: `... and FastMapper.transform cannot be called by the acquirer (no ``reference`` parameter).` Or, if FAST is to be made runnable, add `reference=False` to the signature and drop the mark (then CA-0.17, the "skip deleted" `continue`, must be checked too: at HEAD `fast/loader.py:80-89` sets a `deleted` flag in the inner loop and `continue`s the outer one, which reads as fixed). Or delete `sources/fast/` (three files, `FastMapperDocumentation.md` included).
- **Needs:** a decision from Rob only for delete vs keep; the docstring fix needs none. The claim is also CP-13 (the code-problems row "`FastMapper.transform` never returns the record", which no longer holds).
- **Size:** three sentences.

### CA-1.26. Dormant sources: two modules still do not say so

- **From:** `docs/comment-audit-2026-12-08.md` §1, bullet 26 ("Dormant sources with no live configuration: artic, japan, mds, ashmol, ethan, snac, nomisma, homosaurus, arches, isni and fast. None says so. Add one line to each module docstring.")
- **Kind:** docs
- **Status:** partly done. PR #495 put "Not configured" in a module docstring of every one of them (`sources/ashmol/mapper.py:1`, `sources/mds/mapper.py:1`, `sources/mds/loader.py:3`, `sources/ethan/mapper.py:1`, `sources/ethan/loader.py:3`, `sources/snac/mapper.py:1`, `sources/snac/fetcher.py:1`, `sources/nomisma/fetcher.py:1`, `sources/homosaurus/mapper.py:1`, `sources/homosaurus/fetcher.py:1`, `sources/yale/arches/mapper.py:1`, `sources/yale/arches/harvester.py:1`, `sources/isni/downloader.py:42`, `sources/isni/mapper.py:3`, `sources/fast/loader.py:4`, `sources/fast/mapper.py:4`, `sources/artic/*.py:1`). japan is a live source now (NDL, PR #618) and needs none. Two modules were missed.
- **Approved:** n/a
- **Now:** `sources/ashmol/loader.py` and `sources/nomisma/mapper.py` have no "Not configured" line (`grep -Li "not configured" lux_pipeline/sources/ashmol/*.py lux_pipeline/sources/nomisma/*.py`).
- **To do:** `sources/nomisma/mapper.py`: a module docstring `"""Nomisma concepts as Linked Art. Not configured."""`. `sources/ashmol/loader.py`: `"""Not configured."""` in its module docstring, unless CP-11 deletes ashmol first.
- **Needs:** nothing (CP-11 may make half of it moot).
- **Size:** two lines.

### DUP-2.4. `BnfMapper`, the JSON-LD one

- **From:** `docs/duplication-2026-12-23.md` 2.4.
- **Same work as:** CP-14 (the same class, found by the code-problems list).
- **Kind:** decision
- **Status:** not started
- **Approved:** no (delete or `old/`).
- **Now:** `sources/bnf/mapper.py:256-542` `class BnfMapper(Mapper)`.
  pipeline-configs names `sources.bnf.mapper.BnfXmlMapper` only; nothing in
  the package or tests names `BnfMapper`. Its `guess_type(self, data)`
  (`:280`) reads `new`, an undefined name. Its `reconstitute` (`:261`) is the
  second copy of `LcMapper.reconstitute` (`sources/lc/mapper.py:328`), left
  alone on 2026-12-23 because it "goes with 2.4". `sources/bnf/fetcher.py:57`
  `BnfFetcher` (the JSON-LD fetcher) is unconfigured too (the bnf record
  names `BnfXmlFetcher`) and goes with it.
- **To do:** delete (or move) the class; then `reconstitute` has one copy.
- **Needs:** Rob's decision. (The assessment's M12 leaves this class out for
  the same reason.)
- **Size:** S; about 290 lines.

### CP-14. The JSON-LD `BnfMapper.guess_type` reads an undefined `new`

- **From:** `docs/code-problems-2026-12-09.md`, "Dormant or unconfigured sources that cannot run", row 5 (`sources/bnf/mapper.py`, `BnfMapper`).
- **Same work as:** DUP-2.4, which also takes `BnfFetcher` and the second copy of `reconstitute`. One PR.
- **Kind:** decision (delete or fix)
- **Status:** partly done: marked (`sources/bnf/mapper.py:257-259`, "Not configured: bnf.json names BnfXmlMapper. Its guess_type reads an undefined ``new`` and would fail; transform does not call it.", PR #495). Not fixed or deleted.
- **Approved:** no
- **Now:** `sources/bnf/mapper.py:280-281`, `def guess_type(self, data): typ = new.get('@type', "")`. The class runs from `:256` to the end of the file; `bnf.json` in pipeline-configs names `BnfXmlMapper`.
- **To do:** delete `class BnfMapper` (`:256` to the end) after `git grep -n "BnfMapper\b" lux_pipeline tests ../pipeline-configs` shows only `BnfXmlMapper` uses and the class itself; correct the header comment at `:1-13` if it names the class, and `docs/modules.md`'s bnf section. Or fix `guess_type` to read `data`. Mapping by `BnfXmlMapper` is untouched: `python -m pytest tests/ -q -k bnf` identical.
- **Needs:** Rob: delete (recommended: the dump is RDF/XML) or keep.
- **Size:** half an hour.

### DEV-20. VIAF is configured in pipeline-configs though it is off on purpose, and a never-loaded source blocks the build

- **From:** devbox-install-2026-12-14.md, summary #20 (and #7).
- **Kind:** decision, then a pipeline-configs edit
- **Status:** not started. On databox_dev viaf is disabled by a local
  override.
- **Approved:** no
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
- **Needs:** Rob's confirmation; the build server for the check.
- **Size:** small.

### DEV-7. VIAF's download answers 403

- **From:** devbox-install-2026-12-14.md, summary #7.
- **Same work as:** DEV-20.
- **Kind:** decision
- **Status:** see DEV-20: VIAF has been off on purpose for months, so the
  download is not to be fixed; its record is the question.
- **Approved:** n/a
- **Now / To do / Needs / Size:** DEV-20.

### DUP-1.3. VIAF's code tables are in three places

- **From:** `docs/duplication-2026-12-23.md` 1.3 ("[checked: three tables]").
- **Kind:** fix
- **Status:** not started
- **Approved:** n/a (the list was a work list; Rob asked for particular
  items and this was not one). The NDL question is open with Rob.
- **Now:** `sources/oclc/loader.py:8-18` `INDEX_PREFIXES` (VIAF source code
  to the prefix the identifier index keys with: `"NDL": "japan"`);
  `sources/oclc/mapper.py:33-43` `self.viaf_prefixes` (source code to
  namespace: `"NDL": "http://id.ndl.go.jp/auth/entity/"`, and `"ULAN"`
  beside `"JPG"`); `sources/oclc/reconciler.py:11-21` `self.viaf_prefixes`,
  a copy of the loader's table that **nothing reads** (`grep -rn
  viaf_prefixes lux_pipeline`: the only readers are `oclc/loader.py:85` and
  `oclc/mapper.py:179, 188`, both of the mapper's). The reconciler's
  `ext_hash` (`:23-32`, namespace to index prefix) has no NDL namespace, so
  the loader indexes NDL identifiers as `japan:<id>` and the reconciler
  never asks for one.
- **To do:** one table on the source (the mapper's, with the index prefix
  beside each namespace), read by the loader, the mapper and the
  reconciler's `ext_hash`; delete the reconciler's `viaf_prefixes`. Decide
  the NDL entry: add `"http://id.ndl.go.jp/auth/entity/": "japan"` to what
  the reconciler asks (a behaviour change to reconcile: new matches), or
  stop indexing NDL. Tests first: pin `index_key` (`oclc/loader.py:21-29`)
  and `ViafReconciler.reconcile`'s lookups for each code before the move.
- **Needs:** Rob's answer on NDL, and Rob's VIAF decision (the assessment's
  BUG38 and others "wait with VIAF"; the structure review left
  `sources/oclc` out as asked). VIAF is configured (`pipeline-configs
  subs/sources_cache/viaf.json` names the five `sources.oclc` classes; no
  class is renamed). **Opus writes, Fable reviews** (reconcile lookups).
  The NDL change needs a reconcile comparison on databox_dev.
- **Size:** S without NDL; M with it.

### CP-2. Pleiades `transform` calls a `parse_concept` that does not exist

- **From:** `docs/code-problems-2026-12-09.md`, "Bugs in configured sources and the core", row 2 (`sources/pleiades/mapper.py:207-212`); the same finding as CA-0.18.
- **Kind:** fix
- **Status:** not started
- **Approved:** no (Pleiades place types are deferred by Rob)
- **Now:** `sources/pleiades/mapper.py:209-212`, `elif rectype == "Type": ... return self.parse_concept(record)`; no `parse_concept` in the class.
- **To do:** specified in full as **BUG36** in `docs/reviews/assessment-2026-12-25/bugs.md` (the `"Type"` branch returns None with an `event` until place types are done).
- **Needs:** Rob's yes to BUG36. Mapping the place types themselves stays deferred.
- **Size:** part of BUG36 (10 lines and a test).

### CP-3. Pleiades `guess_type` returns classes, `transform` compares strings

- **From:** `docs/code-problems-2026-12-09.md`, "Bugs in configured sources and the core", row 3 (`sources/pleiades/mapper.py:10, 207-209`).
- **Kind:** fix
- **Status:** not started
- **Approved:** no
- **Now:** `sources/pleiades/mapper.py:10-15` returns `model.Type` or `model.Place`; `:205-209` compares `rectype` with `"Place"` and `"Type"`, and hands `guess_type` the wrapper, not `record["data"]`.
- **To do:** specified in full as **BUG36** in `docs/reviews/assessment-2026-12-25/bugs.md`.
- **Needs:** Rob's yes to BUG36.
- **Size:** part of BUG36.

### CA-0.18. Pleiades `transform` calls a missing `parse_concept`

- **From:** `docs/comment-audit-2026-12-08.md` §0, row 18 (`sources/pleiades/mapper.py:212`); §2's pointer to it is CA-2.148.
- **Kind:** fix
- **Status:** not started (a NOTE in the code says so: `sources/pleiades/mapper.py:210`)
- **Approved:** no
- **Now:** `sources/pleiades/mapper.py:212`, `return self.parse_concept(record)`.
- **To do:** the same finding as CP-2; specified in full as **BUG36** in `docs/reviews/assessment-2026-12-25/bugs.md`.
- **Needs:** Rob's yes to BUG36.
- **Size:** see CP-2.

### CP-1. The person-name label fallback reads an attribute that is never set

- **From:** `docs/code-problems-2026-12-09.md`, "Bugs in configured sources and the core", row 1 (`sources/lux/final/mapper.py:256`); the same finding as CA-0.14.
- **Kind:** decision
- **Status:** not started
- **Approved:** no (Rob said on 2026-12-22 to leave `yuid_personname` and its loader alone)
- **Now:** `sources/lux/final/mapper.py:270`, `pname = self.llm_label_person_names[nm]` inside a bare `except`; the attribute is set nowhere.
- **To do:** specified in full as **BUG37** in `docs/reviews/assessment-2026-12-25/bugs.md` (delete the fallback, wire `label_personname.lmdb`, or leave; it recommends leave, and writes no task).
- **Needs:** Rob's decision (BUG37).
- **Size:** 10 lines to delete; a day to wire.

### CA-0.14. The person-name label fallback reads an attribute that is never set

- **From:** `docs/comment-audit-2026-12-08.md` §0, row 14 (`sources/lux/final/mapper.py:246-256`).
- **Kind:** decision
- **Status:** not started
- **Approved:** no
- **Now:** `sources/lux/final/mapper.py:270`, `pname = self.llm_label_person_names[nm]`.
- **To do:** the same finding as CP-1; specified in full as **BUG37** in `docs/reviews/assessment-2026-12-25/bugs.md`.
- **Needs:** Rob's decision (BUG37).
- **Size:** see CP-1.

### TODO-12. French (any non-English) Wikipedia links are canonicalized to en.wikipedia

- **From:** `docs/to-do.txt` E.12
- **Kind:** fix
- **Status:** not started
- **Approved:** no
- **Now:** pipeline-configs `subs/sources_cache/wikipedia.json`: `"namespace": "https://en.wikipedia.org/wiki/"`, `"matches": ["wikipedia.org/wiki/"]`. `config.py:24` `MATCH_PREFIX` allows any subdomains before a match, so `Config.split_uri("https://fr.wikipedia.org/wiki/X")` matches the wikipedia source and `_canonicalize` (`config.py:719-729`) returns `f"{source['namespace']}{identifier}"` = `https://en.wikipedia.org/wiki/X`: a different article, or none. The `bnf_links` record's note already works around it ("Not ... the French Wikipedia (canonicalize makes it en.wikipedia)").
- **To do:**
  1. Test first (`tests/` with `webui_fixtures.make_configs` and a wikipedia source record of the live shape): `canonicalize("https://fr.wikipedia.org/wiki/X")` is not `https://en.wikipedia.org/wiki/X`; `canonicalize("http://en.wikipedia.org/wiki/X")` and `https://en.m.wikipedia.org/...` (decide) still are.
  2. Config-only fix: change the record's `matches` to `["en.wikipedia.org/wiki/"]` (pipeline-configs PR, `lux config check`). Then a fr link matches no source and `_canonicalize` returns None ("Trash them") unless `wikipedia.org` is in `other_external_matches` (check the system record), in which case it is kept as it is. Decide which: keep other-language links as external equivalents, or drop them.
  3. Count the effect before merging: on databox_dev, how many records' `equivalent` hold a non-en wikipedia URI in the datacaches (wikidata's sitelinks mapper builds only `https://en.wikipedia.org/wiki/{title}`, `sources/wikidata/mapper.py:426`; others come from bnf, dnb, ycba).
  - Must stay identical: every en.wikipedia canonicalization.
- **Needs:** Rob's decision (drop or keep other languages); databox_dev for the count. (Seen in passing: that record's `mapperClass` is `sources.wikipedia.mapper.WpMapper`, without the `lux_pipeline.` prefix; not checked whether the loader of class paths adds it.)
- **Size:** one config line, one test, one count

### WS-F1. bnf's dump has the same record in more than one file: load deadlocks, and which copy wins is a race

- **From:** `docs/warning-survey-2026-12-15.md`, "Not an event log: a finding"
- **Kind:** measurement, then fix
- **Status:** not started. Nothing in `sources/bnf/loader.py` dedupes (`grep -n -i "duplicate\|dedup" sources/bnf/loader.py`: nothing); the datacache's deadlock recovery (`storage/cache/postgres.py:174-180`, `:249-256`, the end-of-run line at `:285` "deadlocked batch(es) were committed one write at a time") is what makes the load finish.
- **Approved:** no
- **Now:** on databox_dev's bnf load (2026-12-14/15): hundreds of `Deadlock in bnf_data_cache while deferring`, each worker ending with about 50 deadlocked batches (about 25,000 writes) committed singly. bnf is loaded from several `tar.gz/entities/raw` files (pipeline-configs `subs/sources_cache/bnf.json`, `input_files.records`: `1.tar.gz`, `2.tar.gz`, ...), sliced across workers, so two workers write the same key. Nothing is lost, but the load is slower and the datacache is not deterministic for those records.
- **To do:**
  1. Measure (databox_dev, where the dumps are): for each tar, list member names and record identifiers (`BnfLoader`'s identifier rule); count identifiers in more than one file; for a sample of 100, diff the two copies. Report: how many, same or different, and if different which file is newer.
  2. If identical: nothing to choose; give bnf `"slice": "files"`-style ownership so one worker owns a key, or accept and lower the message to one summary line. If different: pick deterministically (e.g. the later file wins: load files in order, or a loader rule that skips a record already stored this run from an earlier file). That is a `BnfLoader` override or a DSL option, not a new module; ask Rob which before writing it.
  3. Test: two tars with one shared identifier and different content load to the same datacache content for worker counts 1 and 4.
  - pipeline-configs: possibly a `slice` key on `bnf.json` (companion PR, `lux config check`).
- **Needs:** databox_dev (the dumps and the load logs); Rob's choice between dedupe rules
- **Size:** measurement 1 hour; fix small

### CA-2.132. `wikidata/mapper.py`: the `if 0:` block (genre, movement, depicts, subject)

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, fast, getty, bnf, orcid, oclc, `wikidata/mapper.py:51-58, 82-84, 296-301, 456-505, 520-522, 980-990, 1156-1158` (Noisy: dead blocks and stale notes, [REMOVE], keeping one-line rationales). The block is also the row `sources/wikidata/mapper.py:911` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status:** partly done. #495 removed 76 lines of the file (`git show 59178252 --stat -- lux_pipeline/sources/wikidata/mapper.py`): the commented PREF_MAP rows, the precision print, the language list, the "Don't show residences" block, the gender print and the transform header notes are gone. The old `:980-990` block is code, so #495 left it.
- **Approved:** n/a
- **Now:** `sources/wikidata/mapper.py:873-882`: `if 0:` / `# FIXME: This causes a mess` / `genre = data.get("P136", None)` ... `top.shows = vi`. Never runs. (Smaller leftovers that were not in the audit's list, an implementer may take with it: the commented `residence` lines at `:590-595`, and a bare `# FIXME` at `:733` under `# codes for currencies`.)
- **To do:** delete `:873-882`, or replace it with one rationale line: `# genre (P136), movement (P135), depicts (P180) and subject (P921) are not mapped: a VisualItem made here "causes a mess"`. The mapper's output must not change (the block never ran): run `python -m pytest tests/ -q`.
- **Needs:** nothing (Rob may prefer the rationale line to plain deletion). The same lines as CP-32, and part of M7 in `docs/reviews/assessment-2026-12-25/structure.md`: one PR.
- **Size:** ten lines.

### CP-32. `sources/wikidata/mapper.py`: an `if 0:` block

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 15 (`sources/wikidata/mapper.py:911`); part of CA-2.132.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `sources/wikidata/mapper.py:873-882`, `if 0:` / `# FIXME: This causes a mess` (genre, movement, depicts, subject).
- **To do:** the same lines as **CA-2.132** below; also part of **M7** in `docs/reviews/assessment-2026-12-25/structure.md` ("the `if 0:` block (`:873-882`) deleted"). One PR does all three ids.
- **Needs:** M7's approval, or do it alone: delete the block, `mapcmp2.py` identical.
- **Size:** ten lines.

### CA-2.158. `yale/yuag/mapper.py`: the `if False:` block

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: the rest, `yale/yuag/mapper.py:103-136`, `yale/library/mapper.py:129-131`, `yale/arches/*`, `yale/ipch/mapper.py:18` (Noisy: dead blocks, [REMOVE]). The yuag block is also the row `sources/yale/yuag/mapper.py:105` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status:** partly done. `yale/library/mapper.py`'s "SBX testing" block and `yale/ipch/mapper.py`'s "Do any messing around here" are gone (#495); `yale/arches/harvester.py` and `mapper.py` are marked "Not configured" (`:1`). The yuag block is code, so #495 left it.
- **Approved:** n/a
- **Now:** `sources/yale/yuag/mapper.py:95-118`: `if False:` / `if 'dimension' in data:` ... nomisma-axis and AAT-page URI rewrites on dimension units and `referred_to_by` classifications. Never runs (and `:104` is a `==` where `=` was meant).
- **To do:** delete `:95-119`. The mapper's output must not change (the block never ran): `python -m pytest tests/ -q`. If the rewrites are still wanted they are record fixes (the `record_fixes` artifact), not mapper code: say so in the PR, do not port them.
- **Needs:** nothing. The same lines as CP-33, and part of M3 in `docs/reviews/assessment-2026-12-25/structure.md`: one PR.
- **Size:** 25 lines.

### CP-33. `sources/yale/yuag/mapper.py`: an `if False:` block

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 16 (`sources/yale/yuag/mapper.py:105`); part of CA-2.158.
- **Kind:** fix (dead code)
- **Status:** not started (a comment now says what was switched off: `:93-94`, "Switched off (2022-08-15 fixes): a dimension's unit out of its list, nomisma's axis to Wikidata, AAT page URIs to AAT ids")
- **Approved:** no
- **Now:** `sources/yale/yuag/mapper.py:95`, `if False:` to about `:118`.
- **To do:** the same lines as **CA-2.158** below; also part of **M3** in `docs/reviews/assessment-2026-12-25/structure.md` ("yuag's `if False:` block (`:93-118`)"). One PR does all three ids.
- **Needs:** M3's approval, or Rob's word that the three fixes are never coming back; then delete the block.
- **Size:** 25 lines.

### CP-34. `sources/dnb/mapper.py`: an `isA` statement read and not mapped

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 17.
- **Kind:** decision (map it, or delete the read)
- **Status:** not started (a comment now says so: `:176`, "# read but not mapped")
- **Approved:** no
- **Now:** `sources/dnb/mapper.py:175-177`: `if "isA" in rec:` / `# read but not mapped` / `isa = rec["isA"]`.
- **To do:** delete the three lines (output identical), or map `isA` as a classification of the Group: that changes DNB Group records and needs a look at what the values are (`lux show dnb:<id> --raw` on a few on databox_dev) and which of them have AAT equivalents.
- **Needs:** Rob: is DNB's `isA` wanted? If not, delete.
- **Size:** three lines to delete.

### CP-35. `Cleaner`: an unused `my_equivs` and an `elif ... broader: pass`

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 18 (`sources/lux/final/mapper.py`).
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `sources/lux/final/mapper.py:868`, `my_equivs = data["equivalent"] if "equivalent" in data else []` (never read); `:894-895`, `elif data['type'] in ['Type', 'Language', 'Currency', 'MeasurementUnit', 'Material'] and "broader" in data: pass`.
- **To do:** specified in full as **M25** in `docs/reviews/assessment-2026-12-25/structure.md` ("delete `my_equivs` and the empty `elif`").
- **Needs:** M25's approval.
- **Size:** three lines.

### CA-2.90. `Mapper.post_mapping`: the "fix_links killed record" log cannot run

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/base/`, `storage/cache/`, `storage/marklogic/`, `base/mapper.py:21, 32-34, 366-367` (Noisy: vague FIXMEs, an unreachable log, [REMOVE]). The same lines are the row `process/base/mapper.py:360` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status:** partly done. The FIXMEs at old :21 and :32-34 were removed by PR #495 (59178252; `grep -n FIXME process/base/mapper.py` finds none). The unreachable log is still there: #495 changed comments only.
- **Approved:** n/a
- **Now:** `process/base/mapper.py:385-387`:
  `record = self.fix_links(record)` / `if record is None and self.debug:` / `logger.error(f"fix_links killed record")`. `fix_links` (`:296`) returns its argument on every path, so the test is true only when `post_mapping` was handed None.
- **To do:** delete the two lines at `:386-387`. Leave `:389-390` (`trash_different killed record`) unless `trash_different_from` is also shown never to return None (not checked here). No test names the message (`grep -rn "killed record" tests/` to confirm). No docs, no pipeline-configs.
- **Needs:** nothing. The same lines as CP-23.
- **Size:** two lines.

### CP-23. `Mapper.post_mapping` logs "fix_links killed record", which cannot happen

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 5 (`process/base/mapper.py:360`); part of CA-2.90.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `process/base/mapper.py:385-387`: `record = self.fix_links(record)` / `if record is None and self.debug:` / `logger.error(f"fix_links killed record")`. `fix_links` returns its record on every path.
- **To do:** the same lines as **CA-2.90** below, where the edit is specified (delete `:386-387`; output identical).
- **Needs:** nothing.
- **Size:** two lines.

### CA-2.98. `LmdbReconciler.get_keys_like`: a `pass` stub nothing calls

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/base/`..., `base/acquirer.py:20, 174`, `base/index_loader.py:233`, `base/reconciler.py:160-170` (Noisy: dead code, [REMOVE] "(and the `get_keys_like` stub)"). Also the row `process/base/reconciler.py:241` of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code removal)
- **Status:** partly done. The commented-out blocks at the four locations are gone (#495; the old `reconciler.py:160-170` block that called `get_keys_like` in a comment is removed, and `grep -n '^ *# *\(print\|if \|for \)' process/base/acquirer.py process/base/index_loader.py process/base/reconciler.py` finds nothing). The stub itself remains.
- **Approved:** n/a
- **Now:** `process/base/reconciler.py:256-258`: `def get_keys_like(self, which, key):` / `# Use set_range()` / `pass`. `grep -rn get_keys_like lux_pipeline tests` finds only this definition.
- **To do:** delete the method (three lines and the blank after). Run `python -m pytest tests/ -q`.
- **Needs:** nothing. The same lines as CP-25.
- **Size:** three lines.

### CP-25. `LmdbReconciler.get_keys_like` is a `pass` stub nothing calls

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 7 (`process/base/reconciler.py:241`); part of CA-2.98.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `process/base/reconciler.py:256-258`: `def get_keys_like(self, which, key):` / `# Use set_range()` / `pass`. `git grep -n get_keys_like` finds only this definition.
- **To do:** the same lines as **CA-2.98** below: delete the method.
- **Needs:** nothing.
- **Size:** three lines.

### CA-2.82. `xpath_ops.py`'s `__main__` demo that makes a network request

- **From:** `docs/comment-audit-2026-12-08.md` §2 `process/*.py`, `collector.py:90,108,236`, `utils/mapper_utils.py:23-24,114,118`, `utils/xpath_ops.py:263-268` (Noisy: prints, "ABANDON ALL HOPE", a dead `__main__`; [REMOVE]). Also the `process/utils/xpath_ops.py:263` row of `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code".
- **Kind:** fix (dead code)
- **Status:** partly done. #495 removed the collector's commented prints and `mapper_utils`' banner and prints (no `print` or `ABANDON` left in either). The `__main__` block is still there.
- **Approved:** n/a
- **Now:** `process/utils/xpath_ops.py:263-267`: `if __name__ == "__main__":` / `import requests` / `resp = requests.get("https://lux.collections.yale.edu/data/object/436afada-...")` and the lines after it to the end of the file.
- **To do:** delete from `if __name__ == "__main__":` to the end of the file. Nothing runs the module as a script (`grep -rn "xpath_ops" tests/ lux_pipeline/ | grep -i main` finds nothing). Run the xpath tests (`python -m pytest tests/ -q -k xpath`).
- **Needs:** nothing. The same code as CP-31.
- **Size:** minutes.

### CP-31. `process/utils/xpath_ops.py` has a `__main__` demo that makes a network request

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 14 (`process/utils/xpath_ops.py:263`); part of CA-2.82.
- **Kind:** fix (dead code)
- **Status:** not started
- **Approved:** no
- **Now:** `process/utils/xpath_ops.py:263-266`: `if __name__ == "__main__":` / `import requests` / `resp = requests.get("https://lux.collections.yale.edu/data/object/436afada-...")`.
- **To do:** the same lines as **CA-2.82** below: delete from `:263` to the end of the file.
- **Needs:** nothing.
- **Size:** the block.

### CA-1.5. `Mapper.extract_index_data`: a hook nothing implements, and a docstring that is stale again

- **From:** `docs/comment-audit-2026-12-08.md` §1, bullet 5 (`process/base/mapper.py:240-247` and `process/base/loader.py:978-980`).
- **Kind:** fix
- **Status:** partly done: PR #495 wrote the audit's sentence, and the code has since moved on. `process/base/mapper.py:257-259` says "No mapper implements it and nothing reads these files yet; the wikidata and viaf loaders still write their own equivs CSVs." The second half is false since 147be96d ("Wikidata and VIAF index rows come from the load, not temp CSVs"): those loaders write index rows through `Loader.index_entries` (`process/base/loader.py:967-971`, `sources/wikidata/loader.py:15`).
- **Approved:** yes for the removal (IN1 is marked approved in the assessment's README)
- **Now:** `process/base/mapper.py:251-260` (`extract_index_data` returns `{}`); `process/base/loader.py:997-1005` writes its result to `temp_file_handles`; no mapper overrides it.
- **To do:** specified in full as **IN1** in `docs/reviews/assessment-2026-12-25/architecture.md` (delete the method, `temp_file_handles`, `open_temp_files` / `close_temp_files` and the block in `post_store_record`). **M26** in `structure.md` is the docstring-only version, done only if IN1 is refused: then the sentence ends at "nothing reads these files."
- **Needs:** nothing.
- **Size:** IN1: about 60 lines removed.

### CA-2.145. `lc/mapper.py`: one leftover question comment

- **From:** `docs/comment-audit-2026-12-08.md` §2 Sources: wikidata, lc, ..., `lc/mapper.py:625..1013, 832-845, 913`, `lc/loader.py:185`, `lc/harvester.py:87`, `orcid/mapper.py:51-55,104` (Noisy: prints and changelogs, [REMOVE] / shorten).
- **Kind:** docs
- **Status:** partly done. The commented prints (`grep -c '# print' sources/lc/mapper.py` = 0), the "Three separate bugs" changelog, `lc/loader.py`'s `# idt =`, and `orcid/mapper.py`'s changelog and `# return make_datetime` are gone (#495); `lc/harvester.py` was deleted (7efcfbf3). The old `:913` comment is still there.
- **Approved:** n/a
- **Now:** `sources/lc/mapper.py:848`: `# affiliation as ... self?` above `affa = aff["madsrdf:hasAffiliationAddress"]`.
- **To do:** replace with what the branch does (read `:847-860` first), e.g. `# an affiliation that is only an address`, or remove the line.
- **Needs:** nothing.
- **Size:** one line.

### STRUCT-D1. `InputEntry` and `IdentifierRule` out of `Loader` **BASE CLASS**

- **From:** `docs/structure-2026-12-24.md` D1; tasks "D1. `InputEntry` and
  `IdentifierRule`".
- **Kind:** move
- **Status:** not started. Waiting on the databox_dev load comparisons (see
  DUP-4.1): GeoNames old loader against the DSL was identical on 13.5M
  records; the ORCID and Wikidata sample-load comparisons have run
  (`~/lux/restore-test/day9.sh`, log `day9.log`) and **have not been read**.
- **Approved:** yes (Rob, 2026-12-24, including the change to `Loader`; to
  be done after the load comparison, as recommended, "so two changes to the
  loader are not checked by one run").
- **Now:** `process/base/loader.py` (1,361 lines) `Loader` (`:215`) does two
  jobs: walking a dump, and working out what one `input_files` entry means.
  The second:
  - constants `IDENTIFIER_SOURCES` (`:147`), `IDENTIFIER_STEPS` (`:148`),
    `DEFAULT_IDENTIFIER_FORM` (`:149`), `_OUTSIDE` (`:169`);
  - `entry_identifier(entry, spec)` (`:839`), `entry_include(entry)`
    (`:1097`), `entry_slice(entry)` (`:1122`): check and expand one key of an
    entry dict;
  - `configured_identifier(load_type, spec)` (`:890`),
    `configured_entries(load_type)` (`:1081`), `configured_type` (`:1085`),
    `configured_include` (`:1110`), `configured_slice` (`:1116`): the same
    "for the config's one entry";
  - the result travels as a dict, `info = {"path", "fmt", "slice",
    "include", "identifier"}`, built in two places (`override_file`
    `:1166-1176`; `prepare` `:1238-1251`) and read in the walk
    (`_load_files` `:1292-1303`);
  - the identifier rule is a second dict (`{"from", "fields", "form"}`),
    read through `self._identifier_rule` (`:270`) by `tab_prefix` (`:675`),
    `extract_identifier` (`:776`), `name_identifier` (`:794`),
    `shape_identifier` (`:808`) and `_skip_outside` (`:833`).
  Nothing outside `loader.py` calls the `entry_*` / `configured_*` methods
  (checked at HEAD). Readers of `my_files` as dicts outside it:
  `sources/geonames/loader.py:97-104, 122-123` (reads and **rewrites**
  `info["path"]` and `info["fmt"]`), `sources/orcid/loader.py:162` (builds
  `{"path", "fmt", "slice"}` dicts), and tests: `test_loader_dsl.py` (about
  14 sites, two comparing the whole dict, `:265, 531, 576`),
  `test_loader_file_slicing.py:162, 172, 196`, `test_geonames_loader.py:76`,
  `test_orcid_loader.py:36-60`, `test_lc_loader.py:80, 150`,
  `test_loader_dsl_hooks.py:198`, `test_cli_guess_dump_type.py:164`,
  `test_sniff.py:374`, `test_load_task.py:44-53` (a stand-in loader that
  sets `my_files`).
- **To do:**
  1. Confirm: `grep -rn 'configured_\(entries\|type\|include\|slice\|identifier\)\|entry_\(identifier\|include\|slice\)' lux_pipeline tests | grep -v process/base/loader.py`
     is empty but for test names; find every reader of `my_files` and of an
     `info[...]` key (list above).
  2. Tests first: unit tests of `IdentifierRule.parse` for every error
     message in `entry_identifier` (word for word), and of `of_record` /
     `of_name` / `shape`.
  3. Two small classes in `loader.py`:

     ```python
     class IdentifierRule:
         def __init__(self, source, fields, form, namespace=""): ...
         @classmethod
         def parse(cls, value, spec, who, namespace): ...   # entry_identifier; None for today's rule
         def of_record(self, data): ...    # the fields in order, shaped; _OUTSIDE; None
         def of_name(self, name): ...      # None when the rule reads the record
         def shape(self, value): ...       # shape_identifier

     class InputEntry:
         def __init__(self, path, spec, slice="records", include=None, identifier=None): ...
         @classmethod
         def parse(cls, entry, loader): ...           # one input_files entry
         @classmethod
         def configured(cls, loader, load_type): ...  # the config's one entry, or None
         @property
         def file_level(self): ...
     ```

     `Loader.my_files` is a list of `InputEntry`; `self._identifier_rule` an
     `IdentifierRule` or None. `InputEntry.override(path, path_type, ...)`
     replaces the dict `override_file` builds.
  4. Move the code. Each `ValueError` text is unchanged.
  5. `Loader.extract_identifier(data)`, `make_identifier(value)`,
     `prepare(...)`, `make_json`, the `iterate_*` methods and the `should_*`
     hooks **keep their names, signatures and meaning**: 18 definitions in
     the sources override them (`grep -rn 'def extract_identifier\|def
     make_identifier\|def prepare' lux_pipeline/sources`). The base versions
     delegate to the rule.
  6. Sources that read `info["path"]` or set `my_files` (GeoNames, ORCID)
     and the tests above change to the class. `InputEntry` must allow what
     `GnLoader.prepare` does (replace an entry's path and spec).
  - Must stay identical: the identifier every record is stored under; which
    records are skipped as outside the namespace and the warning; the
    slicing; all error messages (they are `lux config check`'s output).
  - Tests: `tests/test_loader_dsl.py`, `test_loader_dsl_hooks.py`,
    `test_loader_file_slicing.py`, `test_load_task.py`,
    `test_load_nothing_configured.py`, and each source's loader test.
  - Docs: `docs/modules.md` (grep `input_files`), `docs/loader-dsl.md` where
    it names a method, `docs/codebase.md` "The loader's input_files grammar".
  - Verify, **needs databox_dev**: `lux load` of one source of each shape (a
    Yale unit, `ils` sliced by file, wikidata, an LMDB or tabjson export)
    with `--max-records`, datacache keys compared before and after.
  - The assessment's loader items (IN1, IN5, IN49 to IN54) go before or
    after this, never beside it (same class); BUG47's three lines may be
    folded in.
- **Needs:** the ORCID and Wikidata comparisons read (DUP-4.1); databox_dev
  for the check.
- **Size:** M; about 240 lines leave `Loader`; every source loads through it.

### DEV-14. The `graph`, `dict` and `array` containers read a whole file in every worker; Postgres is the OOM killer's victim

- **From:** devbox-install-2026-12-14.md, summary #14 (and #6, the same
  event), "22:28", and "Still to do" item 1.
- **Kind:** fix (two parts: the loader; the box)
- **Status:** partly done. pipeline-configs #58 gave pleiades' places
  entry `"slice": "files"` (one worker reads the file) and #59 disabled
  pleiades "until its loader streams the graph" (Rob); `pleiades.json` is
  still `"disabled": true`. The loader does not stream. The systemd
  drop-in on the box: UNVERIFIED.
- **Approved:** no
- **Now:** `lux_pipeline/process/base/loader.py:529-552`: `iterate_dict`,
  `iterate_array` and `iterate_graph` each do `data = json.load(fh)`;
  pleiades' 1.87 GB file is about 10 GB parsed. On databox_dev
  `postgresql@16-main` has `OOMPolicy=stop`, so one killed backend stops
  the server.
- **To do:**
  1. Loader: stream the three containers (an incremental parser such as
     `ijson` over `file_opener`'s handle, yielding each member; `_add_total`
     then cannot know the count up front, so the bar is indeterminate or
     counts as it goes). Tests in `tests/test_loader_dsl.py`: the same
     members in the same order as today for each container, and a
     many-member file read without holding it whole. `docs/loader-dsl.md`
     Troubleshooting ("A worker runs out of memory: `array`, `dict`,
     `graph` or `xmls` parse the whole file") changes. A new dependency
     goes in `pyproject.toml`.
  2. The box (sudo): a drop-in for `postgresql@16-main` with
     `OOMPolicy=continue` and `OOMScoreAdjust=-900`.
  3. The assessment's DS2a (`issues-tasks.md`, "Pleiades: enable the
     places") removes `"disabled": true` without streaming, relying on
     `"slice": "files"`: one worker, about 10 GB. Say which is meant.
- **Needs:** Rob: is one 10 GB worker acceptable (then only part 2 and
  DS2a), or is streaming wanted; sudo on the box.
- **Size:** loader medium; drop-in minutes.

### DEV-5. `lux load --type export` with no file reports success having loaded nothing

- **From:** devbox-install-2026-12-14.md, summary #5.
- **Kind:** fix
- **Status:** not started. `load_export2` is gone, but its successor has
  the same fault.
- **Approved:** no (the assessment's IN49 proposes removing the method).
- **Now:** `lux_pipeline/process/base/loader.py:1338` `load_export`: "if not
  os.path.exists(fn): logger.error(fn); return None";
  `lux_pipeline/process/tasks/load_task.py:121-125` then returns
  `"load_export"` and the run exits 0.
- **To do:** IN49 in `docs/reviews/assessment-2026-12-25/architecture-tasks.md`
  ("`load_export` removed") is this fix: with it, a `--type export` load of
  a source with no `export` entry logs "No configured file" and loads
  nothing. If IN49 is not taken, raise `FileNotFoundError` naming the path
  in `load_export` (test in `tests/test_load_task.py`) so the worker fails.
  `docs/loader-dsl.md` ("`--type export` with no `export` entry falls back
  to the older export loader") changes with either.
- **Needs:** Rob's decision on IN49.
- **Size:** small.

### DEV-4. The internal sources have no `export` entry

- **From:** devbox-install-2026-12-14.md, summary #4.
- **Kind:** fix (pipeline-configs)
- **Status:** not started. pipeline-configs `subs/sources_cache/`:
  `ipch.json` has `input_files.records` with a `path` and no `url`;
  `ycba.json` and `ypm.json` have `records` with URLs; `pmc.json` and
  `yuag.json` have only `dumpFilePath`; none has `input_files.export`.
  gbif got one in pipeline-configs #56.
- **Approved:** no
- **Now:** on a new machine `lux load --source ipch,pmc,ycba,ypm,yuag`
  fails (no configured `records` file exists) and the sources' LUX exports,
  which are what a new machine is given, load only with `--type export
  --file ./<src>` one source at a time.
- **To do:** in pipeline-configs, give each of the five an
  `input_files.export` list as `gbif.json` has (`path`, `"type":
  "lines.gz/tabjson"`, `"slice": "files"`, and a `url` where the export is
  published); `lux config check`; `lux download --source <src> --type
  export` then `lux load --source <src> --type export` on databox_dev, the
  datacache counts equal to the ones the `--file` loads gave (ypm ~2.7M,
  yuag ~477k, pmc ~188k, ycba ~143k, ipch 8,848). The assessment's IN1 and
  IN49 (`architecture-tasks.md`) change the same keys: do it with them.
- **Needs:** Rob: where each unit's export is published (the S3 URLs);
  databox_dev.
- **Size:** small.

### DEV-21. `"slice": "files"` gives each worker every Nth file up front

- **From:** devbox-install-2026-12-14.md, summary #21.
- **Kind:** feature (an idea)
- **Status:** not started.
- **Approved:** no
- **Now:** `lux_pipeline/process/base/loader.py:363-367` `_take_file`:
  "idx % self.max_slice == self.my_slice". Files of unequal size leave
  most workers idle at the end (wikimedia's last two workers ran alone for
  about 45 minutes).
- **To do:** if wanted: hand the next file to whichever worker is free (a
  shared claim, a file per claim, in the run directory), keeping "every
  record is processed by exactly one worker" and `--my-worker` (a slice
  run alone must still know its files, so the static rule stays for it).
  A cheaper version: order the files by size and deal them largest first.
- **Needs:** Rob: worth it or not.
- **Size:** medium (the claim), small (dealing by size).

### DEV-19. A load-fed index cannot be made from a datacache loaded before the index was load-fed

- **From:** devbox-install-2026-12-14.md, summary #19.
- **Kind:** decision
- **Status:** not started ("worth considering").
- **Approved:** no (Rob's answer on the day: reload wikidata).
- **Now:** `lux_pipeline/artifacts/indexes.py:229-230`: with no complete
  set of rows, `SourceIndex.blockers` answers "no complete <index> rows
  from a load of <source>" and `lux load --source <source>`: a six-hour
  reload for wikidata.
- **To do:** if wanted: when a load-fed index has no rows and the datacache
  has records, build it from the datacache with the index loader the
  not-load-fed indexes use (slower, no dump needed), marked in the
  manifest's `from`. Otherwise close this: reloading is the answer.
- **Needs:** Rob.
- **Size:** medium if done.

## Artifacts

### ARTDOC-1. One artifact record both generated and downloaded (publishing)

- **From:** docs/artifacts.md, "Later: generated in one place, downloaded everywhere else" (section removed) and the "To come back to" bullet of "Not in these PRs" (removed). Still mentioned in `docs/modules.md`, `artifacts/` section: "One record both generated and downloaded (publishing) is deferred."
- **Kind:** feature (needs decisions first)
- **Status:** not started. `lux artifact` has no publish option (`lux_pipeline/cli/artifact.py`: the only "publish" is `--from-file`, which installs a local file as the artifact). A record is generated (`generatorClass`) or downloaded (download keys, `artifacts/download.py` `Download`), never both.
- **Approved:** no. The source says "to come back to once there is somewhere to publish to".
- **Now:** every installation runs each generator itself, so a laptop or test instance needs the SPARQL endpoints, Google credentials and source datacaches the generators read.
- **To do:** the design as written in the removed section: one record says how to generate an artifact and where its published copy is downloaded from. The build machine generates and publishes the files with their manifest entry; every other installation downloads the published copy instead of running the generator. The published manifest entry travels with the files, so the downloader checks the md5s, takes the publisher's `generated_at` as the artifact's age (not the download time), and compares `record_sha256` to see whether the publisher's record matches its own. Since the section was written the upload records exist (`subs/uploads_cache`, `BaseUploader`, `lux upload`, S3 through `process/network/s3.py`), so publishing is probably an uploader, not a new `lux artifact` option: check "Where new code goes" in `docs/codebase.md` and ask Rob. Tests on `tests/webui_fixtures.py`. Update `docs/artifacts.md` "Downloaded or generated" and `docs/modules.md`.
- **Needs:** Rob's decisions on the three questions the section left open: (1) where artifacts are published (S3 bucket, GitHub release, HTTP directory) and which command publishes; (2) how an installation chooses: a base configuration key saying generate or download, or download whenever the generator cannot run here (missing source, no credentials); (3) confirm the manifest-with-files rule above. A pipeline-configs companion PR for the new keys.
- **Size:** medium to large (one PR for publishing, one for the download side).

### TODO-1. Artifacts a new machine cannot make

- **From:** `docs/to-do.txt` A.1
- **Kind:** decision, then fix
- **Status:** partly done. Of the three named: `ils_ycba_links` is a download (`artifacts.copied.TableDownload`, pipeline-configs `subs/artifacts_cache/ils_ycba_links.json`; PR #476); `periods_by_name` is generated from the ils and lcsh datacaches (`artifacts.periods.PeriodsByName`; PR #473); `llm_matches` became `ai_links` (`artifacts.ai.AiResults`), read from chai-engine's Postgres (`LUX_CHAI_DSN`) or a JSONL dump with `lux artifact --type ai_links --read FILE`. No artifact record copies a hand-made `data_dir` file any more: every `"from"` in pipeline-configs `subs/artifacts_cache/*.json` is `package:...`.
- **Approved:** no
- **Now:** a machine with neither chai access nor a dump cannot make `ai_links`, so cannot make `pairs`, and a build stops: `docs/install.md:190-194` "an installation ... with neither chai nor a dump of it for `ai_links`, cannot make `pairs` ... and a build stops on them". `wikidata_lux_id_edits` is disabled off production.
- **To do:** decide what an outside installation does about `ai_links`: (a) publish a dump (S3, as the idmap backup is) and give the record an `input_files` fallback; (b) let a store be made without a member whose only problem is "no access" (`Artifact.cannot_make_steps`, `artifacts/artifact.py:280`; c6728a2f already makes a store with a failed member's usable old files, which a new machine does not have); (c) document that an outside installation removes `ai_links` from `pairs` with a local override (`LUX_LOCAL_CONFIG`, `pairs.json` patch) and say so in `docs/install.md` section 3. (c) needs no code. Tests for (b): `tests/test_artifact*.py`, a store with one member that cannot be made and has no files.
- **Needs:** Rob's decision; overlaps the assessment's AR14 ("What a build's artifact check covers", `architecture.md:964`)
- **Size:** (c) a paragraph; (b) about 40 lines

### TODO-2. A fresh instance with no access to the Google Sheet

- **From:** `docs/to-do.txt` A.2
- **Kind:** decision
- **Status:** partly done. An export of the sheet can be read once: `lux artifact --type google_sheets --read <workbook.xlsx or directory of CSVs>`; the build's artifacts phase then "cannot fetch the sheet, says so, and carries on with that copy" (`docs/install.md:376-379`; `artifacts/sheets.py:66` `reads_file`). With no record there is no sheet (`artifacts/sheets.py:25` "No record, no sheet: nothing is fetched").
- **Approved:** no
- **Now:** an installation with no credentials and no export cannot make `google_sheets`, hence none of `pairs`, `entity_judgments`, `record_fixes`, `rule_tables`, and the build stops (`docs/install.md:190-194`).
- **To do:** decide whether that is right (the proposal's "skip with a warning", or a published CSV export the record can download). If a published export: an `input_files` entry on the `google_sheets` record read by `SheetArtifact` when there are no credentials (the `--read` code path), pipeline-configs companion PR. If not: nothing; `docs/install.md` already explains the `--read` route.
- **Needs:** Rob's decision (the sheet's content is curatorial; publishing it is theirs to decide)
- **Size:** small either way

### ARTDOC-2. `rsync` and `s3` downloads for an artifact that is a directory

- **From:** docs/artifacts.md, "Downloaded or generated" (the paragraph "Neither is supported now ... until an artifact needs it", kept) and the last bullet of "Not in these PRs" (removed). Also `docs/modules.md`, `artifacts/` section: "`rsync` and `s3` refused for now".
- **Kind:** feature
- **Status:** not started.
- **Approved:** no ("until an artifact needs it"; none does today).
- **Now:** refused twice: `lux_pipeline/artifacts/download.py:64-67` (`download_problems`: "{key} is not supported for an artifact yet (an {key} download is a directory, not a list of files): use input_files") and `download.py:132-134` in `Download.generate`.
- **To do:** only when an artifact needs it. Then: `files` names the directory, the manifest lists what arrived in it (one entry per file); `Download` passes the `rsync` / `s3` entry to the source transfer code (`process/network/`), pointed into `make`'s temporary directory; `maxShrink` needs a row or file count for a directory; remove both refusals and their tests; fix the two doc sentences.
- **Needs:** an artifact that needs it.
- **Size:** small to medium.

### ARTDOC-3. `place_parentheticals`: LCNAF's own place headings, and a Wikidata parent where LC has no heading

- **From:** docs/artifacts.md, "Record rules", the `place_parentheticals` paragraph ("Not yet: ...", kept as a statement of what the generator does not do).
- **Kind:** feature
- **Status:** not started for both halves.
- **Approved:** no.
- **Now:** `lux_pipeline/artifacts/places.py` `read_library` (about line 207) counts parentheticals only in the `library` source's Place records (`cache.iter_records_type("Place")`). The `ParentheticalPlace` rule runs on LCNAF records too, but LCNAF's own headings contribute no table entries. Wikidata is consulted only through the links of an LC record that was found (`wikidata_tgns(links)`, about line 291), so a piece with no LC heading gets no parent.
- **To do:** (a) LCNAF headings: the doc gives the two obstacles: LCNAF's datacache cannot be read by type cheaply, and the label index keeps labels lower-cased while the tables are keyed as written. So it needs either a pass over the LCNAF datacache or an index that keeps the label as written. (b) Wikidata fallback: look the piece up among Wikidata place labels when no LC heading matches; this needs a Wikidata label index restricted to places, which does not exist. Measure first: the 2026-12-05 run left 12,951 of 125,033 library parentheticals with nothing (`place_parentheticals/unresolved.tsv` on the build server lists them, most records first). Tests beside the existing places tests; the tables for today's inputs must not lose entries.
- **Needs:** the build server's `unresolved.tsv` to size the gain; a decision from Rob on whether either is worth it.
- **Size:** medium each.

### ARTDOC-4. Default `maxAgeDays` of a source index

- **From:** docs/artifacts.md, "Source indexes" > "Open" (section removed).
- **Kind:** decision / measurement
- **Status:** not started.
- **Approved:** n/a
- **Now:** `lux_pipeline/config_schema.py:189` `ENTRY_KEYS = {"maxAgeDays": 90, ...}`; the source said "90 is a guess; the right number depends on how often the big sources are reloaded."
- **To do:** decide the number from how often LCNAF, LCSH, wikidata and VIAF are actually loaded (run records under `log_dir` on the build server), change the default in `config_schema.py` (and the text at `config_schema.py:718`), or set per-index values in pipeline-configs.
- **Needs:** Rob; build-server load history.
- **Size:** trivial once decided.

### ARTDOC-5. Members the stores were designed for that have not arrived

- **From:** docs/artifacts.md, the families table under "Applied changes" (the "coming:" items, kept) and "The first artifacts" item 11 (kept).
- **See also:** its class-judgments part is AIA-B3, which gives the record's content.
- **Kind:** feature / data
- **Status:** partly done.
  - Class judgments ("places that should be concepts"): code done, `lux_pipeline/artifacts/ai_classes.py` `ClassOverride`, a member of `entity_judgments`. No record in pipeline-configs `subs/artifacts_cache/` (checked: no class-override record among its 21 files); `docs/modules.md` says "no pipeline-configs record until chai has the task".
  - `part_of` / `broader` links to remove: the mechanism exists (`record_fixes` operations `DELETE`, `UNLINK`, `lux_pipeline/artifacts/stores/record_fixes.py:29`); no generator makes such rows.
  - Bad equivalent links: the mechanism exists (different-from pairs: the sheet's Different From tab, `ai_links`); no generator.
  - Person names parsed into components: not started, see ARTDOC-7.
- **Approved:** the design (2026-12-02) names them as coming; none is scheduled.
- **To do:** class judgments: add the `class_override` artifact record to pipeline-configs and to `entity_judgments`' members once chai-engine has the task. The other two need a source of rows (a curator tab or a chai task) before any code.
- **Needs:** the chai-engine task; Rob to say which of the others is wanted.
- **Size:** small (a config record) for class judgments; unknown for the others.

### AIA-B3. `class_override` has no record in pipeline-configs

- **From:** ai-artifacts.md "Building it" 3 (now "What is built" 3).
- **Same work as:** the class-judgments part of ARTDOC-5.
- **Kind:** feature (pipeline-configs)
- **Status:** partly done: the processor is built
  (`lux_pipeline/artifacts/ai_classes.py:33` `ClassOverride`); pipeline-configs
  `subs/artifacts_cache/` has `ai_links.json` only.
- **Approved:** yes (Rob's reviews, 2026-12-15), to be added when a chai
  workflow writes the task.
- **To do:** when one does: an `AiResults` record with `"task":
  "class_override"`, `"processorClass":
  "lux_pipeline.artifacts.ai_classes.ClassOverride"`, listed in
  `entity_judgments`' `artifacts` before `google_sheets`; `lux config
  check`.
- **Needs:** a chai workflow writing `class_override` rows.
- **Size:** small.

### AIA-B4. Further processors: name parts and the sort name, descriptive additions, vectors

- **From:** ai-artifacts.md "Building it" 4.
- **Kind:** feature
- **Status:** not started (`lux_pipeline/artifacts/` has `ai.py`,
  `ai_links.py`, `ai_classes.py`; no `name_parts`, no `record_additions`
  store, no vector store).
- **Approved:** the pattern yes; each use as it arrives.
- **To do:** per use, a subclass of `AiProcessor` (`artifacts/ai.py:755`)
  with `value_schema`, `combine` and the member method of the store it
  feeds, a record in pipeline-configs, and tests beside
  `tests/test_artifact_ai.py`: name parts into `record_fixes` (parts on
  the Name the value names) plus a sort-name rule; descriptive text into a
  new `record_additions` store (statements attributed to AI: a new store
  is a new abstraction, ask Rob); vectors read directly or into a vector
  store. The examples table in the document gives each one's values and
  `combine`.
- **Needs:** a chai task for each; Rob for the new stores.
- **Size:** medium each.

### AIA-O1. Tasks about a merged record

- **From:** ai-artifacts.md "Still open" 1.
- **Kind:** decision
- **Status:** open.
- **Now:** every subject is a source record's URI (C2; a YUID is refused,
  `subject_is_yuid`).
- **To do:** agree when the first such task appears (a biography written
  from everything LUX knows): the proposal is that its subject is one
  member's URI (the lowest internal) and it is applied in the merged mapper
  as `merged` fix rows are.
- **Needs:** Rob; a first task.
- **Size:** n/a.

### AIA-O2. How a record shows AI-made content

- **From:** ai-artifacts.md "Still open" 2.
- **Kind:** decision
- **Status:** partly decided (Rob): attribution, when a use needs it, is in
  the task's value, as general as the use needs (`"attributed_to":
  "Gemini"`), not chai's metadata (decided item 10; C2 and C3 cover it).
  Open: the Linked Art shape in the record (an `assigned_by`, a
  "machine-generated" classification, or both) and whether the UI shows it.
- **Needs:** Rob, with the first descriptive-text processor (AIA-B4).
- **Size:** n/a.

### AIA-O3. Records that change after the model saw them

- **From:** ai-artifacts.md "Still open" 3.
- **Kind:** decision
- **Status:** open (Rob: needs thought at build time and in the existing
  caches, not only here). `ClassOverride` answers part of it: `was` is
  required, so a record its source has retyped since is left alone.
- **Now:** `input_hash` is not kept, so LUX cannot tell a value made from
  an older version of the record. The same holds for the sheet's fixes and
  pairs, the entity judgments and the record caches.
- **To do:** settle it for all of them together.
- **Needs:** Rob.
- **Size:** n/a.

### ARTDOC-6. `lib_enhance_places.json` to be done again as an artifact

- **From:** docs/artifacts.md, "The other files" table (row kept).
- **Same work as:** DF-7 (the same file, from `docs/data-files.md`).
- **Kind:** feature
- **Status:** not started. Nothing under `lux_pipeline/` names the file (grep); it stopped being read on 2026-12-02 (#434).
- **Approved:** no (the table's "Proposed" column).
- **Now:** a 14 MB LLM result in `data_dir` (library place to Wikidata item, Wikipedia page, description), unread. Library places have had no such enhancement since #434.
- **To do:** as proposed: the Wikidata item as pairs, the page and description as `record_fixes` rows. Since then AI results come in through chai (`artifacts/ai.py` `AiResults`, `docs/ai-artifacts.md`), so the likely shape is a chai task whose links come through `ai_links` and whose descriptions need a processor that writes `record_fixes` rows. The assessment's Wikipedia descriptions work (`docs/reviews/assessment-2026-12-25/`) may already cover the description half: check before starting.
- **Needs:** Rob: redo through chai, convert the old file once, or drop it.
- **Size:** medium.
- **Also (from DF-7):** the file came from `experiments/gemini-places.py`. Today the shape is a chai task read through `AiResults` (`docs/ai-artifacts.md`) with a processor, not a file: see AIA-B4 for the processors.

### DF-7. `lib_enhance_places.json`: the LLM's place enhancements, to be made again as an artifact

- **From:** data-files.md section 1, the `lib_enhance_places.json` row ("To be made again as an artifact").
- **Same work as:** ARTDOC-6, which carries this entry's facts and the specification.
- **Status:** not started.

### ARTDOC-7. `yuid_personname.lmdb` replaced by parsed names as `record_fixes` rows

- **From:** docs/artifacts.md, "The other files" table (row kept); "As built (PR 5)" notes the file is still read.
- **Same work as:** DF-2 (the same file, from `docs/data-files.md`).
- **Kind:** feature
- **Status:** not started. `lux_pipeline/sources/lux/final/mapper.py:42` still opens `<indexes_dir>/yuid_personname.lmdb`; its loader is `sources/lux/final/index_loader.py:22`.
- **Approved:** no. In the LMDB tidy (2026-12-22) Rob said to leave `yuid_personname` and its loader alone.
- **Now:** an LLM-parsed table of person names keyed by YUID, hand-loaded, with no manifest entry; it is keyed by YUID, so it goes stale as clusters change.
- **To do:** as proposed: parsed person names as `record_fixes` rows keyed by a member's URI (not the YUID), with a rule for the fallback by name; then remove the LMDB read from the merged mapper and the loader. This changes merge output, so it is its own PR with a before/after comparison of merged Person records.
- **Needs:** Rob's go-ahead; the parsed-name data keyed by member URI (a chai task or a one-off conversion using the idmap); a build to compare.
- **Size:** medium to large.
- **Also (from DF-2):** the file's absence is deliberately not logged (PR #516). `LlmNameIndexLoader` (`lux_pipeline/sources/lux/final/index_loader.py:15`) is named by no configuration and writes `bad-js-lines.jsonl` into the current directory (`:62`). If YUIDs change (an expiry, a restored map) the parsed names silently stop matching. Nothing makes the file: a backup is the only copy. The parsed names would come from a `name_parts` AI task (AIA-B4). The fallback beside this read, which reads an attribute that is never set, is CP-1 (the assessment's BUG37).

### DF-2. `yuid_personname.lmdb` is keyed by YUID and built by a one-off LLM run

- **From:** data-files.md "Problems found" 2.
- **Same work as:** ARTDOC-7, which carries this entry's facts and the specification.
- **Status:** not started, and held: Rob's standing instruction is to leave `yuid_personname` and its loader alone (the assessment's README says the same).

### DF-5. Files that exist only because someone made them: the disaster-recovery gap

- **From:** data-files.md "Problems found" 5.
- **Kind:** fix
- **Status:** mostly done. Of the "about 17 files" of 2026-11-18, every one
  a build reads is now generated, downloaded, a sheet tab, or package data
  (`docs/artifacts.md`, "The other files"; pipeline-configs
  `subs/artifacts_cache/`: the only `from` copies left are `package:`
  paths), and `lux testinstall` reports an unmade artifact
  (`cli/testinstall.py:291` `check_artifacts`). What is left: (1)
  `yuid_personname.lmdb` (ARTDOC-7), read when present; (2)
  `lib_enhance_places.json` (ARTDOC-6), read by nothing; (3) the credentials
  (`~/.lux/google-token.json` or a service account's key, the chai
  connection string, the Wikidata bot password), which are meant to be
  made by hand.
- **Approved:** n/a
- **To do:** ARTDOC-7 and ARTDOC-6; nothing else.
- **Needs:** see those.
- **Size:** n/a.

### ARTDOC-9. `--my-worker` for index artifacts (the merge-only half)

- **From:** docs/artifacts.md, "Source indexes" > "As built (PR 2)": "`--my-worker` does not apply to them (not built: the merge-only half)" (kept).
- **Kind:** feature
- **Status:** not started. `lux_pipeline/process/tasks/index_task.py:193-195` raises "index artifacts are made over every worker at once; --my-worker does not apply".
- **Approved:** no. "Making them in parallel" says spreading one index over several machines is what the ray engine is for.
- **To do:** nothing unless an index must be built across machines without ray; then a slice-only run that writes its runs, and a merge-only run.
- **Needs:** a reason.
- **Size:** small to medium.

### STRUCT-E3. A source index's rows and loader as one class (`IndexOf`)

- **From:** `docs/structure-2026-12-24.md` E3; tasks "E3. `IndexOf`".
- **Kind:** move
- **Status:** not started
- **Approved:** no. Decision asked: `write_slice` as a method of
  `IndexLoader` (a base class addition; recommended) or left a function.
- **Now:** `artifacts/indexes.py` has eight module functions around the
  classes `SourceIndex` (`:186`) and `IndexFile` (`:268`): `load_rows(cfgs,
  source, index)` (`:59`), `source_loader_class(cfg)` (`:65`),
  `load_fed(cfg, index)` (`:75`), `latest_load_rows(cfgs, source, index)`
  (`:81`), `loader_class(cfg)` (`:151`), `source_loader(cfgs, source)`
  (`:163`), `runs_dir(tmp)` (`:173`), `write_slice(ldr, dirs, worker,
  workers, progress)` (`:178`). Both classes then define `load_fed` and
  `rows()` as calls to them (`:218-225`, `:289`, `:330`; `:258-260`). Other
  callers: `process/tasks/index_task.py:37-38, 80-85, 122-124, 143`;
  `config_checks.py:284-287` (`load_fed`); `artifacts/artifact.py:525-527`
  (`latest_load_rows`, for the status row; it was in `artifacts/cache.py`
  when the review was written); tests `test_index_rows.py` (about 15 calls),
  `test_wikidata_loader.py:83`, `test_viaf_loader.py:65`,
  `test_loader_dsl_hooks.py:44, 138, 155`.
- **To do:**
  1. Tests: the files above to the class; same results.
  2. In `artifacts/indexes.py`:

     ```python
     class IndexOf:
         def __init__(self, cfgs, source, index): ...
         @staticmethod
         def fed_by_load(cfg, index): ...     # load_fed, for config_checks (no cfgs there)
         @property
         def load_fed(self): ...
         def row_sets(self): ...              # load_rows
         def latest_rows(self): ...           # latest_load_rows
         def loader_class(self): ...          # ArtifactError as now
         def loader(self): ...                # source_loader
         @staticmethod
         def runs_dir(tmp): ...
     ```

     `SourceIndex` and `IndexFile` hold one; `IndexManager` builds one per
     plan; `Artifact`'s status row asks one.
  3. `IndexLoader.write_slice(dirs, worker, workers, progress)`
     (`process/base/index_loader.py:37`; **BASE CLASS**, if approved; else
     it stays a function).
  - Must stay identical: the index files; `ArtifactError` texts.
  - Tests: `tests/test_index_rows.py`, `test_index_artifacts.py`,
    `test_loader_dsl_hooks.py`, `test_wikidata_loader.py`,
    `test_viaf_loader.py`, `test_config_records.py`.
  - Docs: `docs/modules.md` "`artifacts/indexes.py`,
    `process/tasks/index_task.py`, ...".
- **Needs:** Rob's approval and the `write_slice` answer.
- **Size:** S.

### DUP-3.10. Artifacts: compiled stores, generators, datacache reads, sheets

- **From:** `docs/duplication-2026-12-23.md` 3.10 (four bullets).
  Assessment: IN17 leaves "which checker wins" to this entry's sheets
  bullet; SEC10 and SEC31 mention it.
- **Kind:** move; the sheets bullet is a decision
- **Status:** not started. (E1's mixins, #696, were approved to go before
  this list's generator bullet, and did.)
- **Approved:** n/a; the sheets bullet waits for Rob.
- **Now / To do:**
  1. **Compiled stores.** `compile` / `generate` and the "leave out a bad
     row" protocol are written once per store:
     `artifacts/stores/pairs.py:97-176`, `record_fixes.py:188-277`,
     `rule_tables.py:48-118`, `entity_judgments.py:117-182` (60 to 90 lines
     each; each builds `self.left_out = []` and appends `{"origin",
     "problem"}`). Differences to keep: `EntityJudgments` raises on a bad
     judgment; `Pairs` logs only the first `LOGGED_BAD`. Owner:
     `CompiledStore` (`artifacts/stores/base.py`) owns `generate` as a
     template (a subclass gives `compile()`: entries, extra dbs, counts,
     summary) plus `leave_out(member, origin, problem)` and
     `finish_bad(good)`; `artifacts/ai.py:446` (`_leave_out`) can share it.
     About 90 lines.
  2. **Generators.** `getty.DistinguishedFrom` (`artifacts/getty.py:179-250`)
     is `pairs.SparqlPairs` (`artifacts/pairs.py:127-221`) again and can
     subclass it through `query_for` (`pairs.py:195`), keeping its
     strictness (a non-URI row is an error; direction kept). The `{file:
     thing}` check is written four times (`getty.py:198`, `pairs.py:158`,
     `wikidata.py:69`, `copied.py:290`); `problems =
     self.record_problems(self.config)` then raise opens `generate` in
     seven places (`copied.py:170, 354`, `getty.py:154, 219`, `ndl.py:43`,
     `pairs.py:174, 365`); the `made_from["note"]` block is in four
     (`copied.py:188`, `getty.py:174`, `languages.py:139`, `pairs.py:192`).
     Owner: a `generate` wrapper on `ArtifactGenerator` (**BASE CLASS**) and
     a `per_file_problems(record, key, what)` helper.
  3. **Reading datacaches and copied files.** "source not in the record's
     sources" plus `artifacts_cache.datacache(source)`
     (`artifacts/places.py:194, 242-246`, `periods.py:127`, `ndl.py:51`):
     `ArtifactGenerator.datacache(key)`. Files by suffix role (places,
     periods); JSON table to rows (`places.py:394`, `periods.py:228`,
     `copied.py:371-378` `table_file_rows`); the top node of `@graph`
     (`places.py:88-89`, `periods.py:72-75`);
     `LanguageTypes.aat_path / changed / record_problems`
     (`artifacts/languages.py:96-118, 142`) repeat `CopiedFile`
     (`artifacts/copied.py:114-158`).
  4. **Sheets.** Rows are canonicalised and checked in `process/sheets.py`
     (`canonical_pairs` `:148-167`, the judgments `:183-227`) and again by
     `Pairs.compile` and `EntityJudgments.compile`; `FIX_FIELDS` is at
     `process/sheets.py:69` (seven names) and
     `artifacts/stores/record_fixes.py:33` (the seven and more). Making the
     stores the only checker changes which rows land in `left_out` and the
     CSV content: **ask Rob first**.
  Store formats do not change; no risk to a build.
- **Needs:** Rob's answer for bullet 4; Rob's approval of the base class
  change in bullet 2. Opus, tests only, for 1 to 3
  (`tests/test_artifact_stores.py`, `test_pairs.py`, `test_copied.py`,
  `test_member_mixins.py`, `test_artifact_sheets.py`).
- **Size:** M; one PR per bullet.

### DUP-2.11. `getty.ReplacementUris`, `getty.SparqlUriJudgments`, `copied.TableFile`

- **From:** `docs/duplication-2026-12-23.md` 2.11.
- **Kind:** decision
- **Status:** not started
- **Approved:** no: ask Rob whether they wait for Getty's return.
- **Now:** `artifacts/getty.py:60` `ReplacementUris`, `:131`
  `SparqlUriJudgments`; `artifacts/copied.py:320` `TableFile`. No
  pipeline-configs record names any as its `generatorClass`
  (`getty_replacement_uris` is `getty.ReplacementFile`,
  `unidentified_people_ulan` is `copied.UriJudgments`; the rule tables are
  `TableDownload`). `artifacts/getty.py:11-14` says Getty's endpoint no
  longer has what the first two ask for and "`ReplacementUris` stays for
  when the endpoint says it again". Tests still use them (`test_copied.py`,
  `test_identifier_lookup.py`, `test_member_mixins.py`, `test_artifacts.py`,
  `test_artifact_stores.py`, `test_artifact_sheets.py`,
  `test_lcsh_period_components.py`, `test_web_config.py`).
- **To do:** keep (and say so in each class's docstring), or delete with
  their tests. `TableFile` is the file twin of `TableDownload` and shares
  `GivesTables` (#696): deleting it removes the only file-fed tables
  generator.
- **Needs:** Rob's decision.
- **Size:** S.

### TODO-14. Fixes-sheet rows whose source is `lux` are never applied

- **From:** `docs/to-do.txt` E.14 ("Three sheet rows (99-101) have source lux ... it should be merged")
- **Kind:** fix (data: the curators' sheet)
- **Status:** UNVERIFIED: the sheet cannot be read from here (no network). In code, a row naming a source that is not configured is left out when `record_fixes` is compiled and reported: `artifacts/stores/record_fixes.py:209-213` `"problem": f"source {row['source']} is not configured"`, so the rows are now visible in `lux artifact`'s left-out list rather than silent.
- **Approved:** n/a
- **Now:** the merged record's source name is `merged` (the merged mapper applies the store's rows keyed by it, `record_fixes.py:12`); `lux` is no source.
- **To do:** `lux artifact --type record_fixes` (or the web Artifacts page) on a machine with the sheet: read the left-out rows. If rows 99-101 (or wherever they are now) still say `lux`, change the Source cell to `merged` in the sheet; remake `google_sheets` and `record_fixes`; confirm the rows are counted.
- **Needs:** sheet access (Rob or a curator)
- **Size:** minutes

### TODO-16. VIAF in `bnf_links`

- **From:** `docs/to-do.txt` E.16 ("Your decision on VIAF in bnf_links: 2.6M more pairs, and the store build's peak goes from 4.4 to 9.8 GB")
- **Kind:** decision
- **Status:** not decided on record. pipeline-configs `subs/artifacts_cache/bnf_links.json` `include` is wikidata, geonames and orcid `exact_match` only, and its note says "Not VIAF (on both sides' records already; 2.6M pairs)": the state the question was asked in.
- **Approved:** no
- **Now:** as above.
- **To do:** if no: nothing (the note already says why); close this. If yes: add `dump_extref-viaf_exact_match.nt` (check the member's name in the tar) to `include` in a pipeline-configs PR, `lux config check`, remake `bnf_links` and `pairs` on databox_dev and record the pairs store's size and peak memory.
- **Needs:** Rob
- **Size:** one line of config

## Logs and events

Background for every entry here (from the warning survey). An *event* is a frequent, per-record
problem written to its own file instead of the worker's log:
`log.event(kind, message, **fields)` (`log.py:318`), one JSON object a line
in `<run>/errors/<kind>-w<n>.jsonl`, with `source` and `record` filled in
from `about_record`. The kinds are `log.EVENT_KINDS` (`log.py:66-73`):
`dates`, `diffs`, `merges`, `identity`, `maps`, `exports`. The survey listed
the per-record `logger.warning`/`error` calls that were not yet events and
grouped them into nine candidates; three were built (PR #518). The rest
follow. Rules that bind all of them: the loops in `process/phases/` are not
edited except for the one `logger.x(...)` → `event(...)` line (PR #517/#518
did exactly that there); no reconcile/merge/export behaviour changes; a new
kind is a key in `EVENT_KINDS` plus a paragraph in `log.py`'s docstring and
in `docs/modules.md` (`log` section); `tests/test_events.py` is the model for tests: call the code with a
record of the failing shape under a run prefix and read the JSONL line.

### WS-2. `maps`: the one mapping warning left out of the event kind

- **From:** `docs/warning-survey-2026-12-15.md`, "2. `maps`", last table row
- **Kind:** fix
- **Status:** partly done. Every other row is an `event("maps", ...)` since PR #518 (a161a166): `process/base/acquirer.py:85` (schema), `:195` (mapper raised), `sources/lux/final/mapper.py:133` (WM licence), `:835` (no sane names), `sources/lc/mapper.py:671`, `:738` (one line each now), `sources/dnb/mapper.py:393`, `sources/orcid/mapper.py:60`, `sources/fast/mapper.py:703`, `process/base/mapper.py:318`. `sources/wof/mapper.py:214` re-raises, so the acquirer's event reports it.
- **Approved:** yes in kind (Rob merged #518); this row was not in it
- **Now:** `sources/yale/library/mapper.py:123`: `logger.warning(f"Failed to remove {d} from {data[key]}")` inside a bare `except`, per representation.
- **To do:** test first (a library record whose `representation` entry cannot be removed; assert one `maps` line with `failure="representation"`). Replace the line with `event("maps", ..., failure="representation", uri=data.get("id"))`. Nothing else in `transform` changes. The assessment's structure item that rewrites this block already says "the warning to an `event("maps", ..., failure="representation")`" (`docs/reviews/assessment-2026-12-25/structure.md:2073`, `structure-tasks.md:2053`): do it there, not twice.
- **Needs:** nothing
- **Size:** 5 lines and a test

### WS-4. `refs`: references that cannot be fetched or built, as an event kind

- **From:** `docs/warning-survey-2026-12-15.md`, "4. `refs`" (medium to high)
- **Kind:** feature
- **Status:** not started
- **Approved:** no (the survey proposed it; only identity, maps and exports were built)
- **Now:** plain log lines, no record fields:
  - `process/phases/reconcile.py:336` `logger.warning(f" *** Failed to acquire any record for {name}/{recid} ***")` (an internal record not mapped: a lost Yale record)
  - `process/phases/reconcile.py:442` `logger.warning(f"Failed to acquire {rectype} reference: {source['name']}:{recid}")`
  - `process/merger.py:350` `logger.warning(f"Reference to non-existent record {ident} in {ext_src['name']}")`
  - `process/base/fetcher.py:41` (network disabled), `:46` (invalid identifier), `:64` (no response), `:84` (`Got failure {resp.status_code} from {url}`); the same in `sources/bnf/fetcher.py`, `sources/oclc/fetcher.py`, `sources/getty/fetcher.py`
  - `process/reference_manager.py:516` `logger.error(f"ERROR: Reference walk error in {rec['id']}: {e}")`
- **To do:**
  1. `log.EVENT_KINDS["refs"] = "references not fetched or built"`; docstring paragraph.
  2. `Fetcher.fetch` (`process/base/fetcher.py`): each of the four lines becomes `event("refs", <same text>, failure="network_disabled"|"invalid_identifier"|"no_response"|"http_status", source=self.name, identifier=identifier, url=url, status=<code or None>)`. The subclasses' own copies the same way (one helper on `Fetcher`, e.g. `_refused(failure, identifier, url=None, status=None)`, called by all four fetchers: do not copy the call).
  3. `reconcile.py:442` and `merger.py:350`: `event("refs", ..., failure="not_acquired"|"no_record", source=..., identifier=..., rectype=...)`. In `phases/reconcile.py` change only that one line (CLAUDE.md: the loop is not edited).
  4. `reconcile.py:336` is a lost internal record: it goes to `identity` (`failure="not_acquired"`), not `refs` (the survey says so).
  5. `reference_manager.py:516`: `event("refs", ..., failure="walk_error", uri=rec["id"], error=str(e))`.
  6. Tests first: a fetcher with `networkmap`/session stubbed to return a 503 writes one `refs` line with `status=503`; `allow_network: False` writes `network_disabled`; a reference missing from the recordcache in `RecordMerger` writes `no_record`.
  7. Follow-up the survey names, a separate PR and a decision: `lux refetch --failed` reading the last build's `refs` events (transient 5xx/timeouts) instead of refetching everything a recordcache used.
  - Must stay identical: what `fetch` returns and stores in the network map; reconcile and merge output. Check with the existing fetcher and merge tests unchanged.
  - Docs: `docs/modules.md` (`log`, `fetcher`), `docs/rebuild.md` "Where the time went"/events paragraph if it lists the kinds.
- **Needs:** Rob's yes to a seventh kind and its name; counts from a build server's logs (WS-M1) to confirm the volume justifies it
- **Size:** about 60 lines and 5 tests; the refetch follow-up is its own item

### WS-5. `fixes`: a curator's fix that did not apply, as an event naming the sheet row

- **From:** `docs/warning-survey-2026-12-15.md`, "5. `fixes`" (medium)
- **Kind:** feature
- **Status:** not started
- **Approved:** no
- **Now:** `process/utils/xpath_ops.py:132` `logger.warning(f"{operation} could not follow {p} (from {xpath})")`; `:145`, `:149`, `:154`, `:163` (APPEND that does not fit), `:176` (UNLINK), `:258` `Unknown operation: {operation}`. None names the record or the sheet row. `artifacts/stores/record_fixes.py:333` (`FixesStore.apply`) calls `process_operation(data, path, op, argument, resolve)` per row and has the row (`row["origin"]`, with the sheet `row` number) in hand. Rows that are malformed are already left out when the store is compiled (`left_out`, `:206-213`); these are the rows that compile but do not fit the record they meet.
- **To do:**
  1. `EVENT_KINDS["fixes"] = "fixes that did not apply"`.
  2. `xpath_ops` must not learn about sheets. Make the seven warning sites raise or return a reason instead of logging: simplest is a small exception `FixDidNotApply(reason)` raised at `:145-176` and `:258`, and for `:132` (which today skips one node and carries on) collect the reason and keep going, returning the skipped paths. `FixesStore.apply` catches/receives it and calls `event("fixes", f"{describe(row)}: {reason}", origin=row["origin"], path=row["path"], operation=row["operation"])` (`describe` is `record_fixes.py:337`). The record is named by `about_record` already (the mapper sets it).
  3. Other callers of `process_operation` (grep: the merged mapper through the same store; `tests/`) keep today's result: a fix that does not fit changes nothing and mapping carries on.
  4. Tests first (`tests/test_record_fixes*.py`): an APPEND to a single-valued property, an UNLINK with no URI, a path that selects nothing: each leaves `data` unchanged and writes one `fixes` line carrying the row's origin.
  - Must stay identical: every record's data after `apply` (compare `apply` output over the existing test fixtures before and after).
  - Docs: `docs/artifacts.md` (record fixes), `docs/modules.md` (`log`, `xpath_ops`).
- **Needs:** Rob's yes to the kind. The assessment notes `xpath_ops.process_operation` "could be a class" and does not propose it (`structure.md:2353`): do not restructure it here.
- **Size:** about 50 lines and 4 tests

### WS-6. Authority disagreements (record's own Wikidata/VIAF id against the reconciler) into `diffs`

- **From:** `docs/warning-survey-2026-12-15.md`, "6. Authority disagreements"
- **Kind:** feature
- **Status:** not started. (The bug that kept these branches from ever running is fixed: `truth` is set at `sources/wikidata/reconciler.py:36-39` and `sources/oclc/reconciler.py:56-59`, so the warnings now fire.)
- **Approved:** no (the code's own FIXMEs ask for it)
- **Now:** `sources/wikidata/reconciler.py:59-60`: `logger.warning(f"WD: Record suggests {truth} and reconciler suggests {recommend} for {rec['id']}")` then `"NOT making recommendation; but FIXME: add to log for manual check"`; `:81` `Wikidata value in record {truth} but NOT found from reconciliation! FIXME...`; `:78` the same as `logger.info`. `sources/oclc/reconciler.py:83-88`, `:112` the VIAF copies.
- **To do:** each pair of lines becomes one `event("diffs", <first line's text>, conflict="record_disagrees", reconciler=self.name, uri=rec["id"], truth=truth, predicted=recommend)` (for the multi-match branch `predicted=sorted(ivtd)`). Add `record_disagrees` to the `diffs` paragraph of `log.py`'s docstring. Return values unchanged (`None`). The two reconcilers are near copies: put the call in one method on their shared base (`process/base/reconciler.py`, e.g. `LmdbReconciler.disagrees(rec, truth, predicted)`) and call it from both. Tests first: a record with `equivalent` wikidata Q1 whose other identifiers index to Q2 writes one `diffs` line and reconciles to nothing; the same for VIAF.
  - Must stay identical: what `reconcile` returns in every branch.
  - Docs: `docs/modules.md` `log` section (the kinds).
- **Needs:** nothing beyond approval
- **Size:** about 25 lines and 2 tests

### WS-7. Merge oddities into `merges` at a lower level

- **From:** `docs/warning-survey-2026-12-15.md`, "7. Merge oddities" (low to medium)
- **Kind:** feature
- **Status:** not started (the `merges` kind exists since PR #517, for failed merges; none of these lines uses it)
- **Approved:** no
- **Now:** in `process/merger.py`: `:330` `--- Failed to split uri: {eq}` (the member is skipped); `:445-446` `Strange creation influences - different counts!` then a dump of both; `:453`; `:487` `--- merge of Type creation needs work`; `:519` `Found multiple features`; `:531` `Unknown place.defined_by value`; `:952` `Record's timespan: {rts}` (half of a two-line message); `:1008` `Unknown activity record type with parts`; `:1210` `Broken ref_to_by in {rec}` (prints the whole record); `:1274` `-- no dsb or access_point in {rep}`; `:1295`, `:1303` `Unknown base/merge source in merge`; `:1348` `No id in equivalent[0]`.
- **To do:**
  1. Each becomes `event("merges", <one line>, level=logging.INFO, failure=<short name>, uri=rec["id"], ...)`: `event` takes `level` (`log.py:318`). Two-line messages become one event with both values as fields; whole-record dumps become `uri=`.
  2. `:1295`/`:1303` are configuration (a source missing from the merge order), one line a source not a record: use `log.warn_once(message, key=("merge-source", name))` (`log.py:260`) instead of an event.
  3. `:330` (member skipped) keeps WARNING level: `failure="member_uri"`.
  4. Tests first: one per failure name that is cheap to construct (multiple features, unknown `defined_by`, no id in `equivalent[0]`, unknown source once for two records).
  - Must stay identical: merged output. These are in `RecordMerger`'s methods, not in a `timer.stage` block; change only the logging lines. Run `tests/test_determinism_fixes.py`, `tests/test_merge*.py` unchanged.
  - Overlap: the assessment's SEC item on `merger.py:746` (`security.md:1416`) and BUG20/BUG26 (`merge_place`) edit nearby lines: land after them or rebase.
- **Needs:** counts from a build (WS-M1) to see which of these are worth a line at all; some may simply be deleted
- **Size:** about 40 lines and 5 tests

### WS-8. `loads`: records a load skipped, as an event kind

- **From:** `docs/warning-survey-2026-12-15.md`, "8. `loads`" (medium; partly counted already)
- **Kind:** feature
- **Status:** not started. Two end-of-load counts exist (`process/base/loader.py:1325` `not_json_names`, `:1329` `outside_namespace`).
- **Approved:** no
- **Now:** `process/base/loader.py:835` `skipped a record in {where}: its identifier {value!r} is not under the namespace` (per record, and counted); `:982` `Failed to store {identifier} for {name}: {e}`; `:562` `Error parsing XML {path}`; per-source parse failures in `sources/bnf/loader.py`, `sources/fast/loader.py`, `sources/yale/archive_loader.py`, `sources/ashmol/loader.py`, `sources/mds/loader.py`, `sources/wikidata/loader.py` (line numbers moved since the survey: `grep -n "logger\.\(warning\|error\)" <file>`); `process/base/index_loader.py:118` `Dropping name as too long`, `sources/lux/final/index_loader.py:51` `Name too long`.
- **To do:** `EVENT_KINDS["loads"] = "records a load skipped"`. In `Loader` (base): `:835`, `:982`, `:562` become `event("loads", ..., failure="outside_namespace"|"store"|"parse", source=self.name, identifier=..., file=...)`; the two end-of-load counts stay (they are the summary). Source loaders: only those with a live configuration (bnf, wikidata, yale archive): check pipeline-configs `subs/sources_cache/` first; leave dormant ones. Index loaders: `failure="name_too_long"`. Tests first with `tests/webui_fixtures.py` (`make_configs(tmp_path, instantiate=True)`): load a file holding one record outside the namespace under a run prefix, assert one `loads` line and the count.
  - Must stay identical: which records reach the datacache.
  - Docs: `docs/modules.md` (`log`, `loader`), `docs/loader-dsl.md` if it describes the skip messages.
- **Needs:** Rob's yes; the survey ranks it below the others ("a load is one step, and its log is read")
- **Size:** about 40 lines and 3 tests

### WS-9. Names with `None` language or classification

- **From:** `docs/warning-survey-2026-12-15.md`, "9. Names" (low)
- **Kind:** feature
- **Status:** not started
- **Approved:** no
- **Now:** `process/base/reconciler.py:94` `logger.warning(f"None in Name language: {rec['id']}")`, `:99` `None in Name classifications: {rec['id']}`: only that name's language or class is lost for matching.
- **To do:** each becomes `event("maps", ..., level=logging.INFO, failure="name_language"|"name_classification", uri=rec["id"])`. One test. Nothing else changes.
- **Needs:** nothing
- **Size:** 6 lines

## CLI and web

### STRUCT-A2b. `DetachedRun`: one class for a `lux` command started as a process of its own

- **From:** `docs/structure-2026-12-24.md` A2 (second half), "Recommended
  order" 4; `docs/structure-2026-12-24-tasks.md` "A2b. `DetachedRun`". It is
  also the "detached run" bullet of `docs/duplication-2026-12-23.md` 3.8
  (DUP-3.8 below points here: do it once).
- **Kind:** move
- **Status:** not started. Its prerequisite A2a is merged (#692): `Runs.of`,
  `default_prefix`, `free_prefix`, `refuse_while_building`,
  `refuse_while_downloading` (`progress.py:713-855`),
  `Run.finish_unfinished` (`:578`), `RunRecord.for_command`,
  `extra_from_env`, `exit_code`, `finish_from` (`:417-453`),
  `log.send_driver_log_to` (`log.py:193`).
- **Approved:** yes (Rob, 2026-12-24, with A2's recommended decisions: the
  run classes stay in `progress.py`). **Waiting for Rob's go** to start.
- **Now:** the two functions A2a left behind are still in the CLI,
  `cli/_handler.py:32` `lux_argv(python=None)` and `:41`
  `start_detached(argv, out, env=None, cwd=None)`, and a detached run is
  assembled twice from them:
  - `cli/_background.py:27` imports both; `child_args` (`:51`), `child_env`
    (`:63`), `wait_for` (`:71`), `start` (`:88-128`): `proc =
    start_detached(argv, stdout, env=child_env(stdout))`, then a provisional
    `RunRecord(...).update(pid=proc.pid, started=time.time())`, then
    `run.finish_unfinished(code, ...)` when the child ends at once;
  - `web/runner.py:37` imports both (so the web still imports `cli/_handler`
    for library logic); `Runner.base_argv` (`:82`), `argv_for` (`:85`), `env`
    (`:97`), `cwd` (`:107`), `start` (`:135-155`: `rec.start()`, `proc =
    start_detached(argv, stdout, env=self.env(stdout), cwd=self.cwd(cfgs))`,
    `rec.update(pid=proc.pid)`), `dry_run` (`:157-179`, which rebuilds the
    environment by hand), and the reaper (`_ensure_reaper` `:254`,
    `_reap_loop` `:260`, `reap_one` `:270-283` calling
    `Run(prefix).finish_unfinished`);
  - `cli/_steps.py:22, 50, 95, 147` uses `lux_argv` only (a build's steps).
- **To do:**
  1. Tests first. `tests/test_cli_background.py`, `test_web_commands.py`,
     `test_web_runs.py`, `test_web_security.py` must pass unchanged in
     meaning. Add unit tests of `DetachedRun`: `lux_argv` is `[python, "-P",
     "-m", "lux_pipeline.cli._entry"]`; `env()` for the web's and the
     background's arguments; `start()` writes the record each way;
     `finish(code)` finishes an unfinished record and leaves a finished one.
  2. In `progress.py`:

     ```python
     class DetachedRun:
         """One `lux` command started as a process of its own."""
         def __init__(self, prefix, command, shown, *, python=None, cwd=None, extra=None,
                      keep_parent=True, provisional=False): ...
         @staticmethod
         def lux_argv(python=None): ...
         def env(self, stdout, **more): ...
         def start(self, tail, stdout=None): ...     # Popen in its own session; writes the record
         def finish(self, code, error=None): ...     # Run(prefix).finish_unfinished
     ```

     `start_detached`'s body moves into `start` verbatim (own session,
     stdin from `/dev/null`, stdout and stderr appended to the run's output
     file, its directory made with `ensure_run_dir`).
  3. `_background.start`, `web/runner.Runner.start` and `cli/_steps.py` use
     it; `lux_argv` and `start_detached` are deleted from `cli/_handler.py`.
     After it, `grep -rn 'cli._handler' lux_pipeline/web` is empty.
  4. **Differences to keep as arguments, not unify.** The web sets the
     working directory (`cfgs.base_dir`) and `LUX_BASEPATH`, drops
     `LUX_PARENT_RUN`, writes the record before the start and reaps in a
     thread. `--background` keeps the parent, writes a provisional record
     after the start (so it has the pid), sets `LUX_BACKGROUND_CHILD`
     (`_background.CHILD_ENV`), and waits 15 s (`WAIT`; 1 s for one
     `--my-worker` slice, which writes no record).
  5. Docs: `docs/modules.md` "`web/`, `cli/serve.py`" and the `--background`
     text in "`cli/_entry.py`, `_handler.py`, `help.py`"; `docs/cli.md` if it
     names `_background`.
  6. Assessment items that land here: IN38 (`Runner.dry_run` calls
     `self.env(None)`; one `refuse_forbidden(tail)` for the two `FORBIDDEN`
     loops at `web/runner.py:90, 162`), unless SEC4 / SEC26 have done
     it (`docs/reviews/assessment-2026-12-25/architecture-tasks.md` IN38).
  - Must stay identical: the fields of `run.json`, exit codes, the four
    lines `--background` prints, what the web's cancel and reaper do.
  - Verify by hand: `lux -b list`, and a command started from `lux serve`.
- **Needs:** Rob's go. The duplication list marks it **Opus writes, Fable
  reviews** (process handling differs subtly between the CLI and the web).
  `tests/test_cli_background.py::test_a_mistake_is_reported_with_the_childs_status`
  is flaky on main too: do not read a failure of it as this change's.
- **Size:** M; about 150 lines moved, 4 modules, 4 test files.

### DUP-3.8. Library logic that lives in `cli/`, and the web's copies

- **From:** `docs/duplication-2026-12-23.md` 3.8. Assessment items: SEC28
  ("inside duplication 3.8's streaming helper"); IN11 closes the
  artifact-rows bullet, IN29 the fake-`Namespace` bullet, IN36 the "replay
  and journey text" bullet; IN34 lands in 3.6 / 3.8.
- **Kind:** move
- **Status:** partly done. Done: the run-lifecycle helpers
  (`refuse_while_building`, `finish_file`, `free_prefix` and the rest) are
  methods in `progress.py` (#692). `cli/_services.py` is gone and
  `PostgresStorage.connection_settings` / `cache_defaults` are read through
  `storage/postgres/server.py` `PostgresServer` by `cli/initialize.py:300`,
  `cli/testinstall.py:169` and `web/api/dashboard.py:23` (#702).
- **Approved:** n/a
- **Now / To do**, bullet by bullet:
  1. **Detached run**: STRUCT-A2b. Also `web/routers/artifacts.py:19-28`
     (`start_make`) and `web/routers/commands.py:57-80` (`start`) both do
     start, record, redirect: one helper.
  2. **The web builds handlers with a fake `argparse.Namespace`**:
     `web/api/counts.py:33`, `web/api/maintenance.py:62`,
     `web/api/health.py:41`; and imports `cli.counts`
     (`web/api/counts.py:20`), `cli.list.source_rows`
     (`web/api/config.py:24`), `cli.show` (`web/api/records.py:19-20`,
     `show.subsidiary_text` at `:106`), `cli.pg_tune.pipeline_settings` and
     `cli.pg_maintain` (`web/api/maintenance.py:19-20`), `cli._targets`
     (`:59`), `cli.testinstall` (`web/api/health.py:35`); `records.py:662`
     (library) imports `cli.viz.graph_data`. Results: counts has two data
     shapes (`cli/counts.py:221` `counts_data`; `web/api/counts.py:42-86`);
     record lookup is prepared twice (`cli/show.py:168` `prepare`;
     `web/api/records.py:43-57`). Owner: counts on DUP-3.6's `Target`;
     replay and journey text on `records.Journey` (`records.py:194`);
     `graph_data` moves out of `cli/`.
  3. **Web streaming**: `web/api/counts.py:93-122` (`count_events`) and
     `web/api/maintenance.py:102-129` (`bloat_events`) are the same
     generator; `sse()` is defined four times (`runs.py:350`, `counts.py:89`,
     `health.py:70`, `maintenance.py:92`). Owner: `AppState.stream(name,
     iterator)` and one `sse`. SEC28 puts the stream limit and the
     closed-client check in that helper.
  4. **Artifact rows**: `cli/_artifact_listing.py:46` `Row`,
     `web/api/artifacts.py:74-81` (calls `cannot_make` per row although the
     status already carries `blocked`), `cli/list.py:112-124`
     (`artifact_rows`). Owner: `Row` moves to `artifacts/` (since #703 there
     is `artifacts/artifact.py` `Artifact`, whose `status_row` these read).
  5. **Smaller**: `cache_defaults` is still re-derived in
     `cli/pg_tune.py:48-49`; the worker log format string and its two
     parsers (STRUCT-F2's `LogLine`); `pipeline_process_status.txt` in
     `cli/build.py:514` and `web/api/dashboard.py:15`; `run_summary` in
     `web/api/dashboard.py:40` and `web/api/runs.py:208` (STRUCT-F2); the
     `--from/--to` index arithmetic in `cli/build.py:337-338` and
     `cli/update.py:155-156` (belongs on `StepsHandler`, `cli/_steps.py`).
  Each numbered bullet is a PR of its own. Tests: `tests/test_web_*.py`
  (`test_web_security.py` covers every route that changes something),
  `test_cli_small_commands.py`.
- **Needs:** bullet 1 as STRUCT-A2b; bullet 2's counts half after DUP-3.6.
  Opus, tests only, for 2 to 5.
- **Size:** M in total; about 200 lines; imports move.

### STRUCT-F2. `RunView` for the web's runs area, and `LogLine`

- **From:** `docs/structure-2026-12-24.md` F2; tasks "F2. `RunView`". The
  log-line half is also the "worker log format" line of
  `docs/duplication-2026-12-23.md` 3.8 ("Smaller").
- **Kind:** move
- **Status:** not started
- **Approved:** no. Decision asked: is a class in a web area wanted at all
  (the areas are "data functions" by the W06 design)? Recommended: yes, for
  `runs` only. Alternative: only move `LogLine` to `progress.py`.
- **Now:** `web/api/runs.py` is about 28 module functions; the run-page
  ones pass `state`, `prefix`, `(run, now)` and `rows` between them:
  `log_dir(state)` (`:53`), `rel_prefix(state, prefix)` (`:60`),
  `full_prefix(state, rel)` (`:72`), `worker_rows(run, now)` (`:93`),
  `all_row(run, rows, now)` (`:118`), `link` (`:136`), `phase_strip`
  (`:145`), `current_link` (`:172`), `run_data(state, prefix, now,
  children)` (`:183`), `run_summary(state, run)` (`:208`), `log_data`
  (`:286`), `stdout_data` (`:333`), `timing_data` (`:340`). A second
  `run_summary(run)` is in `web/api/dashboard.py:40`. The log-line format is
  written twice (`log.py:184-185` `_driver_log_handler`, it was in
  `cli/_handler.py` before A2a; `process/tasks/_task_manager.py:80`:
  `"%(asctime)s %(levelname)-8s %(message)s"`, `datefmt="%H:%M:%S"`) and
  parsed twice (`web/api/runs.py:42` `LOG_RE`, `:234` `parse_line`;
  `cli/_view.py:61` `LINE_TIME`). `rel_prefix` and `full_prefix` are
  imported by `web/routers/artifacts.py:12`, `routers/commands.py:12`,
  `routers/runs.py:9`, `web/api/timing.py:21`, `web/api/dashboard.py:52`.
- **To do:**
  1. In `progress.py`:

     ```python
     class LogLine:
         FORMAT = "%(asctime)s %(levelname)-8s %(message)s"
         DATEFMT = "%H:%M:%S"
         LEVELS = ("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL")
         @classmethod
         def formatter(cls): ...
         @classmethod
         def parse(cls, worker, line, last=None): ...   # web/api/runs.parse_line
     ```

     used by `log.py`, `_task_manager.py`, `web/api/runs.py` and
     `cli/_view.py`.
  2. In `web/api/runs.py`:

     ```python
     class RunView:
         def __init__(self, state, prefix, now=None): ...
         @classmethod
         def at(cls, state, rel): ...        # full_prefix: every 404 as now
         @staticmethod
         def rel(state, prefix): ...         # rel_prefix
         @staticmethod
         def link(state, prefix): ...
         def data(self, children=True): ...  # run_data
         def summary(self): ...              # run_summary (dashboard's too)
         def worker_rows(self): ...
         def all_row(self, rows): ...
         def phases(self): ...
         def current(self): ...
         def log(self, worker=None, before=None, limit=LOG_LINES, level=None, phase=None): ...
         def stdout(self, limit=LOG_LINES): ...
         def timing(self, worker, limit=LOG_LINES): ...
     ```

     The routes, `run_events`, `tail`, `parse_offsets` and `sse` stay
     functions (FastAPI).
  - Must stay identical: every route's JSON; `full_prefix`'s refusals
    (`tests/test_web_security.py`); the log line format on disk.
  - Tests: `tests/test_web_runs.py`, `web_client.py`,
    `test_web_security.py`.
  - Docs: `docs/modules.md` "`web/`, `cli/serve.py`", "`progress.py`";
    `docs/web.md`.
  - Assessment: SEC30 is not done while this has a PR open on
    `web/api/runs.py` (do one, then the other).
- **Needs:** Rob's approval and the answer.
- **Size:** S.

### DUP-3.6. Store-target commands (`Target`, `TargetsHandler`)

- **From:** `docs/duplication-2026-12-23.md` 3.6. Assessment items that
  land in or wait on it: IN29 (the counts and maintenance half), IN34 (with
  3.8), IN7 (`counts.py`'s "empty?" rule until `Target` takes it).
- **Kind:** move
- **Status:** not started
- **Approved:** n/a
- **Now:** `--cache` / `--map` / `--index` are declared in
  `cli/counts.py:36-41`, `clear.py:50-57`, `backup.py:95-100`
  (`add_target_args`, shared with restore), `pg_maintain.py:148-150`.
  Resolvers: `counts.py:49-80` (`resolve_sources`, `resolve_caches`,
  `resolve_maps`, `resolve_indexes`), `clear.py:65-95` (the same four),
  `backup.py:120-137` (`resolve_targets`), `pg_maintain.py:158-185`
  (`tables`, `maps`). `restore.py:92-109` (`open_target`) is the inverse of
  backup's `cache_targets` / `map_targets` / `index_targets`
  (`backup.py:66-93`). `list.py:127` (`index_rows`) is a near copy of
  `_targets.indexes` (`_targets.py:72-79`). The cache-type tuple is at
  `counts.py:12` (`DEFAULT_CACHES`), `backup.py:38` (`CACHES`),
  `pg_maintain.py:96-100`, `completion.py:48` (`CACHE_TYPES`), `show.py:36`
  (`SAMPLE_CACHES`); `clear.py:40` has its own default.
- **To do:** backup's `Target` (`backup.py:41`: kind, name, labels, `open`)
  moves to `cli/_targets.py` with a `TargetsHandler(BaseHandler)`:
  `add_target_args`, `resolve_targets`, per-command defaults. One tuple of
  cache types. **Differences to keep:** defaults (clear: recordcache only;
  restore selects from a manifest) and the idmap `--force` rule
  (`_targets.idmap_names`; `clear.py:78-87`, `restore.py`). Manifest names
  do not change. Tests first: each command's resolution of "nothing named",
  a group, a list, an unknown name, and the `--force` refusals.
- **Needs:** **Opus writes, Fable reviews** (`clear` and `restore` are
  destructive).
- **Size:** M; about 100 lines.

### DUP-3.4. Which sources does a name select

- **From:** `docs/duplication-2026-12-23.md` 3.4.
- **Kind:** move
- **Status:** not started
- **Approved:** n/a
- **Now:** about eight copies, which disagree on what "all" means:
  - internal + external: `cli/_handler.py:172-191`
    (`BaseHandler.resolve_sources`), `process/tasks/_task_manager.py:254-271`
    (`prepare_single`, `prepare_all`);
  - all three groups: `cli/_targets.py:20-40` (`lookup`, `all_sources`,
    `sources`), `cli/list.py:84-103, 127-133` (reports unknown names, does
    not raise or strip);
  - overrides of `resolve_sources` in `cli/merge.py:51`, `upload.py:222`,
    `clear.py:65`, `refetch.py:47`, `reconcile.py:63`, `counts.py:49`;
  - `records.py:72` `group_of`, which is `Config.source_group`
    (`config.py:878`; `source_config` `:883`);
    `artifacts/stores/record_fixes.py:154` `known_source`;
    `cli/build.py:366, 496`; `cli/artifact.py:194-209`;
  - not to edit: `process/phases/reconcile.py:34` and `merge.py:42`
    (`select_sources`; see DUP-3.11).
- **To do:** `Config.select_sources(which, all_groups=...)` returning
  `(group, cfg)` pairs, beside `source_group` / `source_config`. Tests
  first: pin what "all" means for each command (it differs, and each
  command keeps its own meaning), and the `ValueError("Unknown source: x")`
  text. Then the copies call it.
- **Needs:** **Opus writes, Fable reviews** (the copies disagree on "all").
  Assessment IN35 removes `records.group_of` in favour of
  `Config.source_group` "if dup 3.4 left it".
- **Size:** S; about 70 lines.

### DUP-3.7. Command metadata: what #698 left

- **From:** `docs/duplication-2026-12-23.md` 3.7 (its "Not done" list).
  Assessment IN33 "lands in dup 3.7's Rich-tables item".
- **Kind:** move
- **Status:** partly done. Done in #698 (`da87b06f`): `group` + `position`,
  `runnable`, `confirms` with `confirm_unless` / `confirm_reason`, `hidden`,
  `needs_installation`, `guarded` (`cli/_handler.py:109, 205`: the base adds
  `--force` and calls `Runs.refuse_while_building`), `read_configs()`
  (`:165`), `help.global_options()` from the parser, `LUX_BACKGROUND_CHILD`
  only in `_background.py:33`, `runner.PHASES` from the handlers' `group`.
  Left as they are on purpose: `DRIVER_COMMANDS` / `NOT_BUILDS`
  (`progress.py:108, 113`), `runner.FORBIDDEN` (`web/runner.py:47`),
  `completion.VALUES` (`cli/completion.py:80`), and the explicit calls of
  the guard that run after other checks or on some paths only (restore,
  pg-maintain, config, artifact twice, upload, refgraph build, build,
  update, and the web form's three in `web/routers/config.py:85, 114, 150`).
- **Approved:** yes for 3.7 as a whole (Rob, 2026-12-24).
- **Now:** four repeats remain:
  1. harvest, download and upload end with the same block:
     `cli/harvest.py:72-77`, `cli/download.py:42-49`, `cli/upload.py:276-279`:
     `s = manager.summary()`, a log line, `if s["failed"]: raise
     RuntimeError(f"{s['failed']} ...(s) failed; see the worker logs")`;
  2. `cli/artifact.py` splits and checks `--type` names four times
     (`:195`, `:241`, `:260`, `:319`: `names = [n.strip() for n in
     (args.type or "").split(",") if n.strip()]` and the unknown-name check
     after each);
  3. y/N prompts in `cli/clear.py:98-103` (`confirm`) and
     `cli/initialize.py:231` (now `Prompter`, since #702);
  4. Rich `Table(box=box.ROUNDED, ...)` six times (`cli/list.py:184, 217,
     229, 242`; `cli/counts.py:315, 335`), and both modules build their own
     `Console(file=sys.stdout)` (`list.py:271`, `counts.py:353`) in place of
     `_view.make_console`.
- **To do:** (1) a `CommandHandler` method, e.g. `finish_or_fail(manager,
  line, what)`, called by the three; (2) one `artifact_names(args)` on the
  artifact handler, raising the one error; (3) `clear` asks through
  `Prompter` (or `Prompter.yes_no` moves beside `BaseHandler`); (4) one
  table helper in `cli/_view.py` and `make_console` in both. IN33 adds to
  (4): the four `*_rows` functions of `cli/list.py` leave the module that
  imports Rich, so the web server does not import it
  (`docs/reviews/assessment-2026-12-25/architecture-tasks.md` IN33).
  Messages and table layout unchanged (`tests/test_cli_small_commands.py`,
  the list and counts tests).
- **Needs:** nothing. Opus, tests only.
- **Size:** S.

### CP-22. `CommandHandler.process`: the `except NotImplementedError` fallback, with a `print`

- **From:** `docs/code-problems-2026-12-09.md`, "Dead or unreachable live code", row 4 (`cli/_handler.py:338, 383`); the same as CA-2.27.
- **Kind:** fix (dead code)
- **Status:** not started (the comments were corrected in PR #495; the code is there)
- **Approved:** no
- **Now:** `cli/_handler.py:256-263`: `try: manager = self.make_manager(wks, args)` / `except NotImplementedError:` / `print(f"{args.command}: {len(sources)} source(s) over {wks} worker(s), ...")` / `return None`. `:212-215`, the base `make_manager`, raises it; every worker command overrides `make_manager` (ten definitions under `cli/`).
- **To do:** drop the `try` / `except`, leaving `manager = self.make_manager(wks, args)`: a subclass that forgets `make_manager` then fails with the base's message. A test in `tests/` that a bare `CommandHandler` subclass raises `NotImplementedError` from `process` (check first that no test relies on the printed line: `git grep -n "source(s) over" tests`).
- **Needs:** nothing.
- **Size:** eight lines.

### CP-9. `lux validate --strict` counts records with no schema as "invalid"

- **From:** `docs/code-problems-2026-12-09.md`, "Bugs in configured sources and the core", row 9 (`cli/validate.py`).
- **Kind:** fix
- **Status:** not started
- **Approved:** no
- **Now:** `cli/validate.py:65-67`, `raise RuntimeError(f"{invalid:,} invalid record(s)")`, where `invalid` adds `c["unvalidatable"]`.
- **To do:** specified in full as **BUG46** in `docs/reviews/assessment-2026-12-25/bugs.md` (the message names both counts; `tests/test_validate_task.py` changes with it).
- **Needs:** Rob's yes to BUG46.
- **Size:** five lines and a test.

### CA-2.38. Retired script names in `lux export`'s usage text

- **From:** `docs/comment-audit-2026-12-08.md` §2 `cli/`, `identify.py:6`, `merge.py:39-40`, `reconcile.py:46-47`, `export.py:3,5-7`, `viz.py:17`, `backup.py:4`, `_background.py:17-18`, `initialize.py:36-37` (Noisy: "retired script names and item numbers in usage text")
- **Kind:** docs
- **Status:** partly done. #495 cleaned `identify.py`, `merge.py:39-40` (`--all` wording), `reconcile.py`, `viz.py`, `backup.py`, `_background.py`, `initialize.py` (grep for `run-*.py`, `.sh`, `item N` finds nothing in them at the audited places). `export.py` still has it.
- **Approved:** n/a
- **Now:** `cli/export.py:15-17`: "Replaces `run-export.py`, `manage-data.py --nt`, export-source.py, exportExternal.py, make_dataset_lmdb.py, make_external_lmdb.py and the `export_parallel.sh` / `nt_parallel.sh` loops." This docstring is the command's `--help` text. The same kind of line, not listed by the audit, is in `cli/build.py:16` ("What `run-all.sh` did, as one command"), `cli/clear.py:11` ("Equivalents of the `manage-data.py` flags:" and the table under it), `cli/counts.py:24,283`, `cli/harvest.py:10`, `cli/load.py:11`, `cli/merge.py:12-13`, and `cli/_introspect.py:3` ("item W10").
- **To do:** delete the three-line "Replaces ..." paragraph from `cli/export.py`. If Rob wants the others gone too: drop the "Replaces ..." sentence in `harvest.py`, `load.py`, `merge.py`; reword `build.py:16` to "The phases, in order:"; drop "(..., item W10)" from `_introspect.py:3`; `clear.py`'s flag table and `counts.py`'s two mentions go only if nobody still translates from `manage-data.py` (deleted in 0f5d4b22). No test matches these strings (check with `grep -rn "run-export\|Replaces" tests/`).
- **Needs:** a word from Rob on the unlisted ones: CLAUDE.md says "Docstrings that name an old script (`run-merge.py`'s body) say where the code came from", which may be why they were kept.
- **Size:** minutes.

### DEV-11. `lux config set --local` refuses while any load runs

- **From:** devbox-install-2026-12-14.md, summary #11.
- **Kind:** fix
- **Status:** not started.
- **Approved:** no ("worth narrowing the guard")
- **Now:** `lux_pipeline/cli/config.py:406-407`: every writing action calls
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
- **Needs:** Rob's choice of rule.
- **Size:** small.

### DEV-25. A run killed outright is reported by every command for ever

- **From:** devbox-install-2026-12-14.md, summary #25.
- **Kind:** fix
- **Status:** not started.
- **Approved:** no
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
- **Needs:** nothing.
- **Size:** small.

### TODO-17b. The web UI's configuration page writes the record's own file, not a local override

- **From:** `docs/to-do.txt` E.17, second half ("the web UI config page writing local overrides")
- **Kind:** feature
- **Status:** not started
- **Approved:** no
- **Now:** `web/routers/config.py:131` `path, warnings = ConfigRecords(cfgs).find(key).write(key, data)`: the record's file in the pipeline-configs checkout. `docs/web.md:287` "The configuration pages read and write the configuration records' own files". The shell has the other way: `lux config ... --local` (`cli/config.py:40-52`, `config_store.py:357` `change_local(key, patch)`), which CLAUDE.md makes the rule for a machine's own changes ("local overrides (`LUX_LOCAL_CONFIG`), never edits to the checkout").
- **To do:** tests first in `tests/test_web_config*.py` and a case in `tests/test_web_security.py` (every change goes through `web/actions.record`). On the record page, a choice "for this machine only" (the default when `LUX_LOCAL_CONFIG` is set): the save handler computes the merge patch between the stored record and what was typed (the helper `lux config set --local` uses: read `cli/config.py:288-325` and call the same `ConfigRecords` methods, do not copy them) and calls `change_local`; the page shows a record's local override and offers revert (`cli/config.py`'s `revert`). The diff endpoint (`web/api/config.py:319`) shows the record "with the local override". Docs: `docs/web.md` Configuration bullet and `:287`, `docs/modules.md` web sections.
- **Needs:** Rob's yes, and whether local becomes the web's default
- **Size:** about 120 lines and 6 tests

### TODO-5. "Zero to dataset" as one path: data-gathering steps in `lux build`, or one numbered list

- **From:** `docs/to-do.txt` B.5
- **Kind:** decision, then feature or docs
- **Status:** partly done (the documentation option, loosely): `docs/install.md` sections 4 and 5 give download → load → `lux artifact` → `lux new-token` → `lux reconcile --baseline` → `lux identify` → `lux build` in order, and `docs/rebuild.md` 1.1-1.8 the same for a rebuild. Not one numbered list, and harvest is a cross-reference.
- **Approved:** no
- **Now:** `cli/build.py:110` `PHASES = ("clear", "artifacts", "reconcile", "identify", "merge", "portal", "export")`: a build starts from loaded datacaches. (`docs/install.md:372-374` still lists a `sheets` phase, which is now part of `artifacts`: fix with TODO-11.)
- **To do:** Rob chooses: (a) leave data gathering out of `lux build` and make install.md's section 4-5 one numbered list (see TODO-11); (b) a `lux bootstrap` (or phases before `artifacts`) running download → load → harvest → artifact --stale → new-token → reconcile --baseline → identify, each skipping what is done. (b) is a new command: by CLAUDE.md "Fit the architecture" it is a handler like `cli/build.py`'s (a list of `lux` steps run as child runs), and "skipping what is done" needs the ready-to-build checks of TODO-6 first.
- **Needs:** Rob's decision; TODO-6 before (b)
- **Size:** (a) with TODO-11; (b) about 150 lines and tests

### TODO-6. A "ready to build" check

- **From:** `docs/to-do.txt` B.6
- **Same work as:** the assessment's AR6c.
- **Kind:** feature
- **Status:** not started; specified in full as **AR6c** ("`ready()`, `lux build --check`, testinstall") with decision D9 in `docs/reviews/assessment-2026-12-25/architecture.md` (its task in `architecture-tasks.md` names this entry). `cli/testinstall.py` today checks artifacts (`check_artifacts`, `:291`), old index files (`:235`), globals (`:176`), not datacaches non-empty, a token, or the baseline.
- **Approved:** no (AR6c awaits Rob)
- **Now / To do:** as AR6c. One point from the source that AR6c should carry: `indexes_dir/yuid_personname.lmdb` is "pre-built outside" and missing silently (`docs/data-files.md:41`, `sources/lux/final/mapper.py:42`); `yul_headings.lmdb` is gone (0b0755be) and no longer applies. The assessment's BUG37 covers the person-name fallback.
- **Needs:** AR6c's decision
- **Size:** as AR6c

### TODO-15. The remaining legacy root scripts

- **From:** `docs/to-do.txt` E.15 ("Item 33: delete the legacy root scripts")
- **Kind:** decision
- **Status:** partly done: `manage-data.py`, the `run-*.py` scripts and the shell wrappers were deleted in 0f5d4b22 ("Delete manage-data.py and the scripts lux replaced"). Left at the repository root: `checkDataUpdates.py`, `fix-place-cycles.py` (+ `place-cycle-fixes.json`), `populate-timestamps.py`, `requirements.txt`.
- **Approved:** deletion of these three: no. Rob's instruction for the other root scripts was "assess, don't delete".
- **Now:** nothing imports or tests them. `checkDataUpdates.py` polls sources for new dumps (its header: "Pipeline #439"); `populate-timestamps.py` writes dump dates to a Google Sheet; `fix-place-cycles.py` reads the idmap and writes `place-cycle-fixes.json`. Two comments name them as callers: `storage/cache/postgres.py:198`, `:490`. `cycleBreakPath`/`Mapper.break_cycles` were removed (#464), so `fix-place-cycles.py`'s output has no reader.
- **To do:** for each, say whether a `lux` command does its job (`lux download`'s staleness for `checkDataUpdates.py`; nothing for `populate-timestamps.py`) and whether anyone runs it; then delete, move to `old/`, or port as a command. Fix the two comments in `storage/cache/postgres.py` with whatever is decided. `requirements.txt` against `pyproject.toml`: delete if redundant.
- **Needs:** Rob (who runs `checkDataUpdates.py` / `populate-timestamps.py`, if anyone)
- **Size:** small

## Network and downloads

### DUP-3.2. One HTTP client

- **From:** `docs/duplication-2026-12-23.md` 3.2 ("[checked]"). Many
  assessment items name this as "dup 3.2" or "duplication 3.2".
- **Kind:** move (with behaviour changes that are the point: timeouts, a
  User-Agent)
- **Status:** not on main. **Written once and never landed:** PRs #641 and
  #642 were merged into stacked base branches on 2026-12-23 and never
  reached `main`. The work is on `origin/network-clients` (commits
  `f2234244` "One HTTP client and one SPARQL client, in process/network/"
  and `b93d2e8d` "Fetchers and the feed walk ask through HttpClient"; base
  `414bdbd4`, the transfers move, which is on main as #640). Rob was asked
  whether to land them; no answer recorded. Since then `main` moved under
  them (`sources/wikidata/api.py` is now `process/network/wikidata.py`; the
  Wikidata uploader and harvester changed in #672-#679), so the branch
  needs porting, not a rebase.
- **Approved:** yes in substance (Rob believed 3.2 and 3.3 were done and was
  told on 2026-12-23 they were not; the home, `process/network/`, is Rob's).
  How to land it is Rob's to say.
- **Now:** no `HttpClient` at HEAD. Direct `requests` use:
  - `process/base/fetcher.py:19-20` (a `requests.Session`, `timeout = 5`
    `:15`, no User-Agent, no retry), `:61` `self.session.get(url,
    allow_redirects=..., timeout=self.timeout)` in a bare `except:`;
  - `process/base/harvester.py:171-172` (session, no timeout, no
    User-Agent), `:197` (`fetch_json`: errors become `{}`), `:223`, `:272`
    (`fetch_pmh`);
  - `sources/japan/harvester.py:40-46` (sets `USER_AGENT`, timeout `(10,
    120)`);
  - `process/network/wikidata.py:66` `WikidataApi` (session, User-Agent,
    per-minute pace, Retry-After, doubling backoff; `ask` `:84`, `post`
    `:151`, timeout 60);
  - `process/base/downloader.py:188` (`fetch_webpage`) and
    `process/network/http.py:142, 177` (`HttpTransfer`);
  - bare `requests.get` with no timeout or User-Agent:
    `sources/dnb/fetcher.py:29`, `sources/bnf/fetcher.py:73` (and `:20, 33,
    87` with headers and timeout but outside the session),
    `process/utils/mapper_utils.py:98` (`get_wikidata_qid`),
    `sources/artic/mapper.py:128`; session calls with no timeout:
    `sources/getty/fetcher.py:40`, `sources/oclc/fetcher.py:17`;
  - `cli/initialize.py:633` (schema fetch; has a timeout and `USER_AGENT`);
  - `artifacts/base.py:188, 225, 228` and `storage/qlever/base.py:83`
    (SPARQL: DUP-3.3);
  - `process/utils/xpath_ops.py:266` (a module's `__main__` demonstration).
  `USER_AGENT` is at `process/base/downloader.py:93`, imported by
  `artifacts/base.py:40`, `cli/initialize.py:103`,
  `sources/japan/harvester.py:11`, `process/network/wikidata.py:22`.
  The base `Fetcher.fetch` request/status/networkmap block
  (`fetcher.py:38-87`) is rewritten in `sources/oclc/fetcher.py:9-70`,
  `sources/bnf/fetcher.py:11-55, 59-118`, and as fallbacks in
  `sources/getty/fetcher.py:20-52` and `sources/dnb/fetcher.py:15-42`.
  `sources/lc/fetcher.py:64-92` has three `post_process` bodies that differ
  only in a path segment (`subjects`, `names`, `demographicTerms`). The
  Who's On First chunk-of-3 URL is built twice
  (`sources/wof/fetcher.py:36-51`, `sources/wikidata/base.py:143-153`).
- **To do:**
  1. Decide with Rob: port `origin/network-clients` onto main as two PRs
     (clients; then fetchers), each straight against `main`, or rewrite.
     Read both commits first: their messages list the behaviour changes.
  2. PR 1, `process/network/http.py`: `class HttpClient` (the branch's
     shape: `__init__(timeout=None, verify=True, headers=None,
     user_agent=None, session=False, ...)`, `request`, `get`, `post`,
     `retrying(ask, what, errors, wait_for)`), owning `USER_AGENT` (moved
     from the downloader), a default (connect, read) timeout of `(10, 60)`
     and certificate checking. Onto it: `BaseDownloader.fetch_webpage`,
     `HttpTransfer` (its own retry of a piece and its resume by byte range
     stay), `WikidataApi` (an `HttpClient` with a session; its pace,
     Retry-After and no-such-entity handling kept), `lux initialize`'s
     schema fetch. Tests first (`tests/test_network_clients.py` on the
     branch, 297 lines).
  3. PR 2: `Fetcher` and `HarvestProtocol` each hold a client (`session` a
     property over the client's, so a harvester still gives its default
     fetcher its own, `harvester.py:223`, and tests still give a stand-in).
     The bare calls in the BnF and DNB fetchers and `get_wikidata_qid`, and
     the session calls in the Getty, VIAF and Japan code, go through it. A
     test checks that nothing but `process/network/http.py` calls
     `requests` itself (known exceptions: `sources/artic`, unconfigured,
     and `xpath_ops`'s demonstration).
  4. PR 3 (not on the branch: "the fetchers' own copies of Fetcher.fetch's
     request and status handling are not touched"): split `Fetcher.fetch`
     into `request(url)`, `read_response(resp)` and `fallback(identifier)`
     hooks, and move the five sources' copies onto them; `LcshFetcher`,
     `LcnafFetcher`, `LcdgtFetcher` share one `post_process` with a class
     attribute for the path segment; one builder of the Who's On First URL.
  5. Behaviour that changes, to say in the PR (measured for the branch on
     2026-12-23): a fetcher and a feed walk send the pipeline's User-Agent
     where they sent the requests library's (Wikimedia's sites and ORCID
     answered 403 to the library's and 200 to ours; VIAF 403 and 404; the
     rest the same); a request that had no timeout gets `(10, 60)`;
     `Fetcher.fetch` keeps its 5 seconds; the BnF fetchers go through the
     session.
  6. **Deliberate differences to keep:** Wikidata's rate limit and
     Retry-After; `HttpTransfer`'s resume by byte range. **Not** `WmFetcher`'s
     browser User-Agent (`sources/wikimedia/fetcher.py:10`), which the list
     had as a difference to keep: the assessment's SEC14 reverses that (it
     sends `USER_AGENT`).
  7. Assessment requirements on this client, each specified in
     `docs/reviews/assessment-2026-12-25/`: SEC18 (redirects within the same
     registrable domain via SEC6's `site_of`; a 2 MiB limit on a fetched
     record in `read_response()`, never on downloads), SEC19 (every
     call has a timeout; read 60 s by default), SEC20 (User-Agent and retries on the base
     `Fetcher`; a non-JSON body is an error), SEC38 (the fetchers' bare
     `except:`), P19 (`Fetcher.session` lazy: **BASE CLASS**), BUG38 (the
     VIAF fetcher's redirect recursion; waits with VIAF), WP2a (per-host
     pace for a Wikipedia client). SEC6 goes before this starts.
     Rob, 2026-12-25: SEC14, SEC18, SEC19 and SEC20 are approved and done
     together, in PR 2. SEC14
     (Rob, 2026-12-25): PR 2 deletes `WmFetcher`'s browser `user_agent`
     override, which `origin/network-clients` kept as a class attribute,
     with SEC14's tests and its ten-record refetch check on databox_dev.
  - Docs: `docs/modules.md` (`process/network/`, `process/base/fetcher.py`,
    the harvester), `docs/codebase.md`.
- **Needs:** Rob's answer on landing the branch. **Fable writes** (the base
  `Fetcher` is split into hooks five sources' fallbacks must fit). Fetch
  and harvest only: no build output changes, but a live fetch of each
  configured source's URL should be tried on a build server.
- **Size:** M to L; about 150 lines saved; three PRs.

### DUP-3.3. One SPARQL client

- **From:** `docs/duplication-2026-12-23.md` 3.3.
- **Kind:** move
- **Status:** not on main; written on `origin/network-clients` with 3.2
  (commit `f2234244`: `process/network/sparql.py`, 206 lines: `SparqlError`,
  `class SparqlClient(HttpClient)` with `select`, `tsv`, `rows`, `send`,
  `update`; `tsv_literal`, `tsv_iri`). See DUP-3.2 for its state.
- **Approved:** as DUP-3.2.
- **Now:** `artifacts/base.py:187-262`: `_sparql_once`, `sparql_json`
  (`:203`), `_sparql_tsv_once`, `sparql_tsv` (`:244`), the same retry loop
  twice; `sparql_rows`, `tsv_iri`, `tsv_literal` beside them.
  `storage/qlever/base.py:67-111` `SparqlClient` (POST, `QleverError`, no
  retry). The artifact functions are imported outside `artifacts/`:
  `sources/wikidata/harvester.py:24` and `sources/wikidata/uploader.py:21`
  (`sparql_rows`, `tsv_iri`, `tsv_literal`), so they are not artifact code.
  Other users: `artifacts/getty.py:71, 159, 226`,
  `artifacts/languages.py:156`, `artifacts/pairs.py` and
  `artifacts/wikidata.py` (TSV). The Getty endpoint constant is at
  `artifacts/getty.py:48` and `artifacts/languages.py:48`; Wikidata's at
  `sources/wikidata/base.py:10` and `artifacts/languages.py:47`.
- **To do:** after (or with) DUP-3.2's first PR: `process/network/sparql.py`
  `SparqlClient(HttpClient)` for one endpoint (JSON, TSV to a file, rows,
  update; retry policy and the error class as settings); a generator asks
  `self.sparql(endpoint)`; `sparql_json`, `sparql_tsv`, `sparql_rows` go
  from `artifacts/base.py`; QLever's client becomes a `QleverClient`
  subclass that words its errors for the store and sends the token. One
  constant per endpoint. On the branch this changed: a JSON query over
  2,000 characters is POSTed (as a TSV one already is); requests pass
  `verify=True` explicitly; QLever requests carry the User-Agent. Error and
  warning texts unchanged. About ten test files stub `sparql_json` by name
  (`tests/test_artifacts.py`, `test_pairs.py`, `test_copied.py`,
  `test_artifact_languages.py`, `test_artifact_stores.py`,
  `test_refgraph.py`, `test_wikidata_*.py`): they change to the client.
  Assessment: SEC8 goes before this.
- **Needs:** as DUP-3.2. **Fable writes.**
- **Size:** S to M; about 40 lines saved.

### DEV-9. rsync stops on the stale links in the Wikimedia mirror's `latest/`

- **From:** devbox-install-2026-12-14.md, summary #9 and "21:38 wikimedia".
- **Kind:** fix
- **Status:** not started. databox_dev has a local override to the dated
  directory (`commonswiki/20261201/`, with `rsync.delete`), which must be
  rewritten by hand for every new dump.
- **Approved:** no
- **Now:** `lux_pipeline/process/network/rsync.py:126` `BASE_OPTIONS =
  ("-rtL", "--partial", "--delay-updates")`; only exit 24 is tolerated
  (`:130` `VANISHED = 24`, `:166-172`): exit 23 ("symlink has no referent",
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
- **Needs:** Rob: (a) or (b); databox_dev for a real run.
- **Size:** small.

### DEV-8. BNE's downloads answer 403

- **From:** devbox-install-2026-12-14.md, summary #8.
- **Kind:** fix (pipeline-configs)
- **Status:** UNVERIFIED (no network from here). On 2026-12-14 every
  `www.bne.es/media/datosgob/...-JSON.zip` answered 403 from databox_dev;
  pipeline-configs `bne.json` still names those URLs
  (`input_files.records`, `zip/arraylines/json`).
- **Approved:** no ("left out of this install", Rob).
- **Now:** a new machine cannot download BNE; the build server has its
  copy.
- **To do:** from a machine with a browser, find whether the files moved or
  the site refuses automated clients (a User-Agent); fix the URLs in
  pipeline-configs, or record in `bne.json`'s `note` that the files are
  fetched by hand. `lux download --source bne` on databox_dev.
- **Needs:** network; Rob if the answer is "by hand".
- **Size:** small.

## Tests and samples

### SAMPLE-1. Decide what `docs/sample_config/` is, then refresh it and move the tests off it

- **From:** `docs/sample_config/` (36 files: 35 JSON records and `example-dotenv.txt`); CLAUDE.md "Never build tests on `docs/sample_config` (out of date)"; the same decision is AR13 part 4 / architecture Q8-Q9 in `docs/reviews/assessment-2026-12-25/architecture.md`.
- **Same work as:** part 4 of the assessment's AR13 (`assessment-2026-12-25/architecture.md`, "AR13. Tests: README, markers, the two skips, `sample_config`"; its task in `architecture-tasks.md` waits on this answer). One decision. This entry has the measurements and both ways out; AR13 does the test work.
- **Kind:** decision, then move + fix
- **Status:** not started.
- **Approved:** no.
- **Now:** it is not documentation and it cannot simply be retired: it is the configuration `lux initialize --samples` installs (`lux_pipeline/cli/initialize.py:112`, `SAMPLES = ... / "docs" / "sample_config"`; `docs/install.md:78`, `docs/cli.md:1450`). It is program data kept under `docs/`. How out of date it is, measured:
  - all 89 `*Class` paths in it import (so the two reasons `tests/webui_fixtures.py` used to give, "classes that no longer exist, no `idmap_name`", were themselves out of date, and its docstring was corrected when this file was made: `base.json` has `idmap_name`), and `tests/test_cli_initialize.py::test_the_shipped_samples_check_clean` passes;
  - against pipeline-configs it has 35 records where the live configuration has 75: no artifact, rule or upload records at all, and fewer sources;
  - of the 32 records with the same name in both, 23 differ in keys. The ones that matter: `dnb`, `geonames`, `ipch`, `ycba` still use `dumpFilePath` / `dumpFileType` where the live records use `input_files` (every source loads through the DSL since #650-#656); `aat`, `tgn`, `ulan` name a different `harvesterClass` and lack `harvestProtocolClass` / `input_files`; `lcsh` names a different `indexLoaderClass`; `wikidata`, `wikimedia`, `wof`, `japan`, `japansh`, `lcdgt` lack the download and loader keys; `globals.json` lacks 31 keys;
  - `map_idmap_sub.json`, `base.json` and `caches.json` have no file of the same name in pipeline-configs (`docs/subsidiary-idmap.md:16` cites the first as its example).
- **Readers, and what each needs:**
  - `lux_pipeline/cli/initialize.py:112` and about 15 tests in `tests/test_cli_initialize.py` (through `initialize.SAMPLES`): a small configuration that installs and passes `lux config check`. Needs the directory to exist, wherever it lives.
  - `tests/test_source_downloaders.py:145` reads `pleiades.json` for `dumps_dir` and `input_files` and asserts the exact URLs; `:172-177` (`ror`, `viaf`, `pleiades`): the file parses, every `*Class` imports, `downloaderClass` ends in `Downloader`.
  - `tests/test_yale_loaders.py:186-191` (`ycba`, `ypm`, `yuag`, `ipch`, `pmc`): parses, has `dumpFileType` or `input_files`, classes import.
  - `tests/test_bne_bnf_pleiades_loaders.py:199-207` (`bne`, `bnf`, `pleiades`): classes import, and every `input_files.records` entry's `type` is accepted by the loader's `process_fmt`.
  - `tests/test_dnb_loader.py:125-130`: `dnb.json`'s `input_files` types are exactly `arraylines.gz/json`, `sachbegriff.gz/json`; classes import.
  - `tests/test_wikipedia_source.py:49-54`: `wikipedia.json` classes import; first `input_files` type is `lines.gz/json`.
  All of these pass today (126 passed, 1 skipped over the six files). The five are really tests of the samples, not tests built on them: they check that the shipped records still name real classes and DSL types.
- **To do:** (1) Rob decides: keep `--samples` (then the samples are a supported product and must track the code), or drop it now that `lux initialize` clones pipeline-configs by default (#402). (2) If kept: move the directory out of `docs/` to package data (for example `lux_pipeline/cli/data/sample_config/`, added to `[tool.setuptools.package-data]`; today `SAMPLES` is found relative to the repository, so it only works from a checkout), update `SAMPLES`, the two doc lines, the `subsidiary-idmap.md` citation and the six test files; refresh the 23 drifted records from pipeline-configs (DSL `input_files` everywhere, current harvester classes); replace the five per-source "sample parses and resolves" tests with one parametrised test over every sample record (classes import, DSL types accepted by the record's loader), keeping the exact-value assertions (pleiades URLs, dnb types) on records written in the test; then correct CLAUDE.md and `tests/webui_fixtures.py:16`. (3) If dropped: remove `--samples` and `install_samples` from `initialize.py`, rewrite the `test_cli_initialize.py` tests on `tests/webui_fixtures.py`, give the five source tests their records inline, move `map_idmap_sub.json`'s content into `docs/subsidiary-idmap.md`, delete the directory.
- **Needs:** Rob's decision (1). No live instance.
- **Size:** medium either way (the test rewrites are most of it).

### TODO-8. An end-to-end test: initialize → load → index → artifacts → build → export

- **From:** `docs/to-do.txt` C.8
- **Same work as:** the assessment's AR3.
- **Kind:** feature (tests)
- **Status:** not started; specified in full as **AR2** (fixture installation) and **AR3** ("The build chain test") in `docs/reviews/assessment-2026-12-25/architecture.md` (AR3 cites this entry), with AR1 and AR4 beside them.
- **Approved:** no (awaits Rob with the assessment)
- **Now / To do:** as AR3. AR3's task (`architecture-tasks.md`, its **Docs** line) removes this entry when it lands.
- **Needs:** AR1, AR2
- **Size:** as AR3

### DET-3. Determinism tested through the pipeline with real data

- **From:** `docs/determinism-audit.md` "Testing through the pipeline with real data"
- **Kind:** feature (tests / measurement)
- **Status:** not started. `experiments/recon_test/` (`detrecon.py`, `test_determinism.py`, `pull_lux_class.py`) still replays production concepts through assertion → cluster → assign; the merge-side tests run on stubs (`tests/test_determinism_fixes.py:274` `test_merge_output_independent_of_equivalent_set_order`). Nothing asserts byte-identical merged output across worker counts and orderings on real records.
- **Approved:** no
- **Now:** build-to-build differences are measured after the fact by comparing builds (the equivalent-order churn fixed in PRs #636, #637; INCS-7a is the next comparison).
- **To do:** two parts.
  1. In pytest, small: the assessment's **AR3** build chain test (`docs/reviews/assessment-2026-12-25/architecture.md`) runs load → reconcile → identify → merge → export on a fixture installation; add to it one parametrised case that runs the chain with `--max-workers 1` and with 3 slices (`--my-worker i --max-workers 3` in turn) and asserts the merged records and the export files are byte-identical. Depends on AR1-AR3.
  2. On real data, on databox_dev, not in pytest: with the concepts snapshot the experiment already pulls (`experiments/recon_test/pull_lux_class.py`; people, places, events once pulled), run reconcile → identify → merge twice into two scratch installations with different worker counts and compare the merged caches (`lux export --cache merged` to JSONL, sort, `cmp`). Record the command and the result in `experiments/recon_test/README.md`. The experiment's harness predates the package layout (its last change is 1c12ec2e): check it imports before relying on it.
- **Needs:** AR3 for part 1; databox_dev and disk for part 2; re-measure build churn only after both builds have #636 (Rob's note)
- **Size:** part 1 about 30 lines on top of AR3; part 2 half a day

### CP-37. `test_a_builds_stream_passes_to_the_next_step` is a timing race

- **From:** `docs/code-problems-2026-12-09.md`, "Flaky tests", row 2; also TODO-17.
- **Same work as:** TODO-17a. Both are point 3 of the assessment's AR13.
- **Kind:** fix (test)
- **Status:** not started: the test is skipped (`tests/test_web_runs.py:365`, `@pytest.mark.skip(reason="depends on timing: often fails when the machine is busy")`).
- **Approved:** no
- **Now:** as above; CLAUDE.md lists it as one of the two skipped tests.
- **To do:** specified in full as **AR13** in `docs/reviews/assessment-2026-12-25/architecture.md` (the test rewritten to wait for the event, not for a time). CLAUDE.md's "Environment and testing" paragraph loses its mention in the same PR.
- **Needs:** AR13's approval.
- **Size:** an hour.

### TODO-17a. The flaky `test_a_builds_stream_passes_to_the_next_step`

- **From:** `docs/to-do.txt` E.17, first half (also code-problems-2026-12-09 "Flaky tests")
- **Same work as:** CP-37. Both are point 3 of the assessment's AR13.
- **Kind:** fix (test)
- **Status:** not started: `tests/test_web_runs.py:365` `@pytest.mark.skip(reason="depends on timing: often fails when the machine is busy")`. Specified as part of **AR13** in `docs/reviews/assessment-2026-12-25/architecture.md` ("rewritten to wait for the first `status` event before writing the child run").
- **Approved:** no (with AR13)
- **Now / To do:** as AR13, point 3.
- **Needs:** nothing
- **Size:** small

## Docs

`docs/install.md` was not edited in this sort (Rob has changes to it in progress): its stale lines are in TODO-4 and TODO-11.

### SUB-2. subsidiary-idmap.md still describes a Redis master and a deleted script

- **From:** `docs/code-problems-2026-12-09.md` line 85,
  `docs/comment-audit-2026-12-08.md` line 85, and the assessment
  (`architecture.md`: "`docs/subsidiary-idmap.md:37, 39, 97, 103` describe a
  Redis master"); found again while sorting.
- **Same work as:** CP-40 and CP-41 (two of its lines). All three are the Docs part of the assessment's IN4.
- **Kind:** docs
- **Status:** not started.
- **Now:** the `masterMap` row ("The sample `map_idmap.json` is redis"),
  the `copyUpdateToken` row ("free against a redis one"), "redis kept
  update tokens as pseudo-members ... the same test `migrate-idmap.py`
  uses" (`migrate-idmap.py` was deleted in `dd5678ed`).
- **To do:** the assessment's IN4 (`architecture-tasks.md`, "The
  subsidiary's Redis-era probes and fallbacks") lists this file under
  Docs: correct it in that PR.
- **Needs:** nothing.
- **Size:** small.

### CP-40. `docs/subsidiary-idmap.md` names `migrate-idmap.py`, which was deleted

- **From:** `docs/code-problems-2026-12-09.md`, "Docs outside the comment pass", bullet 1 (`docs/subsidiary-idmap.md:105`).
- **Same work as:** SUB-2.
- **Kind:** docs
- **Status:** not started
- **Approved:** n/a
- **Now:** `docs/subsidiary-idmap.md:101-103`: "Tokens are filtered out of incoming member sets, the same test `migrate-idmap.py` uses." No `migrate-idmap.py` in the repository (deleted in 0f5d4b22).
- **To do:** covered by **IN4** in `docs/reviews/assessment-2026-12-25/architecture.md`, which rewrites `docs/subsidiary-idmap.md:37, 39, 97, 103` for Postgres and memory masters. Alone: end the sentence at "member sets." (the whole bullet describes a Redis master and goes if IN4 is done).
- **Needs:** nothing.
- **Size:** one line.

### CP-41. `docs/subsidiary-idmap.md`'s `masterMap` row says the sample `map_idmap.json` is Redis

- **From:** `docs/code-problems-2026-12-09.md`, "Docs outside the comment pass", bullet 2.
- **Same work as:** SUB-2.
- **Kind:** docs
- **Status:** not started
- **Approved:** n/a
- **Now:** `docs/subsidiary-idmap.md:37`: "| `masterMap` | **Required.** The `name` of another map store config ... The sample `map_idmap.json` is redis; ...". A map with no `storeClass` is Postgres (`config.py:795`), and the live map is.
- **To do:** covered by **IN4** in `docs/reviews/assessment-2026-12-25/architecture.md` (the four doc lines). Alone: the row says "the live `idmap` is `storage.idmap.postgres.IdMap`" and drops the Redis sentence.
- **Needs:** nothing.
- **Size:** one line.

### DF-6. data-files.md's tables are out of date in places

- **From:** found while sorting data-files.md (no id in the source).
- **Kind:** docs
- **Status:** not started (the document was not rewritten).
- **Approved:** n/a
- **Now:** (1) `lib_okay_parts.json` is listed as read at
  `sources/yale/library/mapper.py:77`: nothing reads it
  (`git grep okay_parts -- lux_pipeline` is empty; `docs/artifacts.md`: "its
  loading code removed 2026-12-02"). (2) `unidentified_people_ulan.csv` is
  listed as "Pre-built outside ... until a generator asks Getty's SPARQL
  endpoint": it has been generated since 2026-12-03 and is package data
  since 2026-12-14 (`artifacts/getty.py`, pipeline-configs
  `unidentified_people_ulan.json`). (3) The `file:line` references are of
  2026-11-18: `sources/lux/final/mapper.py:32` and `:39` are now `:34` and
  `:42`; `process/tasks/merge_task.py:119` is `:175`;
  `process/phases/reconcile.py:135`, `merge.py:43`,
  `storage/idmap/postgres.py:260`, `process/reference_manager.py:143`,
  `process/validator.py:48`, `cli/initialize.py:369` were not rechecked.
  (4) `sameAs/matches-llm.csv` / `llm_matches` in section 2's
  `global_equivs.lmdb` row: replaced by `ai_links`.
- **To do:** correct the four; name symbols, not line numbers.
- **Needs:** nothing.
- **Size:** small.

### TODO-4. install.md does not say how to get Python 3.11+ on Ubuntu 22.04

- **From:** `docs/to-do.txt` A.4
- **Kind:** docs
- **Status:** partly done: `docs/install.md:3` says "needs Python 3.11 or later"; `pyproject.toml:9` `requires-python = ">=3.11"`.
- **Approved:** no
- **Now:** `docs/install.md:14-16` (Ubuntu): `apt install python3-pip python3-venv git`, then `:39` `python3 -m venv ENV`. On Ubuntu 22.04 that is Python 3.10, and `pip install -e .` refuses.
- **To do:** in section 1 (Ubuntu), one paragraph: on 22.04 install 3.12 from the deadsnakes PPA (`add-apt-repository ppa:deadsnakes/ppa; apt install python3.12 python3.12-venv`) or with `uv`, and make the venv with `python3.12 -m venv ENV`; 24.04's `python3` is 3.12 and needs nothing. (The build server's `~/ENV3` and databox_dev's `~/lux/ENV` are 3.12 made this way.)
- **Needs:** nothing
- **Size:** 5 lines

### TODO-11. install.md as one straight path, with time and disk per step

- **From:** `docs/to-do.txt` D.11
- **Kind:** docs
- **Status:** partly done: `docs/install.md` is in order (1 system packages, 2 code, 3 an installation, 4 data, 5 a first build) and says when to run `lux pg-tune` (`:197-208`, "again after the first build").
- **Approved:** no
- **Now:** no expected time or disk for any step and no disk-sizing table (`grep -n -i "GB\|disk\|hours" docs/install.md`: nothing). `:372-374` names a `sheets` build phase that `cli/build.py:110` no longer has. `:176` says "pipeline-configs has eighteen" artifacts; pipeline-configs `subs/artifacts_cache/` has 21 records (the table's rows name 21: count them when editing).
- **To do:** (1) a table at the top of section 4: per source, download size, load time, datacache size, from databox_dev's run records (`<log_dir>/download-*/run.json`, `load-*/run.json`, `lux counts`, `lux pg-maintain` table sizes) and `docs/devbox-install-2026-12-14.md`; a total disk figure for `dumps_dir`, Postgres, `indexes_dir`, exports. (2) Number the commands of sections 4-5 as one list (TODO-5a). (3) Fix the phase list and the artifact count. (4) TODO-3b/3c/4's lines.
- **Needs:** databox_dev for the numbers
- **Size:** half a day

### DEV-23. Running one failed slice of a load again is possible, and nothing says how

- **From:** devbox-install-2026-12-14.md, summary #23.
- **Kind:** docs (or a small feature)
- **Status:** not started in `docs/cli.md`; the trimmed box note keeps the
  command that was used.
- **Approved:** no
- **Now:** the index rows of a load are a set named for the load run's
  directory name (`lux_pipeline/process/tasks/load_task.py:104-111`,
  `"run": name`), so `lux load --source S --max-workers N --my-worker K
  --prefix <other parent>/<the failed run's directory name>` completes the
  failed run's set. `docs/cli.md` (`lux load`) and `docs/artifacts.md`
  ("Source indexes") do not say so.
- **To do:** a paragraph in `docs/cli.md` under `lux load`, with the
  example; or `lux load --retry-slice K --prefix <failed run>` that does
  the same and checks the slice has no done marker.
- **Needs:** nothing for the docs.
- **Size:** small.

### IMG-1. The architecture diagrams show the 2024 pipeline

- **From:** `docs/architecture.png`, `docs/architecture2.png`, `docs/architecture2-annotated.png`.
- **Kind:** docs / decision
- **Status:** not started. All three date from the initial import (13b08f43, 2024-03-04) and have never been changed.
- **Approved:** n/a
- **Now:** one link in the repository: `README.md:122`, `![architecture diagram](docs/architecture2.png)`. Nothing links `architecture.png` or `architecture2-annotated.png` (`git grep`). None shows the current architecture:
  - `architecture2.png` (the one the README shows): harvest, fixes, reconcile, re-identify, merge, map, export, load into MarkLogic. The phases are still broadly right, but it shows "Ext Reconciled Cache", "Unit Rec Cache2" and "Ext Rec Cache2" (the reconciled caches and recordcache2 were dropped, #526/#527) and a "Merged ML Cache" (dropped, #525), MarkLogic as the only target (no QLever export), a "Scheduler", and no artifacts, compiled stores, reference graph, uploads or `lux update`.
  - `architecture2-annotated.png`: the same with file names that no longer exist (`run-integrated.py`, `run-merge.py`, `run-export-load.py`, `idmap/redis.py`, `collector/collect.py`, `harvester/activitystreams.py`, `config/config.py`, `marklogic/middleware.py`) and a Redis "Refs Queue".
  - `architecture.png`: an older design again (re-identify before merge on each side, "Gather IDs", "Fetch Ext Record", "GeoCoder", "Ext Search Service").
- **To do:** Rob decides: redraw one current diagram for the README (source format kept beside it so it can be edited), or remove the README's Architecture section in favour of `docs/codebase.md`. Either way `git rm` the two unlinked images; `architecture2.png` goes when the README stops linking it. Not deleted here, as instructed.
- **Needs:** Rob.
- **Size:** small (removal) or medium (a new diagram).

## Measurements and operations needing databox_dev or a build server

No code, or none until the numbers are in. Entries elsewhere that also need a server say so in **Needs**.

### DUP-4.1. Loader DSL: the full-size load comparisons

- **From:** `docs/duplication-2026-12-23.md` 4.1 ("Still to do on a build
  server: the full-size loads compared with the last ones").
- **Kind:** measurement
- **Status:** partly done. The code is done: GeoNames, LC, ORCID, VIAF and
  Wikidata load through the DSL (#650-#655), and `Loader.load`, the
  `get_identifier_*` and `filter_line` hooks, `start_progress`,
  `reads_own_files`, `dump_type`, `uses_dsl`, `YulLoader.load` and the load
  manager's three-way dispatch are gone (#656; all landed on main by #657).
  `GnLoader` no longer builds Linked Art itself: `post_process_other`
  (`sources/geonames/loader.py:132-139`) calls
  `GnMapper.place_from_columns`. Compared on databox_dev so far: GeoNames,
  old loader (`b4a498f6`, with `LOADCMP_LEGACY=1`) against the DSL:
  **identical on 13.5M records** (the DSL about 35% slower per slice).
- **Approved:** yes (Rob's decisions of 2026-12-23: every configured source
  loads through the DSL).
- **Now:** on databox_dev, `~/lux/restore-test/day9.sh` (log `day9.log`)
  also ran ORCID (the shards) and a 1M-entity Wikidata sample, old against
  DSL, 12 slices each into files (`loadcmp2.py`, `cmpload.py`; checkouts
  `code-old`, `code-main`); **those two results have not been read.** Not
  compared at all: the full Wikidata dump and VIAF (neither dump is on
  databox_dev), LC, and the `reconcile_id` index rows the loads write; the
  Wikidata load has not been timed. The DSL counts lines from one, so which
  worker gets which line differs from the old loops: compare the union of
  the slices, not slice by slice.
- **To do:** read `day9.log` for ORCID and Wikidata and record the result
  here. Then, on a build server with the dumps: a full Wikidata load and a
  VIAF load compared with the last build's datacache (keys and a sample of
  records) and `reconcile_id` rows, and the Wikidata load timed. The
  loaders of the unconfigured sources that keep a `load()` nothing calls go
  with DUP-2.2.
- **Needs:** databox_dev (ssh), then a build server with the full dumps.
  STRUCT-D1 waits on the first half of this.
- **Size:** an hour to read; a day of machine time for the full loads.

### DUP-4.3. Mapper helpers: the before-and-after comparison

- **From:** `docs/duplication-2026-12-23.md` 4.3 ("Check: map a sample of
  every touched source before and after and compare the records; then a
  build").
- **Kind:** measurement
- **Status:** the code is done: `Mapper.time_span` and `Mapper.dated_event`
  (`process/base/mapper.py:463, 482`; #658), `WdMapper.time_span`
  (`sources/wikidata/mapper.py:100`), `Mapper.parse_xml` with `XML_ROOT`
  (`:237`; #659), `UnitMapper` (`sources/yale/unit_mapper.py`; #660),
  `LcMapper.graph_root` (`sources/lc/mapper.py:127`; #661). Dropped by Rob
  (2026-12-23): the `JsonLdMapper` base, the SKOS label helper, the list
  idiom. **UNVERIFIED: whether the list's check was run for #658-#661.**
  Their commit messages name no comparison, and it could not be asked of
  databox_dev from here. The E2 comparison (identical on 27 sources) was
  main against `struct-E2`, both after these PRs, so it does not cover them.
- **Approved:** yes (done at Rob's request).
- **Now:** left as they are, each for a reason: spans made of two dates
  (DNB's and VIAF's active periods, Wikidata's start and end time); bne;
  isni and japan (`sources/japan/mapper.py:74` has its own `time_span`);
  the unconfigured sources (DUP-2.2) and the JSON-LD `BnfMapper` (DUP-2.4).
  The assessment notes `sources/ror/mapper.py` was not reached (its M18),
  and M6 cites the dropped label helper.
- **To do:** on databox_dev, map the same sample of LC, DNB, BnF, VIAF,
  Wikidata and the four Yale units with the code before #658 (the
  `code-old` checkout there is `b4a498f6`, which is before them) and with
  main, using the E2 comparison script (`mapcmp2.py`: transform +
  `post_mapping`, 5,000-key samples), and compare. If a build since
  2026-12-23 has been compared with the one before (build churn), say so
  and close this instead.
- **Needs:** databox_dev.
- **Size:** an hour or two of machine time.

### INCS-7a. The churn measurement: does an unchanged record hash the same across two full builds?

- **From:** incremental-update-spec.md "Step 7", "7a, the churn
  measurement"; incremental.md "Order of work" item 6.
- **Kind:** measurement, then a decision
- **Status:** partly done. The baseline was hashed on databox_dev
  (`~/lux/spike/churn/build-2026-12-21.tsv`, 44,213,626 records;
  `hash_export.py`, `run.sh`: blake2b-128 of each exported record's `json`
  with sorted keys, `uuid<TAB>type<TAB>hash`). A first comparison of the
  builds of 21 and 22 December found 1.8M of 44.2M records differing only
  in the order of `equivalent`; PR #636 (`Reidentifier._cap_equivs` sorts
  always) and #637 fixed that. No comparison has been made between two
  builds that both have #636.
- **Approved:** yes (Rob, 2026-12-21).
- **Now:** nothing records which merged records a full build changed; the
  export phase writes no per-record hash.
- **To do:** after two consecutive full builds on databox_dev that both
  include #636: `~/lux/spike/churn/run.sh build-<date>` for each, merge-join
  the two files on uuid, count created / deleted / changed, diff a sample
  of the changed ones and name each source of churn (build tokens, labels
  chosen differently, ordering). Then decide: (a) if unchanged records hash
  the same, the export phase writes `uuid<TAB>hash` of each record's
  exported `json` (sorted keys, without `admin.conversion-date` and the
  rest of the envelope) beside the JSONL, the build driver sorts and
  merge-joins it against the previous build's file, and the build's
  Creates / Updates / Deletes go into the stream (about 1.8 GB a build for
  45M records, minutes); (b) if most records differ for reasons that cannot
  be removed, a build publishes one full-refresh activity and only updates
  publish real activities. Write the result into `docs/update.md`.
- **Needs:** databox_dev, two full builds with #636; UNVERIFIED: whether
  the spike files are still on the box.
- **Size:** the measurement an hour of machine time a build; (a) about 150
  lines in the export phase and the build driver.

### PERF-2.1. Statement-level measurements of a current build

- **From:** performance-backlog.md §2.1, "Collect during the next run"
- **Kind:** measurement
- **Status:** partly done. Answered since: `synchronous_commit` is `off` on
  the server (§5, 2026-09-06); `all_refs` dead tuples during reconcile (0.2%
  dead, 181 autovacuums: the cursor snapshots do not overlap the queue's
  draining); the python/postgres cpu split and iowait are in every timing
  file now (`HostCpu`, `process/utils/host.py`, `docs/modules.md:384`); the
  `acquire.*` sub-stages are in every report. Not known to have been
  collected: `pg_stat_statements` ranked by `total_exec_time` and by
  `calls`, and sampled `pg_stat_activity` wait events, for a build on the
  current code. UNVERIFIED: needs the build server; no file in the repo
  holds such a sample later than the one §2.1/§2.2 quote.
- **Approved:** n/a
- **Now:** `lux pg-tune` recommends the settings that make it possible
  (`storage/postgres/pg_tune.py:572-586`: `pg_stat_statements`,
  `track_io_timing`, `log_lock_waits`, `log_autovacuum_min_duration`); nothing
  collects or keeps the result.
- **To do:** on a build server with those settings on:
  `SELECT pg_stat_statements_reset()` before each phase; at the end of the
  phase save the top 30 by `total_exec_time` and by `calls`; sample
  `pg_stat_activity` (state, `wait_event_type`, `wait_event`, query prefix)
  every 10 s through reconcile and reconcile-refs. Put the result in the
  build's run directory. The earlier sample found `LWLock/WALWriteLock` at
  40.9% of active backend time and `COMMIT` at 51.5% of running statements
  before the write connection went to autocommit: the question is what leads
  now. No code change is required; if it is to be repeatable, it is a
  sampler the driver starts beside `HostCpu`, written to the run directory
  (ask Rob where it fits first).
- **Needs:** a build on databox_dev or production; `pg_stat_statements`
  loaded (a server restart).
- **Size:** an hour beside a build; a day if made a component.

### PERF-4.5. Reference claim: confirm the fix on a build; the tail and the probes

- **From:** performance-backlog.md §4.5
- **Kind:** measurement (then small fixes if it says so)
- **Status:** partly done. Done: the claim goes through a `(dist, uri)`
  index from where the process's last claim ended (#544,
  `ReferenceMap.popitems`, `storage/idmap/postgres.py:1919`; the index is
  made by `prepare_queue`, `:1747`); claims mark rows `claimed` instead of
  deleting them and `done_refs` is written a claim at a time (#545,
  `mark_done` `:2025`, `finish_claims` `:2004`), which also replaced the
  per-reference `did_ref` round trip; the queue is counted at most every 2 s
  (`process/reference_manager.py:62-65`, `:266-300`). `REF_STORAGE` on
  tables that existed before it: `lux pg-tune --sql` prints the `ALTER` when
  a table lacks it (`storage/postgres/pg_tune.py:672-689`). Not done: the
  three tuning suggestions and the look at the collector's probes.
  UNVERIFIED: whether a full build since #544/#545 has been read for the
  `claim` stage (they were measured on a local 1M-reference benchmark:
  claims 547 s to 53 s).
- **Approved:** n/a
- **Now:** `self.ref_batch = 50` (`process/reference_manager.py:53`);
  `_claim_size` returns
  `max(1, min(self.ref_batch, remaining // self.ref_workers))` (`:300`), so
  the floor is still 1 when fewer references than workers are waiting.
- **To do:** in the next production and databox_dev timing reports read
  reconcile-refs' `claim` stage (it was 39% and 43% of the phase on
  2026-12-19; it also counts `_wait_for_refs`' idle sleeps) and the new
  `requeued_shorter` count. If `claim` is still large: (1) a floor of 8-16
  in `_claim_size` instead of 1; (2) a larger `ref_batch`; both change only
  how many references a worker holds, and `_wait_for_refs` (`:302`) must
  still stop one worker inheriting the whole tail. Separately: the refs
  phase made 4.0 recordcache probes (`acquire.cache_hit`) per reference;
  see whether `Collector.collect` asks sources it could rule out from the
  URI's namespace first.
- **Needs:** timing reports from builds run after 2026-12-20.
- **Size:** reading the reports: an hour. Each fix: a few lines and a test in
  `tests/` beside the reference manager's.

### PERF-4.9. More workers on production

- **From:** performance-backlog.md §4.9 (and §4.13, now obsolete)
- **Kind:** measurement
- **Status:** partly done. The count is one setting now, `LUX_MAX_WORKERS`
  ("Default: the cores less three", `env.template:70-71`), read by every
  parallel phase, so the 21 shell-script sites of §4.13 are gone with the
  scripts. Production still ran 24 workers on 36 cpus on 2026-12-19.
  UNVERIFIED: whether 32 has been tried since the run-3 experiment, whose
  result the document never recorded.
- **Approved:** n/a
- **Now:** measured at 24 workers during reconcile: 23.6 of 36 cores busy,
  1.5% iowait, no lock waits, 0.98 cores a worker (0.53 python, 0.45
  postgres) (`docs/performance-backlog.md` §2.1). Projection: 32 workers
  87% busy, 36 saturated.
- **To do:** one production build with `LUX_MAX_WORKERS=32` and compare
  `lux timing-report --compare` with the last 24-worker build. Expect
  reconcile and reconcile-refs to gain (round-trip bound); merge and export
  are disk bound and may not. Before: `max_connections` at least 3 a worker
  plus the drivers' (`lux pg-tune --workers 32`). Watch, in the order they
  would break: lock waits (`log_lock_waits`: reconcile's workers upsert the
  same external records), `IO/DataFileRead` share, and the memory the
  mlocked snapshot and indexes need beside 32 workers. Do not go past 32
  without measuring it. If merge wants fewer workers than reconcile, that
  is a per-phase worker setting (`lux build` already passes
  `--max-workers` to steps): a decision for Rob.
- **Needs:** the production build server.
- **Size:** one build.

### PERF-3.4. Batched writes for the loaders

- **From:** performance-backlog.md §3.4, last paragraph ("can opt in one
  argument at a time once merge's numbers are in")
- **Kind:** measurement, then fix
- **Status:** not started. Merge uses it (`process/phases/merge.py:150`,
  `defer_commits(every=500, batch=25)`); export no longer writes a cache
  (#525), so only the loaders are left.
- **Approved:** no
- **Now:** `process/base/loader.py:1290` and `:1345`,
  `cache.defer_commits(every=1000)`: deferred, one statement a record.
- **To do:** time one large load (`lux load --source <one>`) as it is; pass
  `batch=25` at both sites; time it again. Batching is only safe where the
  writers' keys are disjoint (`PooledCache.defer_commits` docstring,
  `storage/cache/postgres.py:226-275`): check that a sliced load's workers
  write disjoint identifiers before turning it on for them. Keep it if the
  load is faster; `tests/test_batched_writes.py` already pins the batch
  semantics.
- **Needs:** a load on a machine with the dumps (databox_dev).
- **Size:** two lines and two timed loads.

### WS-M1. Count the warnings by pattern on the build server

- **From:** `docs/warning-survey-2026-12-15.md`, "Counting them on the build server"
- **Kind:** measurement
- **Status:** not started (the survey had only databox_dev's load runs: 34 runs, 1,595 warning lines; databox_dev has had full builds since 2026-12-16, so it can be run there now)
- **Approved:** n/a
- **Now:** WS-4 to WS-9 are ranked from reading the code, not from counts.
- **To do:** on a machine with build runs, in `<log_dir>`:
  ```
  cat build-*/reconcile/w*.log build-*/merge/w*.log build-*/export/w*.log 2>/dev/null \
    | grep -E " (WARNING|ERROR|CRITICAL) " \
    | sed -E 's/^[0-9:]+ +//; s/[0-9]+/N/g' | cut -c1-100 \
    | sort | uniq -c | sort -rn | head -60
  ```
  (stand-alone runs are `reconcile-*/w*.log` and so on). Take one build's directory, not all. Put the table in the PR that implements the first of WS-4..WS-9 and reorder them by count.
- **Needs:** databox_dev or the build server
- **Size:** 10 minutes

### TODO-3b. How long harvesting pmc, getty_museum and yuag from the start of their streams takes

- **From:** `docs/to-do.txt` A.3, second bullet
- **Kind:** measurement
- **Status:** not started. UNVERIFIED: no timing of a from-scratch harvest is recorded in `docs/`; on databox_dev the internal sources were loaded from exports already on disk, and their records name files "nobody downloads" (DEV-4).
- **Approved:** no
- **Now:** `docs/install.md:309-312`: "every other source is loaded from its own dump (below) or harvested (`lux harvest`, rebuild.md 1.4)", with no time given.
- **To do:** on databox_dev, into a throwaway datacache (a local override naming another table), run `lux harvest --source pmc` (then `getty_museum`, `yuag`) with an empty cache; record wall time and record counts from the run directory; add a line per source to `docs/install.md` section 4.
- **Needs:** databox_dev; the sources' activity streams reachable
- **Size:** hours of wall time, no code

### TODO-3c. The full ORCID download and split, and the wikimedia rsync, have never been run on a fresh machine

- **From:** `docs/to-do.txt` A.3, third bullet
- **Kind:** measurement
- **Status:** UNVERIFIED: the install log of 2026-12-14 recorded an orcid load and a wikimedia load on databox_dev (DEV-14, DEV-21), which implies both files were fetched there, but did not say whether by `lux download` (figshare + `OrcidLoader.split`; rsync from dumps.wikimedia.your.org) or copied.
- **Approved:** n/a
- **Now:** `sources/orcid/` downloader and `OrcidLoader.split` (PR #407), `process/network/rsync.py` (PR #409): unit-tested only.
- **To do:** on databox_dev read the run records: `ls <log_dir> | grep download`, then each `run.json` for `--source orcid` and `--source wikimedia`. If absent, run `lux download --source orcid` and `--source wikimedia` into a scratch `dumps_dir` and record time, size and any failure. Note the result in `docs/install.md` section 4.
- **Needs:** databox_dev (57 GB and the commons dump of disk)
- **Size:** a look; hours if it has to run

### AIA-O4. Is a full pull fast enough at millions of rows?

- **From:** ai-artifacts.md "Still open" 4.
- **Kind:** measurement
- **Status:** measured only at 79,791 rows (1.9 s, a local chai database).
- **To do:** time a full pull of the first task with millions of rows
  against chai's real Postgres; if it is too slow, the agreed fallback is a
  Parquet export to S3 (decided item 3).
- **Needs:** chai's database with a large task.
- **Size:** minutes.

### DEV-S4. The Postgres settings that need a restart on databox_dev

- **From:** devbox-install-2026-12-14.md "Still to do" item 4 (and the
  testinstall warning at 18:05).
- **Kind:** measurement (operations)
- **Status:** UNVERIFIED: the box cannot be asked from here. On 2026-12-15
  `lux testinstall` warned that `shared_preload_libraries` and
  `pg_stat_statements.*` were not as `lux pg-tune` recommends.
- **Approved:** n/a (optional, Rob)
- **To do:** `lux testinstall` on the box; if it still warns, `lux pg-tune
  --sql DIR` and run the three scripts with a restart (sudo).
- **Needs:** databox_dev, sudo.
- **Size:** minutes.

### ARTDOC-8. Unread files left in the build server's `data_dir`

- **From:** docs/artifacts.md, "The other files" table, last row ("delete, or archive outside `data_dir`", kept).
- **Kind:** cleanup, on the build server
- **Status:** UNVERIFIED: needs a look at the build server's `data_dir`; nothing in the repository can show it.
- **Approved:** no.
- **Now:** the table lists `all_aats.csv`, `all_ulans.csv`, `works-wiki-recon-old.csv`, `place-cycle-fixes.jsonl`, `results.jsonl.copy`, `populate-timestamps.txt` as read by no pipeline code; and the files other rows say are "no longer read" (`parenthetical_places.json`, `stupid_table.json`, `lib_okay_parts.json`, `macs.nt`, the `differentFrom/*.csv`, the `data_dir` copies of `yul-wiki-recon.csv` and `unidentified_people_ulan.csv`, `<source>_cycle_breaks.json`).
- **To do:** on each build machine, archive these outside `data_dir` (do not delete hand-made data without a backup: `lib_enhance_places.json` and `matches-llm.csv` are LLM runs that cannot be made again cheaply). `lux testinstall`'s "no old index files" check already covers the old LMDBs.
- **Needs:** the build servers; Rob.
- **Size:** small.

## Appendix: looked at and not proposed

Not work. The structure review and the duplication list each ended with a list of what was looked at and ruled out, "so they are not investigated again", and the assessment of 2026-12-25 cites the structure one. They are kept here in short so those citations resolve.

### STRUCT-NOTES. Looked at and not proposed (structure review, 2026-12-24)

- **`Config`**: the URI half (`make_qua`, `split_uri`, `canonicalize`,
  `fix_identifier`) could be a class, but it is called at about 75 places in
  29 modules, five in the protected phase files, and a delegating method
  left on `Config` would be a shim. "Not worth it now." (The assessment's
  architecture review takes this up again.)
- **`ArtifactCache`**: large but one subject. (Superseded: #703 split
  `Artifact` out of it.)
- **`PostgresIdMap`, `PooledCache`**: nothing structural beyond DUP-3.12.
- **`IdentityResolver.resolve_identity` and `apply_incremental`**, and its
  `*_path` attributes set twice: identify logic, left alone beyond B1 (Rob,
  2026-12-24).
- **Long mapper and merge methods** (`QleverMapper.transform`,
  `Cleaner.process_names`, `LcnafMapper.process_rwo`,
  `RecordMerger.merge_common`, `mapper_utils._make_datetime`,
  `WdMapper.guess_type`, `Collector.collect`): merge or export logic, or run
  on every record; splitting risks output for no change in behaviour. (The
  assessment's `structure.md` proposes several of these, with comparisons.)
- **`cli/_timing_view.py`, `web/api/timing.py`**: renderers of one
  `PhaseSummary`; no shared mutable state.
- **`log.py`**: a module API over process-wide handlers; a class would be a
  singleton.
- **`process/utils/mapper_utils.py`, `period_spans.py`, `xpath_ops.py`,
  `sources/wikimedia/wikitext.py`**: pure functions. `xpath_ops` passes
  `what` through eleven functions and could be a class; small gain, and
  record fixes depend on it.
- **`_task_manager.py`'s module functions**: worker entry points a spawned
  process must import by name.
- **Module functions in the configured sources**: few and local.
- **The other web areas**: thin, and functions by design.
- **`storage/postgres/pg_tune.py`**: already classes.
- Covered by the duplication list instead: `cli/counts.py`, `list.py`,
  `_targets.py`, `web/api/counts.py` (DUP-3.6, DUP-3.8); the task managers
  (DUP-3.11); the SPARQL functions (DUP-3.3).
- **Not read in full by that review** (so no claim): `cli/initialize.py`,
  `cli/interactive.py`, `cli/testinstall.py`, `web/app.py`,
  `process/sheets.py`, `artifacts/ai.py`, `artifacts/places.py`,
  `periods.py`, `languages.py`, and the insides of the mappers. The
  assessment of 2026-12-25 takes up most of these.

### DUP-NOTES. Looked at and not duplicated (duplication list, 2026-12-23)

An update's merge and reconcile (the same `merge_slice` and
`reconcile_slice` as a build); backup, restore and portable copies;
`ConnectionPool` (caches) and `shared_connection` (maps), two mechanisms
with the difference documented in both; downloader, transfers, acquirer;
`artifacts/stores/pairs.py` and `artifacts/pairs.py`, `artifacts/indexes.py`
and `storage/lmdb/index.py`, `artifacts/cache.py` and `storage/cache/`;
`sources/lux/final/mapper.py` and the QLever mapper; `fix_identifier`
overrides, the three Wikidata tables in `sources/wikidata/base.py`, the Yale
`ArchiveJsonLoader` subclasses, the thin downloader subclasses; run listing
and state, timing numbers, config display and writes; `cli/upload.py`
against `backup.py` / `restore.py`; `in_batches`; `Reidentifier._node_keys`
against `process_entity` (a deliberate mirror, commented) and
`reidentifier.py`'s inline `split("##qua")` (deliberate, measured). No
configuration key is read with two different defaults. Not read in full by
that list: `cli/initialize.py`, `testinstall.py`, `interactive.py`,
`web/app.py`, `web/security.py`, `process/collector.py`, `validator.py`,
`process/base/mapper.py`, `process/utils/period_spans.py`, `marc.py`,
`xpath_ops.py`, `storage/postgres/pg_tune.py`, and the insides of
`RecordMerger.merge_*`.
