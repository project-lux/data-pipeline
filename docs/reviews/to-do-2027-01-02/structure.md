# To do: structure

Refactors that improve the code's structure and architecture: duplication removed, code moved to the class whose job it is, new abstractions, base-class changes.

109 entries, most urgent first: Rob's "high priority", then the source's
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

### DUP-3.2. One HTTP client

- **Ids:** `DUP-3.2` (outstanding)
- **Status:** Approved by Rob (2027-01-02): port `origin/network-clients` (#641, #642, which were merged only into stacked base branches and never reached main) onto main as one PR. In progress on branch `network-http-client`. Approved to be done with it (Rob, 2026-12-25, in the assessment): SEC14, SEC18, SEC19 and SEC20 together in PR 2; BUG38 (waits with VIAF); SEC38's fetcher sites. SEC48 goes after it. SEC6 (before it) is merged (#706).
- **Priority:** unset (SEC38, whose fetcher sites land here, is approved as high priority)
- **Source says it needs:** Rob's answer on landing the branch. **Fable writes** (the base `Fetcher` is split into hooks five sources' fallbacks must fit). Fetch and harvest only: no build output changes, but a live fetch of each configured source's URL should be tried on a build server.

- **From:** `docs/duplication-2026-12-23.md` 3.2 ("[checked]"). Many
  assessment items name this as "dup 3.2" or "duplication 3.2".
- **Kind:** move (with behaviour changes that are the point: timeouts, a
  User-Agent)
- **Status on 2026-12-25:** not on main. **Written once and never landed:** PRs #641 and
  #642 were merged into stacked base branches on 2026-12-23 and never
  reached `main`. The work is on `origin/network-clients` (commits
  `f2234244` "One HTTP client and one SPARQL client, in process/network/"
  and `b93d2e8d` "Fetchers and the feed walk ask through HttpClient"; base
  `414bdbd4`, the transfers move, which is on main as #640). Rob was asked
  whether to land them; no answer recorded. Since then `main` moved under
  them (`sources/wikidata/api.py` is now `process/network/wikidata.py`; the
  Wikidata uploader and harvester changed in #672-#679), so the branch
  needs porting, not a rebase.
- **Now:** no `HttpClient` at HEAD. Direct `requests` use:
  - `process/base/fetcher.py:22-23` (a `requests.Session`, `timeout = 5`
    `:18`, no User-Agent, no retry), `:64` `self.session.get(url,
    allow_redirects=..., timeout=self.timeout)` in a bare `except:`;
  - `process/base/harvester.py:250-251` (session, no timeout, no
    User-Agent), `:275` (`fetch_json`: errors become `{}`), `:304`, `:355`
    (`fetch_pmh`);
  - `sources/japan/harvester.py:40-46` (sets `USER_AGENT`, timeout `(10,
    120)`);
  - `process/network/wikidata.py:67` `WikidataApi` (session, User-Agent,
    per-minute pace, Retry-After, doubling backoff; `ask` `:85`, `post`
    `:152`, timeout 60);
  - `process/base/downloader.py:188` (`fetch_webpage`) and
    `process/network/http.py:142, 177` (`HttpTransfer`);
  - bare `requests.get` with no timeout or User-Agent:
    `sources/dnb/fetcher.py:29`, `sources/bnf/fetcher.py:73` (and `:20, 33,
    87` with headers and timeout but outside the session),
    `sources/fast/mapper.py:37` (`get_wikidata_qid`, moved there by #748),
    `sources/artic/mapper.py:128`; session calls with no timeout:
    `sources/getty/fetcher.py:40`, `sources/oclc/fetcher.py:17`;
  - `cli/initialize.py:650` (schema fetch; has a timeout and `USER_AGENT`);
  - `artifacts/base.py:193, 230, 233` and `storage/qlever/base.py:83`
    (SPARQL: DUP-3.3);
  - `process/utils/xpath_ops.py:266` (a module's `__main__` demonstration).
  `USER_AGENT` is at `process/base/downloader.py:93`, imported by
  `artifacts/base.py:40`, `cli/initialize.py:103`,
  `sources/japan/harvester.py:11`, `process/network/wikidata.py:20`.
  The base `Fetcher.fetch` request/status/networkmap block
  (`fetcher.py:38-87`) is rewritten in `sources/oclc/fetcher.py:9-70`,
  `sources/bnf/fetcher.py:11-55, 59-118`, and as fallbacks in
  `sources/getty/fetcher.py:20-52` and `sources/dnb/fetcher.py:15-42`.
  `sources/lc/fetcher.py:64-92` has three `post_process` bodies that differ
  only in a path segment (`subjects`, `names`, `demographicTerms`). The
  Who's On First chunk-of-3 URL is built twice
  (`sources/wof/fetcher.py:36-51`, `sources/wikidata/base.py:148-158`).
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
     the assessment of 2026-12-25: SEC18 (redirects within the same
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
- **Size:** M to L; about 150 lines saved; three PRs.

- **Since 2026-12-25:** #706 (SEC6) gave the harvester per-type timeouts, retries and the same-site check (`process/base/harvester.py` `site_of`, `timeout`); #715 (SEC22) capped Retry-After in `WikidataApi`; #748 moved `get_wikidata_qid` to `sources/fast/mapper.py:37` (still a bare `requests.get`). The harvester lines in "Now" are therefore partly out of date: re-read them. Still no `HttpClient` on main.

### P4. `RecordMerger`: the nine "by id" copies and the five dimension copies

- **Ids:** `P4`, `P4a`, `P4b` (assessment structure)
- **Status:** Awaiting Rob's decision: approve the extraction with every guard variant kept (collapsing the variants is BUG54, a later separate fix). Recommended: yes.
- **Priority:** 1
- **Source says it needs:** After P0 (P0b working: two runs of `main` identical); P4b after P4a.

**On main (checked 2027-01-02).** BUG22 is fixed (PR #741): `alternateType["_label"]` is now "Alternate Name", so P4a's "do not touch" note about it no longer applies. `RecordMerger.__init__` still sets the aliases (`self.merge_event = self.merge_activity`, `:422`).

**Now.** `process/merger.py`. The block "append `merge[prop]`'s members that
`rec[prop]` does not have, by id" is written nine times. The copies differ in
how the existing ids are read and in what a new member must have:

| Where | Properties | Existing ids | Self added | A new member is taken when | Other |
|---|---|---|---|---|---|
| `merge_type` `:496-504` | `broader` | `x.get("id")` `if x` | yes | `i.get("id")` is truthy | |
| `merge_place` `:621-629` | `part_of`, `approximated_by` | `x.get("id")` `if x` | yes | `"id" in i and i["id"]` | |
| `merge_actor` `:651-658` | `residence` | `x.get("id")` `if x` | no | `i.get("id")` is truthy | |
| `merge_humanmadeobject` `:711-721` | eight | `x["id"]` `if "id" in x` | no | `"id" in i` | `try/except: continue` round the id set |
| `merge_linguisticobject` `:770-777` | six | `x["id"]` `if "id" in x` | no | `"id" in i` | |
| `merge_set` `:822-829` | `about` | `x["id"]` (raises) | no | always (`i["id"]` raises) | |
| `merge_visualitem` `:872-879` | six | `x.get("id")` `if x` | no | `"id" in i and i["id"]` | |
| `merge_activity` `:1029-1054` | five | `x["id"]` `if "id" in x`, plus the ids in `rec["part"]` | no | `"id" in i` | creates `rec[prop]` |
| `merge_common` `:1310-1316` | `classified_as`, `equivalent`, `member_of` | `x["id"]` `if "id" in x` | no | `"id" in i` | |

(`"id" in i` on a member that is a string is a substring test, and
`i.get` on one raises: the variants are not interchangeable on bad data.)

The dimension block is written five times: `merge_humanmadeobject`
`:736-755` (compares only when both have `unit`, `try/except` that treats an
error as "found", no creation of `rec["dimension"]`), and identically at
`:797-814`, `:840-857`, `:888-905`, `:914-931` (unguarded, creates the
list), each with the same comment about a bug fixed long ago.

`merge_common` (`:1075-1342`) is: the type guard (`:1076-1101`); copy the
keys `rec` lacks (`:1105-1113`); three name-type dicts built per call
(`:1119-1154`); names and identifiers (`:1156-1248`); notes (`:1262-1290`);
`subject_of` (`:1292-1308`); the by-id properties; `representation`
(`:1318-1334`); the dispatch to `merge_<type>` (`:1339-1342`).
(`alternateType["_label"]` was `"Sort Name"`: BUG22, fixed in #741.)
The class-dependent aliases (`merge_event = merge_activity`, ...) are set as
instance attributes in `__init__` (`:422-433`).

**Problem.** A fix to one copy is a change to one property of one class;
the other eight stay. Nobody can say which guard is intended. The method
that every cluster member passes through is 268 lines with eleven levels of
nesting.

**Proposed.** On `RecordMerger`, same module. Two PRs.

- **P4a.** `_merge_dimensions(self, rec, merge, guarded=False)`: the four
  identical copies call it plain, `merge_humanmadeobject` with
  `guarded=True` (its `unit` test, its `try/except`, and no creation of the
  list). And `merge_common`'s sections as methods called in today's order:
  `_merge_names(rec, merge, msource)` (`:1156-1248`, with
  `_name_types()` returning the three dicts), `_merge_notes` (`:1262-1290`),
  `_merge_subject_of` (`:1292-1308`), `_merge_representation`
  (`:1318-1334`). The three dicts are built **per call, as now**: they are
  appended into records (`main["classified_as"].append(primaryType)`,
  `:1218`), so a dict shared between records could be changed through one
  record and read in another. They also read `self.globals`, so they cannot
  be class attributes. The aliases move from `__init__` to class level
  (`merge_event = merge_activity` after the methods): `getattr(self,
  f"merge_{t}")` finds either.
- **P4b.** `_merge_by_id(self, rec, merge, prop, *, existing="get",
  accept="present", include_self=False, swallow=False, create=False,
  extra_ids=())`, with `existing` one of `"get"` (`x.get("id")` `if x`),
  `"in"` (`x["id"]` `if "id" in x`), `"raw"` (`x["id"]`) and `accept` one of
  `"truthy_get"`, `"present_truthy"`, `"present"`, `"raw"`: exactly the
  table above. Each of the nine sites calls it with its own row. The
  docstring carries the table. Nothing is collapsed.

**Benefit.** `merger.py` loses about 170 lines; the differences between the
copies are one table instead of nine places; `merge_common` reads as a list
of what it merges. A later decision to use one guard everywhere is then a
change to the arguments at nine call sites, measured by P0.

**Risk: H.** Merge output for every record. Byte-identical by construction
if every row of the table is kept; proved by P0a's cases for each row and
P0b on databox_dev.

**Decision.** Approve the extraction with the variants kept. Collapsing the
variants to one is **not** part of this item: it changes behaviour on
records with members that have no id, and belongs in the bugs section after
P0b has counted how many records each variant decides differently.

#### Task P4a. `RecordMerger`: `_merge_dimensions` and `merge_common`'s sections

**After.** P0b working (two `main` runs identical).

**Files and symbols.** `process/merger.py`: `RecordMerger.__init__` (the
aliases), `merge_humanmadeobject`, `merge_linguisticobject`, `merge_set`,
`merge_visualitem`, `merge_digitalobject` (their dimension blocks),
`merge_common`.

**Confirm first.** `grep -n 'if "dimension" in merge' lux_pipeline/process/
merger.py`: five. `diff` the four blocks after the first against each other
(they must be the same text); read the first against them (it must differ
only as the review says). `grep -n "primaryType\|sortType\|alternateType"`:
where each dict is appended into a record.

**Steps.**
1. P0a's cases for these blocks exist and pass.
2. `_merge_dimensions(self, rec, merge, guarded=False)`; the five sites
   call it. The stale comment is kept once, in the method.
3. `_name_types(self)` returning `(primaryType, sortType, alternateType)`,
   **new dicts on every call**; `_merge_names`, `_merge_notes`,
   `_merge_subject_of`, `_merge_representation`, each beginning with the
   `if "<prop>" in merge and ... not in skip` test it has now.
   `merge_common` keeps the guard, the key copy, the by-id loop and the
   dispatch. The long comment about sets moves with `_merge_notes`.
4. The aliases become class-level assignments below the methods.

**Must stay identical.** Every merged record. Unit: P0a, `tests/
test_merge_common_dedup.py`, `test_merge_person.py`, `test_merge_batch.py`,
`test_determinism_fixes.py`. databox_dev: `mergecmp.py`, zero differing
files.

**Docs.** `docs/modules.md`: add "`process/merger.py`" (the three classes;
that `_name_types` must build new dicts; that the guards differ on purpose
of this PR, not by design).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

#### Task P4b. `RecordMerger._merge_by_id`

**After.** P4a merged.

**Files and symbols.** `process/merger.py`: the nine sites in the review's
table.

**Confirm first.** Re-derive the table from the code: for each site, how
`ids` is built, whether `rec["id"]` is added, the acceptance test, whether
there is a `try`, whether `rec[prop]` may be created. If any row differs
from the review's table, the code wins: correct the table in the PR and say
so.

**Steps.**
1. P0a has a case for each row (step 3 of P0a); add any that are missing,
   on `main`.
2. `_merge_by_id` with the parameters in the review; its docstring holds
   the table. Each site becomes one call inside its existing `for rp in
   ...` and `if rp in merge and not rp in skip`.
3. `merge_activity`'s site passes `extra_ids` (the ids gathered from
   `rec["part"]`) and `create=True`.

**Must stay identical.** As P4a. In particular the cases where a variant
raises: the same exception from the same input.

**Docs.** The "`process/merger.py`" section: the table, or a pointer to
the docstring.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

### M1. `Cleaner` opens its files on first use

- **Ids:** `M1` (assessment structure)
- **Status:** Awaiting Rob's decision: lazy open of `yuid_personname.lmdb` as well as `metatypes.json`, or `metatypes.json` only. Recommended: both.
- **Priority:** 1
- **Source says it needs:** Nothing. One PR with M37 if both are approved.

**Now.** `sources/lux/final/mapper.py:18-48`: `Cleaner.__init__` reads
`<data_dir>/metatypes.json` (`:33-38`) and opens
`<indexes_dir>/yuid_personname.lmdb` (`:42-48`). The Cleaner is the
`merged` record's `mapperClass`, so `Config.instantiate_all`
(`config.py:784-790`) builds it, and opens both, in every process that
instantiates the configuration. CLAUDE.md: "A component's `__init__` opens
no files: `instantiate_all` runs them all." `metatypes` is read in
`check_for_metatypes` (`:683, 688`), `llm_person_names` in `process_names`
(`:258`). `self.llm_label_person_names` (`:270`) is never set
(CP-1 in the outstanding list, still open; BUG37, on which Rob decided 2026-12-26: no change, the AI layer is wired in here later): a bare `except` hides the
`AttributeError`.

**Problem.** A rule broken in the build path: `lux counts`, a reconcile
worker and a web request each open an LMDB they never read.

**Proposed.** Two lazy attributes on `Cleaner`, in the pattern `apply_rules`
uses for `_rule_set`: `metatypes` (the JSON, `{}` when the file is missing)
and `llm_person_names` (the LMDB, or None). `__init__` keeps the idmap and
the `Reidentifier` (they are what `use_idmap` swaps; the connection is the
store's). The file is read when the first record that needs it is cleaned.

**Benefit.** The rule holds; processes that never clean a record open
nothing.

**Risk: L.** Merge. Identical: the same data, read later. A worker forked
after the first use would share the LMDB handle; today each process opens
its own in `__init__`. The merge workers are spawned and instantiate their
own configuration, so first use is in the worker; the task confirms this.

**Decision.** None for the move. `llm_label_person_names` is BUG37 in the
bugs section (Rob, 2026-12-26: no change), which recommended leaving it (Rob said on 2026-12-22 to leave
`yuid_personname` and its loader alone). M1 follows that: the branch is not
touched, and the lazy attribute changes when the LMDB is opened, not what
is read from it. If Rob does not want even that near `yuid_personname`,
M1 moves only `metatypes.json`.

#### Task M1. `Cleaner` opens its files on first use

**After.** None. Rob's answer (both files, or `metatypes.json` only).

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.__init__`,
`check_for_metatypes`, `process_names` (the one read of
`self.llm_person_names`). `process/base/mapper.py`: how `apply_rules`
holds `_rule_set` (the pattern to follow). `tests/test_final_images.py`
(builds the Cleaner with `object.__new__`).

**Confirm first.** `grep -n "self\.metatypes\b\|llm_person_names"
lux_pipeline/sources/lux/final/mapper.py`: the reads. `grep -rn
"\.metatypes\b\|llm_person_names" lux_pipeline tests | grep -v
final/mapper.py`: anything outside that sets or reads them (a test that
assigns `cleaner.metatypes = {...}` must keep working: use a property with
a setter, or a plain attribute filled by a `_load` on first read). Read
how the merge workers get their `Config` (`process/tasks/merge_task.py`,
`_task_manager.py`): confirm each worker instantiates its own after it
starts.

**Steps.**
1. A test: a Cleaner over `make_configs(tmp_path, instantiate=True)` with
   neither file present constructs, and opens nothing (patch `open` and
   `JsonLmdb.open` to record calls); with a `metatypes.json` present, the
   first `check_for_metatypes` reads it once and the second does not.
2. `metatypes` and `llm_person_names` as lazy attributes. Missing files
   give `{}` and None as now. The branch at `:268-272` is not touched
   (BUG37).

**Must stay identical.** Every merged record. Unit: step 1, P0a when it
exists. databox_dev: `mergecmp.py` when it exists; until then, say so in
the PR.

**Docs.** `docs/modules.md`: add "`sources/lux/final/mapper.py`" (what the
Cleaner reads and when).

**Not verifiable locally.** `mergecmp.py`; that no process other than a
merge worker opens the LMDB (`lsof` on a `lux counts` run).

**Size.** 2 hours.

**Not verified (source).** That the merge workers first use the Cleaner after they are spawned (the task confirms).

### M6. `LcnafMapper.process_rwo` as methods

- **Ids:** `M6`, `M6a`, `M6b` (assessment structure)
- **Status:** Awaiting Rob's decision: `_label_text` inside the LC mapper (Rob dropped a cross-source SKOS label helper on 2026-12-23, DUP-4.3: this one is inside one method of one mapper, only where the code is the same): approve or leave the labels alone. The other question (wait for BUG9) is settled: BUG9 merged. Recommended: yes.
- **Priority:** 1
- **Source says it needs:** BUG9 merged (PR #733, 2027-01-02): met. M6b after M6a.

**On main (checked 2027-01-02).** BUG9 (PR #733) set `lbl` and `dpid` to `""` at the top of the deathPlace block and `bpid` at the top of the birthPlace block. The two place blocks are now the same code, and a string-valued place no longer raises `UnboundLocalError` (so the Risk's "string-valued place, which today raises" no longer holds: `_place_of` keeps the post-BUG9 behaviour).

**Now.** `sources/lc/mapper.py:575-940`, 362 lines, eleven sections that
write to `top` and share locals. Read at `:614-750`:

- the date-literal unwrap (list -> first; dict -> `rdfs:label` (list ->
  first, dict -> `@value`) or `@value`; then strip `"(edtf) "`) is written
  for the birth date (`:614-630`), the death date (`:682-698`), the
  establish date (`:901-917`) and the terminate date (`:919-935`);
- the place block is written twice (`:635-680`, `:704-750`). The death copy
  has no `else: lbl = ""` (the birth copy has it at `:648-649`). So with no
  label on the death place, `lbl` is **whatever the birth place block left
  in it** (the birth place's label is then reconciled as the death place),
  or a `NameError` when there was no birth place. This is BUG9
  in the bugs section, which has both effects;
- in both copies `bpid` / `dpid` is bound only when the value is a dict
  (`:639-640`, `:710-711`), so a string place raises `UnboundLocalError` at
  `:659` / `:728` and the acquirer drops the record;
- `birth` / `death` are bound only when the date parsed, and used when
  `top` already has the event (`:677-680`).

`LcMapper.transform` (`:165-177`) returns the raw root node, not a record:
both subclasses call it for that. It also sets `self.acquirer` lazily
(`:166-167`), which the base's `get_reference` already does.

**Problem.** The largest build-path mapper method. Locals leak between its
sections and change records. Four copies of one unwrap and two of a 44-line
block have already drifted.

**Proposed.** On `LcnafMapper`, two PRs, **after BUG9 (the bugs section's fix of A7) has
merged** (it has: #733) (so the two place blocks are the same code when they are joined;
joining them first would either fix BUG9 silently or need a parameter that
reproduces a leak).

- **M6a.** `_date_text(self, rwo, prop)` for the four date unwraps;
  `_place_of(self, rwo, prop, top, event_prop, event_cls, failure_text)`
  for the two place blocks (the two events differ in wording and in a
  `text=` field, `:669-671` against `:741-744`: both kept through the
  argument); `LcMapper.transform` renamed `_root(self, record, rectype)`
  and its lazy acquirer deleted.
- **M6b.** `process_rwo`'s remaining sections as `_gender`, `_activities`
  (which owns `act`), `_occupations`, `_affiliations`, `_corporate_dates`;
  `process_rwo` becomes the list of calls. `LcshMapper.transform`
  (`:367-470`): `_broader` and `_components`. The label unwrap with the
  qualifier strip, at `:644-657`, `:715-725`, `:763-774`, `:810-821` and
  `:873-883` (the last with `lbl["@value"]` where the others use `.get`),
  gets `_label_text(node)` only
  where the guards are the same; a site with a different guard keeps its
  own lines.

**Benefit.** No local survives from one section to the next, so the class
of bug BUG9 belongs to cannot recur.

**Risk: M.** Mapping of lcnaf, lcsh, lcdgt. Identical by `mapcmp2.py`
**after BUG9**, except: a string-valued place, which today raises, would map
if `_place_of` binds the id first. The task keeps the raise (binds nothing
for a string) and reports the count for the bugs section. The comparison
must run with the same lcnaf and lcsh reconcile indexes and the same network
setting both times (`:64-65, 100`; `:669-670, 739-740` reach other
sources).

**Decision.** (1) That M6 waits on BUG9 (recommended), or goes first with the
leak reproduced by a parameter. (2) Rob dropped a cross-source SKOS label
helper on 2026-12-23 (DUP-4.3, "not the same code"); `_label_text` here is
inside one method of one mapper, only where the code is the same. Approve or
leave the labels alone.

#### Task M6a. LC: `_date_text`, `_place_of`, `_root`

**After.** BUG9 merged. Rob's answer to M6.

**Files and symbols.** `sources/lc/mapper.py`: `LcMapper.transform`,
`LcshMapper.transform` and `LcnafMapper.transform` (its two callers),
`LcnafMapper.process_rwo` (the birth, death, establish and terminate date
blocks; the two place blocks). `tests/test_lc_graph_root.py`,
`test_lc_equivalents.py`.

**Confirm first.** After BUG9: `diff` the two place blocks with
`birth`/`death`, `bpid`/`dpid`, the property names and the event call
normalised; the remaining differences must be only the event's text and
fields. `diff` the four date blocks the same way. If anything else
differs, report it and keep that site out of the helper.

**Steps.**
1. Tests on `main`: `_date_text`'s shapes (str; list of str; dict with
   `rdfs:label` str, list, dict; dict with `@value`; `(edtf)` prefix) as
   whole-record fixtures through `transform`; the place block with a dict
   with `@id`, a blank node with a label, a label with a parenthetical, a
   string (assert today's result, a raise included).
2. `_date_text`, `_place_of` on `LcnafMapper`. `_place_of` must leave a
   string-valued place behaving as it does after BUG9.
3. `LcMapper.transform` -> `_root`; delete its lazy `self.acquirer`
   (confirm `get_reference` sets it: `process/base/mapper.py`).

**Must stay identical.** The comparison: lcnaf, lcsh, lcdgt, against a
tree with BUG9.

**Docs.** None (no section for `sources/lc/`; add one only if the PR
changes what a reader must know).

**Not verifiable locally.** The comparison.

**Size.** 1 day.

#### Task M6b. LC: `process_rwo`'s sections; `LcshMapper.transform`

**After.** M6a merged.

**Files and symbols.** `sources/lc/mapper.py`: `process_rwo`,
`LcshMapper.transform`.

**Confirm first.** For each section of `process_rwo`, the locals it reads
that an earlier section set (expected: `act`, set by field-of-activity and
read by the activity dates; `birth` / `death` inside M6a's helper). Any
other is a leak: report it, and reproduce it by passing the value.

**Steps.** `_gender`, `_activities` (field of activity and activity
dates), `_occupations`, `_affiliations`, `_corporate_dates`;
`_label_text(node)` only at label sites whose code is the same after
normalising names (the `["@value"]` site keeps its own line);
`LcshMapper._broader`, `_components`.

**Must stay identical.** As M6a.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

### P3. `Collector.collect` as methods

- **Ids:** `P3` (assessment structure); shares `SEC43a` (assessment security, done)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not). The pre-canonical `done` check is noted for Rob (recommended: leave it); the skipped `done.append` is BUG53 (recommended "don't" until SEC43b's crawl measurement has counted repeats).
- **Priority:** 2
- **Source says it needs:** After P2.

**On main (checked 2027-01-02).** Part done: `done` is a set since SEC43a (PR #744, merged 2027-01-02), which also added `tests/test_collector.py` and removed the collector's bare `except:` (SEC38). What is left is the method extraction and `base` as a set.

**Now.** `process/collector.py:111-281`, 171 lines, nested eleven deep. One
`while equiv:` loop that: skips a done uri (`:152`); splits and canonicalises
it (`:157-170`); acquires the record (`:172`); asks `should_process_record`
(`:177-187`); adds it to `rec["equivalent"]` and `equiv_recs` (`:190-199`);
then walks the fetched record's own equivalents (`:202-278`): counts
prefixes, canonicalises, checks the different-from pairs, applies
`external_uri_rewrites` and `other_external_matches`, the `uniquePerRecord`
option, and writes `debug_graph`. `done` and `base` are lists used only for
membership (`uri in done`, `eqid in base`). `Collector` has no test of its
own.

Two behaviours a reader would not expect, both kept:

- the `done` test at `:152` is on the uri as popped, and the append at
  `:279` is of the canonical form, so a non-canonical alias of a done uri is
  acquired again (`should_process_record` then decides);
- the `continue`s at `:182`, `:187` and `:194` skip the
  `done.append(uri)` at the bottom, so a record that failed the check is not
  marked done.

**Problem.** The crawl that decides which external records join a cluster
cannot be read in one sitting, and has no test.

**Proposed.** On `Collector`, bodies moved verbatim:

- `_canonical(self, uri, base, done)` (`:157-170`): returns `(source,
  identifier, uri)` or None (after the `done.append` the None path does);
- `_keep(self, rec, cls, lbl, xrec, equiv_recs)` (`:190-199`): returns False
  for the record with no id;
- `_follow(self, xrec, equiv, equiv_recs, done, base)` (`:202-278`), with
  `_rewritten(self, eqid, currids)` for the unknown-source branch and
  `_unique_per_record(self, known, currids)` for the known one;
- `collect` keeps the loop, its three `continue`s and the final append.

`base` becomes a set (membership only; its order is never read); `done`
is one already (SEC43a, #744).
`equiv` stays a list: `pop(0)` order is the crawl order.

**Benefit.** Each decision of the crawl has a name and a test.

**Risk: M.** Reconcile. Output identical: the equivalents each record ends
with and the order they are added in.

**Decision.** None for the move. The pre-canonical `done` check is noted for
Rob (it costs repeat acquires; recommended: leave it). The second kept
behaviour, the skipped `done.append`, is BUG53 in the bugs section
(recommended "don't" until measured). SEC43a (#744) has already made `done`
a set and added `tests/test_collector.py`: this item changes `base` only.

#### Task P3. `Collector.collect` as methods

**After.** P2 merged.

**Files and symbols.** `process/collector.py`: `collect`. New:
`tests/test_collector.py`.

**Confirm first.** Read `collect` whole. Check: `done` and `base` are used
only with `in`, `not in` and `append` (`grep -n "done\b\|base\b"` within
the method); `equiv` is popped from the front and appended to.

**Steps.**
1. `tests/test_collector.py` (added by SEC43a, #744) extended first, on `main`: a `Collector` over
   `make_configs(...)` with each source's `acquirer` replaced by a stub
   returning canned records, and a stub global reconciler for `"diffs"`.
   Cases: a -> b -> c chain; an equivalent that is different-from one
   already held; a URI no source splits, in `base` and not in `base`; a
   non-canonical alias of a done URI (assert the stub is asked twice: that
   is today's behaviour); `should_process_record` False (assert the URI is
   not added and is acquired again if met again); a prefix with more than
   two equivalents (all ignored); `external_uri_rewrites`;
   `other_external_matches`; an http/https twin; `uniquePerRecord`;
   `debug=True` (assert `debug_graph`). Assert `rec["equivalent"]` in
   order, and the order of `acquire` calls.
2. Extract `_canonical`, `_keep`, `_follow`, `_rewritten`,
   `_unique_per_record` as the review describes; `base` to a set (`done`
   is one already).
3. The same tests pass unchanged.

**Must stay identical.** The equivalents each record gets, their order,
and the order records are acquired in. Unit: step 1. databox_dev: the
reconcile assertions comparison.

**Docs.** `docs/modules.md`: add "`process/collector.py`" (what `collect`
does; the two kept behaviours the review lists).

**Not verifiable locally.** The reconcile comparison.

**Size.** 1 day.

### P5. `merge_activity`: the timespan choice

- **Ids:** `P5` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not) (the BC asymmetry it was to expose was fixed first, with Rob's agreement: BUG25, question 42).
- **Priority:** 2
- **Source says it needs:** After P0 and P4b (source order).

**On main (checked 2027-01-02).** Part done: BUG25 (PR #743) was fixed
first, with Rob's agreement (question 42, "BUG25 before P5"). It replaced
the two differing parses with `RecordMerger._timespan_width(begin, end)`
(`:938`, seconds as a number, BC measured on both sides through
`_signed_seconds`) and `UNMEASURED_WIDTH` (`:936`, the old
`timedelta(100000)`), and the dead `rb_bc` / `re_bc` flags went with the
old code. So `_span_length` and the `strip_bc` argument below are no longer
wanted. What is left: the choice as a method, and the `re` local.

**Now.** `process/merger.py:973-1026`, inside `merge_activity` (`:969`).
Both timespans are read (`:977-986`); an end of `01-01` a year after a
`01-01` begin is rewritten to the last second of the year before
(`:988-1000`); an "estimated" or "possibly" `rec` timespan loses outright
(`:1001-1009`); otherwise each side's width is taken with
`_timespan_width` and the shorter wins (`:1010-1026`). In that last part:

- `re` is a local name (`:984`) in a module that imports `re`;
- a missing date gives `rec` a warning and `UNMEASURED_WIDTH`
  (`:1017-1019`), an unmeasurable one `UNMEASURED_WIDTH` (`:1014-1016`),
  and `merge` None;
- `if mdelta and mdelta < rdelta` (`:1026`): a `merge` timespan of zero
  width is falsy and never wins.

**Problem.** Fifty lines inline in the method that merges every event.

**Proposed.** `_pick_timespan(self, rec, merge)`: `:973-1026`, keeping the
warning for `rec`'s missing dates, `UNMEASURED_WIDTH` for `rec` (with `is
None`, as now) and the `if mdelta and` test. The locals are renamed (`r_end`
for `re`).

**Benefit.** `merge_activity` reads as its parts; the timespan choice can be
tested alone.

**Risk: H.** Merge. Identical. P0a cases: AD/AD, BC `rec` and AD `merge`,
AD `rec` and BC `merge`, a zero-length `merge` span, an unparseable date on
each side, the `01-01` rewrite, "estimated".

**Decision.** None for the move.

#### Task P5. `merge_activity`: the timespan choice

**After.** P4b merged.

**Files and symbols.** `process/merger.py`: `merge_activity`, the block
under `if "timespan" in merge and not "timespan" in skip`.

**Confirm first.** Read the block against `_timespan_width` as BUG25 (#743)
left it.

**Steps.**
1. P0a's seven timespan cases exist and pass on `main`.
2. `_pick_timespan(self, rec, merge)`. The warning for `rec`'s missing
   dates stays. The test `if mdelta and mdelta < rdelta` stays as written.
3. Rename the local `re`.

**Must stay identical.** Which timespan each merged event has. Unit: P0a.
databox_dev: `mergecmp.py`.

**Docs.** The "`process/merger.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Two hours.

### P7. `Reidentifier.process_entity` as methods

- **Ids:** `P7` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 2
- **Source says it needs:** After P0b working and P1 merged.

**Now.** `process/reidentifier.py:194-348`, 155 lines: the early returns
(`:201-225`); the equivalents looked up (`:227-241`); the record's own YUID
or the fallback, with the two events (`:243-300`); for a top node, the
cluster's members read, capped and compared (`:302-336`); for a nested
node, the external reference kept (`:337-346`). `_node_keys` (`:79-108`)
derives the same keys for the prefetch and says "MUST stay in step with
process_entity"; `batch_misses` counts when it has not.

**Problem.** The method that rewrites every id of every merged record is 155
lines with five jobs, and its twin walk is kept in step by a comment.

**Proposed.** On `Reidentifier`: `_yuid_for(self, recid, qrecid, equivs,
qcls)` returning the YUID or None (`:227-300`, events included);
`_top_equivalents(self, record, uu, recid, equivs)` (`:302-336`);
`_embedded_reference(self, record, recid, uu)` (`:337-346`); and
`_class_of(self, node, qcls, top)` for the one derivation `_node_keys`
(`:94-97`) and `process_entity` (`:210-213`) both write. The long comments
move with their code.

**Benefit.** The two walks share the line that most needs to stay in step.

**Risk: H.** Merge, every id of every record. Identical; `batch_misses`
must stay 0 over P0b's run (it is the existing guard that the walks agree).

**Decision.** None.

#### Task P7. `Reidentifier.process_entity` as methods

**After.** P0b working; P1 merged.

**Files and symbols.** `process/reidentifier.py`: `process_entity`,
`_node_keys`.

**Confirm first.** Read both. Mark where `process_entity` returns early and
check `_node_keys`'s docstring against it.

**Steps.**
1. P0a's reidentifier cases pass on `main`; `tests/
   test_reidentifier_batching.py` asserts `batch_misses == 0` for a record
   (add the assertion if it is not there).
2. `_class_of(self, node, qcls, top)` (the three lines both walks write),
   called by both.
3. `_yuid_for`, `_top_equivalents`, `_embedded_reference` as the review
   describes; comments move with their code; events keep their text and
   fields.

**Must stay identical.** Every id and `equivalent` in every merged record;
the events raised; `batch_misses` 0. Unit: `tests/test_reidentifier_*.py`,
`test_cluster_key_discipline.py`, P0a. databox_dev: `mergecmp.py`, and its
`summary.json` shows `batch_misses` 0 and the same event counts.

**Docs.** `docs/modules.md`: add "`process/reidentifier.py`" (the
prefetch and why the two walks must agree).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 day.

### P8. `IdentifyFiles`: the resolver's temporary files

- **Ids:** `P8` (assessment structure)
- **Status:** Awaiting Rob's decision: touch `IdentityResolver` beyond B1 (#699), which Rob had left "alone beyond B1" on 2026-12-24 (an attribute rename, not logic). Recommended: yes, checked with `day8.sh`.
- **Priority:** 2
- **Source says it needs:** Nothing (B1, #699, is merged).

**Now.** `process/identity_resolver.py` at `origin/main`:
`IdentityResolver.__init__` sets 24 attributes to bare file names
(`:323-346`, `self.sorted_path = "assertions.sorted"` ...), which are not
paths anything could open; `resolve_identity` sets 23 of them again under
its temporary directory (`:1243-1265`); `apply_incremental` sets four
(`:1474-1477`). `clusters_sorted_path` (`:329`) is set and read nowhere.
(S7's stale docstring is fixed on main: the module names `AssertionLog`.)

**Problem.** The same list twice, and a constructor that sets paths it
cannot know. A new step's file has to be added in two places or it is
written to the current directory.

**Proposed.** `IdentifyFiles(directory)` in `identity_resolver.py`: one
attribute per file, each the name joined to the directory (`self.sorted =
join(directory, "assertions.sorted")`, ...): the list that is in
`IdentityResolver.__init__` today, once. `resolve_identity` and `apply_incremental` build one
(`self.tmp = IdentifyFiles(td)`) where they now assign; every
`self.<x>_path` in the module becomes `self.tmp.<x>`; `__init__` sets
`self.tmp = None`. `temp_work_dir_path` stays (tests and `keep_temp` read
it). No relation to `WorkFiles`: that is the directory the phases share,
this is one run's scratch.

**Benefit.** One list. A use before `resolve_identity` fails on `None`
instead of writing `edges.tsv` in the working directory.

**Risk: M.** Identify and the update's identify. File names and contents
identical. Checked by the identify tests and `day8.sh`.

**Decision.** Rob left identify "alone beyond B1" (#699) on 2026-12-24; this is a
rename of attributes, not logic. Approve or leave.

#### Task P8. `IdentifyFiles`

**After.** None (B1, #699, is merged). Rob's answer to P8.

**Files and symbols.** `process/identity_resolver.py` at current `main`:
`IdentityResolver.__init__` (the `*_path` assignments), `resolve_identity`
(the block after `p = lambda name: ...`), `apply_incremental` (four
assignments), every `self.<x>_path` read.

**Confirm first.** `grep -n "_path\b" lux_pipeline/process/
identity_resolver.py | grep -v "def "`: every attribute, where set and
where read. `grep -rn "_path" tests/test_ident*.py tests/test_update_
identify.py | grep -v tmp_path`: tests that read one (they change too).
Confirm `clusters_sorted_path` is read nowhere.

**Steps.**
1. `class IdentifyFiles` above `IdentityResolver`: `__init__(self,
   directory)` sets one attribute per file (`sorted`, `edges`, `selfs`,
   `selfs_sorted`, `edges_by_vote`, `clusters`, `prior`, `map_dump`, ...),
   same file names.
2. `self.tmp = None` in `__init__`; `self.tmp = IdentifyFiles(td)` in the
   two entry points; replace each `self.<x>_path` with `self.tmp.<x>`.
   `temp_work_dir_path` stays.
3. Drop `clusters_sorted_path`.

**Must stay identical.** The files written, their names and contents; the
idmap. Unit: `tests/test_identity.py`, `test_identity_streaming.py`,
`test_identify_sorts.py`, `test_identify_progress.py`, `test_update_
identify.py`, `test_idmap_presence.py`. databox_dev: `day8.sh` (same
stats, conflict events, fingerprint).

**Docs.** `docs/modules.md` "`process/phases/identify.py`" if it names the
attributes.

**Not verifiable locally.** `day8.sh`.

**Size.** Half a day.

### P9. `apply_incremental` as its five steps

- **Ids:** `P9` (assessment structure)
- **Status:** Awaiting Rob's decision: as P8 (`apply_incremental` as steps). Recommended: yes, with `day8.sh` and the update test.
- **Priority:** 2
- **Source says it needs:** After P8.

**Now.** `identity_resolver.py:1414-1613` at `origin/main`, 200 lines. Its
docstring numbers five steps and the body follows them with comments:
deleted members out (`:1454-1467`); sort and aggregate (`:1469-1506`); the
live clusters the nodes touch (`:1508-1536`); union under the
different-from pairs (`:1538-1557`); assign, `before_write`, `assign_bulk`
(`:1559-1607`). The `out` dict is written by four of them. Separately, the
two presence flushes (`_record_presence` `:1100-1117`,
`_record_member_presence` `:1172-1187`) each keep a hand-counted batch;
`in_batches` is imported and used five times elsewhere in the module.

**Problem.** A 200-line method whose five steps cannot be tested apart; a
batching pattern written by hand where a helper is already imported.

**Proposed.** Five methods named for the docstring's steps
(`_remove_deleted`, `_run_edges`, `_expand_live`, `_union_live`,
`_plan_assignments`), each taking and returning what the next reads;
`apply_incremental` calls them, runs `before_write` and `assign_bulk`, and
builds `out`. The three `with self._step(...)` blocks move whole. The two
presence flushes become a loop over `in_batches(diff, self.batch_size)`
(same batch boundaries: both count one per item). `_apply_stream`'s flush
(`:989-997`) is **not** changed: it counts members and clusters together, so
`in_batches` would move its boundaries.

**Benefit.** The update's identify can be tested a step at a time; its
docstring and its code have the same shape.

**Risk: M.** The update's identify; the build's only through the presence
flushes. Identical `identity.json` and idmap.

**Decision.** As P8. An `IncrementalResult` class for `out` (the reviewer's
suggestion) is not proposed: `out` is the documented return value, read as a
dict by `update/identify.py` and written to `identity.json`.

#### Task P9. `apply_incremental` as its five steps

**After.** P8 merged. Rob's answer to P9.

**Files and symbols.** `process/identity_resolver.py`: `apply_incremental`,
`_record_presence`, `_record_member_presence`.

**Confirm first.** Read `apply_incremental` and mark the five comments
(`# 1.` to `# 5.`). For each of the two presence flushes confirm `size`
counts one per item whatever its kind.

**Steps.**
1. `_remove_deleted(deleted_members) -> (deleted_members_out,
   deleted_short)`; `_run_edges(files, td, deleted_short) -> (nodes,
   edges)`; `_expand_live(nodes, deleted_short) -> (prior, live)`;
   `_union_live(nodes, live, edges, files) -> (groups, refused)`;
   `_plan_assignments(groups, prior, left) -> (plan, changed, absorbed,
   new_yuids)`. `apply_incremental` keeps the `try/finally`, builds `out`
   in today's key order, calls `before_write`, runs `assign_bulk`.
2. The `with self._step(...)` blocks move whole.
3. The two presence loops: `for chunk in in_batches(diff, self.
   batch_size):` then split the chunk by kind and call `record(...)`.
   Leave `_apply_stream` alone.

**Must stay identical.** `identity.json` (keys and their order, values),
the idmap after an update, the `diffs` events; for a build, the presence
counts and the number and size of `record_presence` calls. Unit:
`tests/test_update_identify.py`, `test_update_patterns.py`,
`test_idmap_presence.py`; add a test that counts `record_presence` calls
for 2 x `batch_size` + 1 items before and after. databox_dev: the update
test; `day8.sh`.

**Docs.** `docs/modules.md` "`cli/update.py`, `process/update/`" if it
describes the method's inside.

**Not verifiable locally.** The update test; `day8.sh`.

**Size.** 1 day.

### P10. The record reconciler

- **Ids:** `P10` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `base.Reconciler.debug_graph` becomes a `DebugGraph`. Recommended: yes. If no, `DebugGraph` is used by the orchestrator and the collector only.
- **Priority:** 2
- **Source says it needs:** After P3. BASE CLASS (`process/base/reconciler.py`).

**Now.** `process/reconciler.py`. `call_reconcilers` (`:149-246`) does three
things: drops equivalents that are known to be different from each other
(`:160-183`); runs each source reconciler and collects ids, refusing one
that is different from an id already held (`:185-232`); writes the ids into
the record (`:234-245`), all inside `while new_equivs:`. `reconcile_uris`
(`:117-147`) uses the integers `1` and `2` to mean "no set yet" (`r_equivs =
1`, `cr_equivs = 2`, `while r_equivs == 1 or ...`). `debug_graph` (a dict of
lists, read by `cli/viz.py`) is written or merged by hand six times in three
shapes: append-or-create (`:76-81`, `collector.py:271-276`,
`base/reconciler.py:298-306, 330-336`), extend-or-assign (`:136-141`), and
append-if-absent-or-assign (`:197-207`).

**Problem.** The method that decides a record's equivalents is nested eight
deep with three jobs inside one loop; two integers stand in for sets; one
small structure is written six ways.

**Proposed.** `_drop_known_different(self, record, ids)`,
`_new_ids(self, record, ids, reconcileType)` and `_write_ids(self, record,
ids)` on the orchestrator; `None` for the two sentinels. `DebugGraph(dict)`
in `process/reconciler.py` with `add(src, dst, kind)` (append-or-create),
`extend(other)` and `merge_new(other)`, the three shapes kept as three
methods; the orchestrator, `Collector` and `base.Reconciler` hold one each
(`self.debug_graph = DebugGraph()`), so `cli/viz.py` reads a dict as before.
**BASE CLASS**: `process/base/reconciler.py`'s `Reconciler.__init__` sets
`debug_graph`, and `LmdbReconciler.reconcile` writes it.

**Benefit.** `call_reconcilers` reads as its three steps; the debug graph
has one writer.

**Risk: M.** Reconcile. `debug_graph` is written only under `self.debug`
(`lux viz`); the rest is a move. Identical, checked by the reconcile
assertion comparison and `tests/test_cli_viz.py`.

**Decision.** The base class's `debug_graph` becoming a `DebugGraph`:
recommended yes. If no, `DebugGraph` is used by the orchestrator and the
collector only, and the two sites in `base/reconciler.py` stay.

#### Task P10. The record reconciler

**After.** P3 merged. Rob's answer on the base class.

**Files and symbols.** `process/reconciler.py`: `reconcile`,
`reconcile_uris`, `call_reconcilers`. `process/collector.py`,
`process/base/reconciler.py` (`Reconciler.__init__`, `LmdbReconciler.
reconcile`), `sources/wikidata/reconciler.py`, `sources/oclc/reconciler.py`,
`cli/viz.py`, `web/api/graph.py` (readers of `debug_graph`).

**Confirm first.** `grep -rn "debug_graph" lux_pipeline`: every writer and
reader; sort the writers into the three shapes. If a writer has a fourth
shape, report.

**Steps.**
1. Tests first: `tests/test_cli_viz.py` covers the readers; add
   `tests/test_debug_graph.py` for the three methods, and a test of
   `reconcile_uris` with stub reconcilers and a stub collector counting how
   many times each is called for (no new ids), (new id on the first pass),
   (new id from the collector).
2. `DebugGraph(dict)`: `add`, `extend`, `merge_new`. Use it at each site
   with the method matching that site's shape. Resetting stays `= DebugGraph
   ()` where it is `= {}` now.
3. `reconcile_uris`: `None` for both sentinels; the loop's conditions
   rewritten to mean the same (`r_equivs is None`, `cr_equivs is None`).
4. `call_reconcilers`: `_drop_known_different`, `_new_ids`, `_write_ids`;
   the `while new_equivs:` loop stays in `call_reconcilers`.

**Must stay identical.** Each record's equivalents and their order; the
`diffs` events; `lux viz`'s graph. Unit: step 1, `tests/
test_determinism_fixes.py`, `test_pairs.py`. databox_dev: the reconcile
assertions comparison; `lux viz --recid` on two URIs before and after.

**Docs.** `docs/modules.md`: add "`process/reconciler.py`"; "`cli/viz.py`".

**Not verifiable locally.** The reconcile comparison.

**Size.** 1 day.

### P14. `_make_datetime`: the date corpus, then `DateParse`

- **Ids:** `P14`, `P14a`, `P14b` (assessment structure)
- **Status:** Awaiting Rob's decision: P14a (the corpus test); P14b (`DateParse`), against the 2026-12-24 review's "pure functions, leave alone". Recommended: P14a yes; P14b yes after P14a has merged and shown the corpus is stable.
- **Priority:** 2
- **Source says it needs:** P14a first (its step 1 runs on databox_dev); P14b after P14a.

**Now.** `process/utils/mapper_utils.py:275-583`, 309 lines, 72 branches.
Six stages in line: rewrites of the string (`:286-342`); three fast paths
through `np.datetime64` (`:347-393`), each ending with the same four lines
("`if not precision: return process_np_datetime(dt, value)` else
`(dt, precision)`"); `dateutil` (`:405`); EDTF (`:409-491`); `DateDataParser`
(`:494-519`); the precision and the final tuple (`:521-583`). `value`,
`is_bce_date`, `begin` and `prec` are locals carried from stage to stage. It
is cached by `_make_datetime_cached` (`:263`), with its problems in a
thread-local. `tests/test_make_datetime_end.py` and
`test_mapper_dated_event.py` cover a handful of strings.

**Problem.** Every date in every record goes through it, and a change to
one stage cannot be checked against the strings the other stages handle.

**Proposed.**

- **P14a, first, on its own.** The corpus: every distinct date string the
  mappers hand to `make_datetime` over `mapcmp2.py`'s samples (a wrapper
  that logs the argument, run once on databox_dev; about 50,000 strings
  expected), with the `(begin, end)` result or None and the problems
  reported, reduced to a few thousand by shape (digits replaced) plus every
  string that reaches the EDTF or `DateDataParser` stage. Stored as
  `tests/data/dates/corpus.tsv`; `tests/test_make_datetime_corpus.py` runs
  the current function over it. `dp_settings` has `PREFER_DATES_FROM:
  "past"` (`:24`), so some results depend on today's date: the builder runs
  the corpus under two different dates and leaves out, and lists, the
  strings whose results differ.
- **P14b.** `class DateParse` in the same module: one object per call
  holding `value`, `precision`, `is_bce`, `begin`; methods `rewrite`,
  `fast_path` (the three copies of the four lines become `_np_result(dt,
  text)`), `by_dateutil`, `by_edtf`, `by_dateparser`, `result`; `parse()`
  runs them in today's order with today's early returns. `_make_datetime`
  becomes `return DateParse(value, precision).parse()`. `make_datetime`,
  the cache and the thread-local are untouched.

**Benefit.** P14a is worth having whatever is decided about P14b: it is the
first test of the date parser as a whole. P14b makes each stage testable.

**Risk: M.** Every mapper. Identical over the corpus, and over `mapcmp2.py`
for every source.

**Decision.** P14a: yes. P14b: the 2026-12-24 review said "pure functions,
leave alone"; the function stays pure, the class holds one call's state.
Recommended yes, after P14a has merged and shown the corpus is stable.

#### Task P14a. The date corpus

**After.** None.

**Files and symbols.** New: `tests/data/dates/corpus.tsv`
(`value<TAB>precision<TAB>begin<TAB>end<TAB>problems`; an empty begin for
None), `tests/data/dates/unstable.txt`, `tests/test_make_datetime_corpus.
py`. Read: `process/utils/mapper_utils.py` (`make_datetime`,
`_make_datetime_cached`, `_make_datetime`, `_date_problem`).

**Confirm first.** `grep -n "PREFER_DATES_FROM\|RELATIVE_BASE\|default_dt"
lux_pipeline/process/utils/mapper_utils.py`: how "today" can enter a
result.

**Steps.**
1. On databox_dev (the coordinator runs it): `mapcmp2.py` for every source
   with `_make_datetime_cached` wrapped to append `(value, precision)` to
   a file; `sort -u`.
2. A builder script (kept in `tests/data/dates/build_corpus.py`): run the
   current function over the strings; reduce by shape (each digit -> `9`,
   each letter run kept), keeping up to three strings a shape and **every**
   string for which `dateutil` failed (those reach EDTF or `dateparser`:
   find them by wrapping the stage, not by guessing); run the kept strings
   under two dates (monkeypatch `datetime.now` / `dateparser`'s
   `RELATIVE_BASE`) and move those whose result differs to `unstable.txt`.
3. The test: every line of `corpus.tsv` through `make_datetime`, result
   and problems compared.

**Must stay identical.** No pipeline code changes.

**Docs.** None.

**Not verifiable locally.** Step 1.

**Size.** 1 day after the strings are dumped.

#### Task P14b. `DateParse`

**After.** P14a merged. Rob's answer to P14.

**Files and symbols.** `process/utils/mapper_utils.py`: `_make_datetime`.

**Confirm first.** Read the function; mark the six stages and every
`return`; list the locals alive at each stage boundary (expected: `value`,
`precision`, `is_bce_date`, `begin`, `prec`, `dt`).

**Steps.**
1. `class DateParse` in the same module: `__init__(self, value,
   precision)`; `rewrite`, `fast_path`, `by_dateutil`, `by_edtf`,
   `by_dateparser`, `result`; `_np_result(self, dt, text)` for the three
   copies of the precision lines; `parse()` in today's order with today's
   early returns. `is_bce_date` is set where it is set now (note: it is
   unbound on some paths today; keep whatever today's code does on those
   paths, checked by the corpus).
2. `_make_datetime` is `return DateParse(value, precision).parse()`.
   `_date_problem` calls stay where they are.

**Must stay identical.** Every `(begin, end)` and every problem. Unit:
P14a's corpus, `tests/test_make_datetime_end.py`, `test_mapper_dated_
event.py`. databox_dev: `mapcmp2.py` for every source.

**Docs.** None.

**Not verifiable locally.** `mapcmp2.py`.

**Size.** 1-2 days.

### M2. `QleverMapper` reads its idmap terms on first use

- **Ids:** `M2` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 2
- **Source says it needs:** Nothing.

**Now.** `sources/lux/qlever/mapper.py:143, 156-160, 182`: `__init__` takes
`configs.get_idmap()` and reads six `##quaType` keys from it
(`sortIdentifier`, `height`, `width`, `depth`, `weight`,
`temp_collection_uri`). The class is built by hand from the `marklogic`
record in `process/phases/export.py:298` and `process/update/export.py:258`
(no record names it, so `instantiate_all` does not build it).

**Problem.** Six Postgres reads in a constructor. Not a broken rule today
(no file, not built by `instantiate_all`), but it becomes one the day a
`qlever` record names the class.

**Proposed.** `_load_terms(self)` doing the six reads, called at the top of
`transform` when a `_terms_loaded` flag is unset (one attribute test per
record; `transform` binds its namespaces to locals for speed, `:268-271`,
and this stays out of its inner loops). A missing term stays None, as now.

**Benefit.** The constructor is safe to run anywhere.

**Risk: L.** Export. Identical N-Triples (`tests/test_qlever_mapper.py`,
`test_qlever_mapper_ntriples.py`; P0b's N-Triples output when it exists).

**Decision.** None for the move. Two things the reviewer raised are not in
it: raising when a term is missing (a behaviour change), and a `qlever`
results record (a config change that belongs with the MarkLogic removal).

#### Task M2. `QleverMapper` reads its idmap terms on first use

**After.** None.

**Files and symbols.** `sources/lux/qlever/mapper.py`: `QleverMapper.
__init__` (`sortIdentifier`, `height`, `width`, `depth`, `weight`,
`temp_collection_uri`), `transform`. `tests/test_qlever_mapper.py`,
`test_qlever_mapper_ntriples.py`, `test_update_export.py`.

**Confirm first.** `grep -n "self\.idmap\[" lux_pipeline/sources/lux/
qlever/mapper.py`: six, all in `__init__`. `grep -n "self\.sortIdentifier\|
self\.height\|self\.width\|self\.depth\|self\.weight\|temp_collection_uri"`:
every read is inside `transform` or a method it calls (if one is read
elsewhere, that reader calls `_load_terms` too).

**Steps.**
1. A test: constructing the mapper over a stub idmap that counts reads
   makes none; the first `transform` makes six; the second none.
2. `_load_terms(self)`; `self._terms_loaded = False` in `__init__`; one
   `if not self._terms_loaded: self._load_terms()` as the first statement
   of `transform`, outside every loop.

**Must stay identical.** The N-Triples. Unit: the 37 existing tests.
databox_dev: `mergecmp.py`'s `triples/` when it exists.

**Docs.** `docs/modules.md` "`process/phases/export.py`" if it says the
mapper reads the idmap when built.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1 hour.

### M3. The unit mappers: one walk, one skeleton

- **Ids:** `M3`, `M3a`, `M3b`, `M3c` (assessment structure)
- **Status:** Awaiting Rob's decision: M3b's template on `UnitMapper` (**BASE CLASS**) and the library's `validate_timespans` moving after its edits. Recommended: yes to both.
- **Priority:** 2
- **Source says it needs:** M3a, M3b, M3c in order. BASE CLASS (M3b: `UnitMapper`).

**On main (checked 2027-01-02).** The no-op base calls at `yuag:8` and `ypm:16` are now written `rec = super().transform(rec, rectype)` (IS11a, PR #754). The ypm name-drop order (BUG33) is fixed (PR #726).

**Now.** `sources/yale/`. Each of `yuag`, `ypm`, `ycba` and `library` has a
`transform` that unwraps `rec["data"]`, makes the unit's edits, calls
`validate_timespans(data)` and `self.mark_collection_item(data)`, and
returns `rec`, in four different orders:

| Step | yuag | ypm | ycba | library |
|---|---|---|---|---|
| call of the base no-op `transform` | `:8` | `:16` | - | - |
| `validate_timespans(data)` | `:121`, after the edits | `:96`, after | `:80`, mid | `:84`, **before** the edits |
| `mark_collection_item(data)` | `:125`, last | `:101`, last (HMO only) | `:83`, mid | `:165`, mid |
| edits after the mark | - | - | `:86-99` | `:167-187` |
| `self.fix_links(rec)` | - | - | `:101` | - |

`ycba:101` and `pmc:42` call `self.fix_links(rec)` inside `transform`;
`Mapper.post_mapping`'s first line (`process/base/mapper.py:387`) runs it
again, so every YCBA and PMC record is walked and canonicalised twice.

**Problem.** Four copies of one skeleton that have drifted in order; a
whole-record walk done twice for two sources.

**Proposed.** Three PRs.

- **M3a.** Delete `ycba:101`, `pmc:42`, and the no-op base calls at
  `yuag:8`, `ypm:16`. Identical if `Config.canonicalize` gives the same
  answer for a URI it has already canonicalised; it returns `namespace +
  identifier`, which the config check of #398 requires to match its own
  source first.
- **M3b. BASE CLASS** (`UnitMapper`, the base of four mappers).
  `UnitMapper.transform`: `data = rec["data"]`; `self.fix_record(data, rec)`
  (None ends it); `validate_timespans(data)`; `self.mark_collection_item
  (data)`; `self.finish_record(data)`; `return rec`. Each unit's body moves
  into `fix_record` and, for ycba and the library, `finish_record`. ypm's
  "HMO only" becomes its `is_collection_item`. The one real move is the
  library's `validate_timespans`, from before its edits to after them: by
  reading, no edit in between touches a timespan or `data["type"]`; the
  comparison proves it. `process_period_record` stays in `finish_record`
  (it writes `""` for an open end, which the validation would delete). pmc
  is not a `UnitMapper` and stays as it is (making it one would start
  validating its timespans).
- **M3c.** The long `fix_record` bodies cut into named methods on each unit
  (`move_representations`, `swap_marcgt`, `fix_name_classifications`,
  `fix_set_class` for the library; `fix_agents`, `fix_identifiers`,
  `fix_activity` for yuag; `fix_place_names`, `fix_image_classification`,
  `drop_unidentified` for ypm); yuag's `if False:` block (`:93-118`)
  deleted; the library's `multi_props` / `single_props` as class constants
  and its comments-only `__init__` gone.

**Benefit.** Four mappers with one shape; one walk fewer per YCBA and PMC
record.

**Risk: M.** Reconcile (mapping of the units). Identical, by `mapcmp2.py`
for ils, yuag, ypm, ycba, pmc after each of the three.

**Decision.** M3b's template on `UnitMapper`, and the library's validation
moving after its edits. Recommended yes to both. (The ypm name-drop order,
C8, is an output change: BUG33 in the bugs section.)

#### Task M3a. Unit mappers: one walk

**After.** None.

**Files and symbols.** `sources/yale/ycba/mapper.py` (`self.fix_links(rec)`
in `transform`), `sources/yale/pmc/mapper.py` (the same),
`sources/yale/yuag/mapper.py` and `ypm/mapper.py` (`rec =
super().transform(rec, rectype)`). `process/base/mapper.py`: `post_mapping`,
`fix_links`, `_walk_fix_links`, `Mapper.transform`. `config.py`:
`canonicalize`.

**Confirm first.** `Mapper.transform` returns its argument unchanged (read
it). `post_mapping`'s first statement is `fix_links`. Read `canonicalize`:
for an input it has already returned, does it return the same string?
Write the cases where it would not; if there is one, stop.

**Steps.**
1. Fixture tests for ycba and pmc through `transform` then
   `post_mapping`, on `main`.
2. Delete the four lines.

**Must stay identical.** The mapped records. The comparison: ycba, pmc,
yuag, ypm.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 hour.

#### Task M3b. `UnitMapper.transform` as a template

**After.** M3a merged. Rob's answer (**BASE CLASS**: `UnitMapper`; the
library's validation moved).

**Files and symbols.** `sources/yale/unit_mapper.py`: `UnitMapper`.
`sources/yale/yuag/mapper.py`, `ypm/mapper.py`, `ycba/mapper.py`,
`library/mapper.py`: `transform`. `process/utils/mapper_utils.py`:
`validate_timespans`, `walk_for_timespan`, `time_rectype`.
`tests/test_yale_unit_mapper.py`.

**Confirm first.** For each unit, list in order: the edits, the
`validate_timespans` call, the `mark_collection_item` call, the edits
after. For the library, list every edit between its `validate_timespans`
and its `mark_collection_item`, and for each say whether it can change a
timespan or `data["type"]` (read `time_rectype` for the properties
walked). If one can, stop and report.

**Steps.**
1. A fixture test per unit (two records each: an object and an agent or
   place), on `main`.
2. `UnitMapper.transform`, `fix_record(self, data, rec)` (default: return
   `data`), `finish_record(self, data)` (default: nothing).
3. Each unit: its body into `fix_record` and `finish_record` as the review
   says. ypm: `is_collection_item` override for "HMO only". ycba and the
   library: `process_period_record` stays in `finish_record`.
4. pmc is not changed.

**Must stay identical.** The mapped records. Unit: step 1. The
comparison: ils, yuag, ypm, ycba (pmc to show it is untouched).

**Docs.** `docs/modules.md`: add "`sources/yale/unit_mapper.py`" (the
template and its two hooks).

**Not verifiable locally.** The comparison; the library's is the one that
proves the validation move.

**Size.** 1 day.

#### Task M3c. Unit mappers: bodies as methods

**After.** M3b merged.

**Files and symbols.** The four units' `fix_record` / `finish_record`.

**Confirm first.** Read each body; mark its sections and the locals shared
between them.

**Steps.** Library: `move_representations`, `swap_marcgt`,
`fix_name_classifications`, `fix_set_class`; `multi_props` /
`single_props` class constants. yuag: `fix_agents`, `fix_identifiers`,
`fix_activity`; delete the `if False:` block. ypm: `fix_place_names`,
`fix_image_classification`, `drop_unidentified`. Do not reorder ypm's
name-drop against its Place block (BUG33 does). If M35 is approved, make
its three edits here.

**Must stay identical.** As M3b.

**Docs.** None.

**Not verifiable locally.** The comparison: ils, yuag, ypm.

**Size.** 1 day.

**Not verified (source).** YulMapper.walk_multi's body (M35, done in M3c if approved) was not read.

### M4. `Mapper.wrap`, and one `guess_type` contract

- **Ids:** `M4`, `M4a`, `M4b` (assessment structure)
- **Status:** Awaiting Rob's decision: both are **BASE CLASS** changes: M4a `Mapper.wrap(identifier, data)`; M4b `Mapper.guess_type(data) -> str or None`, two overrides renamed. Recommended: M4b yes; M4a yes, though its gain is small and it can be dropped without loss to M4b.
- **Priority:** 2
- **Source says it needs:** M4b after M4a. BASE CLASS.

**On main (checked 2027-01-02).** BUG36 (Pleiades `guess_type`, PR #736) and BUG42 (Wikidata `guess_type` votes, PR #746) have merged: start from their result.

**Now.** Sixteen external mappers end by returning
`{"identifier": ..., "data": ..., "source": ...}`. `source` is a literal in
eleven places (`getty/mapper.py:349, 485, 571`; `dnb:329, 443`; `oclc:278`;
`wikidata:1064`; `wof:273`; `orcid:303`; `ror:121`; `pleiades:106, 203`)
and `self.name` in the rest (`lc:470, 573`; `japan:179, 233`). Every
literal equals the configured `name` of the one record that names the class
(checked against pipeline-configs `subs/sources_cache/`). ROR and Pleiades
take the identifier from a local, not `record["identifier"]`; Wikidata
writes the keys in another order.

`guess_type` is defined in fourteen configured mappers and not on `Mapper`.
Its signatures: `(data)`; `(rec, ident)` in `BnfXmlMapper`
(`bnf/mapper.py:37`), returning a pair; `(rec, nameType=None)` in
`ViafMapper` (`oclc/mapper.py:98`). It returns a class name in LC and a
`model` class elsewhere. `IndexLoader.rows`
(`process/base/index_loader.py:108`) calls `self.mapper.guess_type
(res["data"])` on whatever mapper the source has, and
`IndexRunWriter.add` then does `typ.encode("utf-8")`
(`storage/lmdb/index.py:98`): a class object would raise. That path is reached only when a
mapped record has no `type`, which `toJSON` always writes.

**Problem.** The one method every mapper shares in name has no declared
shape, and a base-class caller assumes one that most overrides do not have.

**Proposed. BASE CLASS**, two PRs.

- **M4a.** `Mapper.wrap(self, identifier, data)` returning
  `{"identifier": identifier, "data": data, "source": self.name}`; the
  sixteen returns call it. Key order becomes the same everywhere.
- **M4b.** `Mapper.guess_type(self, data)` declared: returns the class name
  (a string) or None; default None. Each override keeps its body and
  returns the name; the callers that want the class take `getattr(model,
  name)`. `BnfXmlMapper.guess_type(rec, ident)` is renamed
  `class_and_name`; `ViafMapper`'s `nameType` form becomes a private
  `_class_for`. `WdMapper`'s "Disambiguation page" entry maps to None
  already.

**Benefit.** `IndexLoader.rows` has the contract it assumes; a new mapper
has one line to end with and one signature to follow.

**Risk: M.** Mapping of every external source, and index building.
Identical by `mapcmp2.py` for every external source. Not verified: whether
`mapcmp2.py` compares the wrapper's key order (Wikidata's changes in M4a);
the stored record does not keep it (the wrapper's keys are columns).

**Decision.** Both are base-class changes. Recommended: M4b yes; M4a yes,
though its gain is small (one line for one line) and it can be dropped
without loss to M4b. A template `Mapper.transform` is not proposed: the
unwrap and the `rectype` conventions differ for good reasons.

#### Task M4a. `Mapper.wrap`

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`. Every
configured external mapper's `return {"identifier": ...}`.

**Confirm first.** `grep -rn "[\"']source[\"']:" lux_pipeline/sources
--include=mapper.py`: every return that builds the wrapper (both quote
styles; GeoNames has two). For each literal, check the one pipeline-configs
record naming the class has that `name` (`grep -l <Class>
../pipeline-configs/subs/sources_cache/*.json`); for a class named by two
records (`LcnafMapper`: lcnaf and lcdgt) the code must already use
`self.name`.

**Steps.**
1. A test per mapper class is too much: one test that `Mapper.wrap("x",
   {"a": 1})` on a mapper named `n` gives `{"identifier": "x", "data":
   {"a": 1}, "source": "n"}` in that key order.
2. `Mapper.wrap(self, identifier, data)`; each return calls it with the
   identifier and data it uses now.

**Must stay identical.** The wrapper's three values for every record. The
comparison: every external source. If `mapcmp2.py` reports Wikidata
differing only in key order, that is this PR's one expected difference:
say so, and confirm the stored row is the same.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

#### Task M4b. One `guess_type` contract

**After.** M4a merged. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`process/base/index_loader.py`: `IndexLoader.rows`. Every `def guess_type`
under `sources/` for a configured source, and every caller of each.

**Confirm first.** `grep -rn "guess_type(" lux_pipeline`: every definition
and call. For each definition note what it returns (string, class, pair,
None); for each call note what it does with the result. BUG36 (Pleiades)
changes one of these: if it has merged, start from its result; if not, do
not fix it here (keep `transform`'s comparison behaving as today).

**Steps.**
1. A test: for each configured mapper class, `guess_type` of a small
   fixture returns a `str` naming a `model` class, or None.
2. `Mapper.guess_type(self, data)` returning None, with the docstring.
3. Each override returns `cls.__name__`; each caller that wants the class
   does `getattr(model, name)`. `BnfXmlMapper.guess_type(rec, ident)` ->
   `class_and_name`; `ViafMapper.guess_type(rec, nameType)` ->
   `_class_for`.

**Must stay identical.** Every mapped record and every index row. The
comparison: every external source. An index build of one source compared
(the coordinator's choice of how).

**Docs.** The "`process/base/mapper.py`" section; "`artifacts/indexes.py`,
... `process/base/index_loader.py`" if it mentions the fallback.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

**Not verified (source).** Whether `mapcmp2.py` compares the wrapper's key order (Wikidata's changes in M4a).

### M5. `Mapper.drop_impossible_lifespan`

- **Ids:** `M5` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `Mapper.drop_impossible_lifespan(top)`. Recommended: yes.
- **Priority:** 2
- **Source says it needs:** Nothing. BASE CLASS. M11, M13 and M29 wait on it.

**Now.** Five copies of

```python
okay = test_birth_death(top)
if not okay:
    try:
        top.born = None
        top.died = None
    except:
        pass
```

at `lc/mapper.py:563-570`, `getty:458-465`, `dnb:139-146`, `bne:241-248`,
`oclc:268-275`, and the dict form in `lux/final/mapper.py:892-899`
(`del data["born"]`).

**Problem.** Six copies; a change to the rule (the 122-year limit, say) has
to be made in each mapper's wrapper as well as in `test_birth_death`.

**Proposed. BASE CLASS.** `Mapper.drop_impossible_lifespan(self, top)`: the
crom form verbatim (`except Exception: pass`), called at the five sites
under the conditions each has now. The Cleaner keeps its dict form.

**Benefit.** One place for "born after dying".

**Risk: M.** Mapping of lcnaf, lcdgt, ulan, dnb, bne, viaf. Identical by
`mapcmp2.py`.

**Decision.** A method on `Mapper`. Recommended yes.

#### Task M5. `Mapper.drop_impossible_lifespan`

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`sources/lc/mapper.py`, `getty/mapper.py`, `dnb/mapper.py`,
`bne/mapper.py`, `oclc/mapper.py`: the block after `okay =
test_birth_death(...)`.

**Confirm first.** `grep -rn -A7 "test_birth_death(" lux_pipeline/sources`:
the five crom copies are the same but for the variable name; the Cleaner's
is the dict form and is not changed.

**Steps.**
1. A test: a `model.Person` born after dying loses both events; one with a
   possible lifespan keeps them; one with no dates is untouched.
2. `Mapper.drop_impossible_lifespan(self, top)` with the verbatim body
   (`except Exception: pass`); each site calls it under the condition it
   has now.

**Must stay identical.** The comparison: lcnaf, lcdgt, ulan, dnb, bne,
viaf.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

### M7. `WdMapper`: tables as class constants, then sections

- **Ids:** `M7`, `M7a`, `M7b` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 2
- **Source says it needs:** M7b after M7a. M30 waits on M7a.

**On main (checked 2027-01-02).** BUG42 (PR #746) removed the doubled `P2046` / `P1566` from `prop_dist`, and BUG39 (PR #708) made `process_place` build a new `broader` list (`list(P361) + list(P131)`) instead of extending the row's own: the "doubled entries kept" and "`broader.extend` kept" parts of this item are gone.

**Now.** `sources/wikidata/mapper.py:122-294`: `guess_type` builds three
dict literals on every call (`useful_instance_of` from `:145`, `prop_dist`
from `:211`, `class_dist` `:265-278`) and votes: each property of
`prop_dist` present in the record adds one to its class, and the class with
most wins; a tie goes to the class listed first, because the sort is stable
and `hits` fills in `prop_dist`'s order (`:280-292`). (`P2046` and `P1566` were each listed twice, so they counted twice: BUG42,
fixed in #746.)
`process_humanmadeobject` (`:754-882`) is: the class from `P31`
(`:758-769`); production from date, creator and place (`:771-813`);
catalogue code and inventory number (`:815-825`); materials (`:827-831`);
dimensions (`:833-855`); the encounter (`:857-869`); an `if 0:` block
(`:871-880`); the image. `process_place` (`:609-691`) is: the type
(`:611-628`); the broader places (`:630-639`; a new list since BUG39, #708); the bounds
(`:641-671`); the point (`:673-691`).

**Problem.** About 160 lines of constants rebuilt for every record whose
class is guessed, in the mapper of the largest external source; a vote whose
inputs can only be read by reading a method.

**Proposed.**

- **M7a.** `INSTANCE_OF_CLASSES`, `PROPERTY_SIGNALS`, `SIGNAL_CLASSES` as
  class constants of `WdMapper`, **in today's key order**; `guess_type` as `_class_from_instance_of(data)`
  then `_class_from_properties(data)`.
- **M7b.** `process_humanmadeobject` as `hmo_production`,
  `hmo_identifiers`, `hmo_dimensions`, `hmo_encounter`; `process_place` as
  `place_bounds`, `place_point`; the `if 0:` block (`:871-880`) deleted.
  Both type maps (`:611-617`, `:758-763`) become class constants.

**Benefit.** Three large tables stop being rebuilt for every record typed
by guess; the vote's inputs are visible as data.

**Risk: M.** Mapping and the Wikidata index. Identical by `mapcmp2.py` for
wikidata. No test maps a Wikidata record through `transform` today; M7a
adds one per class.

**Decision.** None for the move.

#### Task M7a. `WdMapper`: tables as class constants

**After.** None.

**Files and symbols.** `sources/wikidata/mapper.py`: `guess_type`.

**Confirm first.** Read the three literals. Confirm no literal's values depend on
`self` or `data`.

**Steps.**
1. Tests on `main`: `guess_type` for a record of each class by `P31`; by
   property vote; a tie (assert which class wins); a record with only
   `P2046` (assert its vote is 1); no signal (Type).
2. `INSTANCE_OF_CLASSES`, `PROPERTY_SIGNALS`, `SIGNAL_CLASSES` on the
   class, same entries in the same order;
   `_class_from_instance_of`, `_class_from_properties`.
3. One fixture record per class through `transform`.

**Must stay identical.** The comparison: wikidata. An index build's rows
if `guess_type` is reached from `IndexLoader` (see M4b).

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

#### Task M7b. `WdMapper`: sections

**After.** M7a merged. BUG4 merged if approved (it edits `process_period`
/ `process_event` nearby).

**Files and symbols.** `sources/wikidata/mapper.py`:
`process_humanmadeobject`, `process_place`.

**Confirm first.** Mark the sections and their shared locals.

**Steps.** `hmo_production`, `hmo_identifiers`, `hmo_dimensions`,
`hmo_encounter`, `place_bounds`, `place_point`; the two type maps as class
constants; delete the `if 0:` block.

**Must stay identical.** The comparison: wikidata.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

### M8. `Cleaner.process_names` and `transform` as methods

- **Ids:** `M8`, `M8a`, `M8b` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not). The reviewer's narrowing of the bare `except:`s is left out.
- **Priority:** 2
- **Source says it needs:** After P0b working and M1 merged; M8b after M8a (BUG5, which edits the Place parent block, merged in PR #726).

**Now.** `sources/lux/final/mapper.py:161-646` (`process_names`, 486
lines) and `:842-957` (`transform`, 111). `process_names` is the type and
language dicts (`:162-226`); the LLM-parsed name (`:252-363`); names by
language (`:365-387`); the primary name per language (`:397-540`); one sort
name (`:542-574`); "ensure a name exists" (`:576-612`); `score_name`, a
nested function (`:616`), and the sort (`:616-645`). `transform` is: five
properties deduplicated (`:846-851`); web pages (`:853-857`); timespan
defaults on eight event properties (`:859-880`); names; images; metatypes;
the lifespan (`:891-899`); self-references dropped from `broader`,
`part_of`, `member_of` (`:902-911`); a Place's only parent dropped unless
it has an authority equivalent (`:913-944`); record fixes; `@context`. `set_timespan_defaults
(self, timespan, event=False)` (`:667`) shadows the imported `event`.
There is no test of `process_names`.

**Problem.** The longest method in the build path after the QLever mapper,
with no test, where locals (`remove`, `target`) are reused across sections.

**Proposed.** On `Cleaner`, two PRs.

- **M8a.** `name_types()` returning the dicts the sections read, **built
  per call as now** (they are appended into records); `llm_names`,
  `names_by_language`, `settle_primary`, `settle_sort`, `ensure_a_name`,
  `name_score`. Bodies verbatim, the bare `except:`s kept as they are.
- **M8b.** `transform`: `dedupe`, `default_timespans`,
  `drop_self_references`, `prune_place_parents` (`:913-944`); with M25's
  three edits (the `event` parameter renamed, `my_equivs` and the empty
  `elif` gone).

The three hard-coded AAT ids marked "FIXME: use global" (`:171, 183, 196`)
stay literals.

**Benefit.** The code that chooses every record's primary name can be read
and tested a part at a time.

**Risk: H.** Merge output for every record. Identical by construction;
proved by P0a (name cases added by this item) and P0b. `mapcmp2.py` over
stored merged records is **not** enough: a stored record has already been
cleaned, so most branches do not run on it.

**Decision.** None beyond approval. The reviewer also proposed narrowing
the bare `except:`s; that can change which errors are swallowed and is left
out.

#### Task M8a. `Cleaner.process_names` as methods

**After.** P0b working; M1 merged.

**Files and symbols.** `sources/lux/final/mapper.py`: `process_names`.

**Confirm first.** Mark the seven sections; for each list the locals it
reads from earlier ones (expected: the type dicts and ids, `llm_primaryname`
and `llm_sortname`, `lang_names`, `sort_name_langs`, `primary_name_langs`,
`remove` reused, `target`). Note where the type dicts are appended into
`data`.

**Steps.**
1. P0a's Cleaner name cases pass on `main`; add any section without one.
2. `name_types()` building new dicts per call; `llm_names`,
   `names_by_language`, `settle_primary`, `settle_sort`, `ensure_a_name`,
   `name_score`. Every bare `except:` kept.

**Must stay identical.** Every merged record's `identified_by`, order
included. Unit: P0a. databox_dev: `mergecmp.py`.

**Docs.** The "`sources/lux/final/mapper.py`" section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** 1-2 days.

#### Task M8b. `Cleaner.transform` as methods

**After.** M8a merged. BUG5 merged if approved (it may edit the Place
parent block).

**Files and symbols.** `sources/lux/final/mapper.py`: `transform`,
`set_timespan_defaults`.

**Confirm first.** `grep -n "set_timespan_defaults(" lux_pipeline`: the
callers and how they pass `event`.

**Steps.** `dedupe`, `default_timespans`, `drop_self_references`,
`prune_place_parents`; M25's three edits.

**Must stay identical.** As M8a.

**Docs.** The same section.

**Not verifiable locally.** `mergecmp.py`.

**Size.** Half a day.

### M37. `Cleaner.__init__` reads `external["wikimedia"]` unguarded

- **Ids:** `M37` (assessment structure)
- **Status:** Awaiting Rob's decision: yes or no; and whether a missing `wikimedia` source is a warning or a refusal in `MergeManager.check`. Recommended: the lazy attribute, and a warning; one PR with M1.
- **Priority:** 2
- **Source says it needs:** Nothing; one PR with M1. Before M24.

**Now.** `sources/lux/final/mapper.py:23`, in `Cleaner.__init__`:

```python
self.wikimedia = self.configs.external["wikimedia"]
```

read only by `get_commons_license` (`:59-86`). The Cleaner is the `merged`
record's `mapperClass`, so `Config.instantiate_all` builds it in every
process that instantiates the configuration (M1 has the detail). The same
constructor opens `metatypes.json` and `yuid_personname.lmdb` (`:34-46`):
that half is M1.

**Problem.** A configuration with no `wikimedia` source cannot be
instantiated at all: `KeyError: 'wikimedia'` from the constructor, in `lux
counts` as much as in merge. The live configuration has the source, so
nothing fails today; a test installation has to carry a `wikimedia` record
for a reason that has nothing to do with what it tests (the architecture
fragment's AR2 and AR3 found this). `sources/oclc/mapper.py:84` does the
same with `external["wikidata"]` (M23 / BUG24 cover that one).

**Proposed.** On `Cleaner`: `wikimedia` as a lazy attribute, in the pattern
M1 uses for `metatypes` (`self.configs.external.get("wikimedia")` on first
read). `get_commons_license` returns None when there is no such source,
which is the answer it already gives for an image it cannot map; one
warning the first time, not one per image. `__init__` no longer names
another source.

**Benefit.** The final mapper can be built over any configuration; the
fixture for the chain test loses a record it carries only for this line.

**Risk: L.** Merge. Identical wherever a `wikimedia` source is configured
(every real installation): the same dict, read later. With none, records
that had failed to build at all are merged without Commons licences.

**Decision.** Yes or no; and whether a missing `wikimedia` source should be
a refusal at `check` time (`MergeManager.check`: "the final mapper needs a
`wikimedia` source") in place of a warning. Recommend: lazy attribute, and
a warning (an installation without Commons images is a valid one). It is
the same constructor and the same pattern as M1: **one PR with M1** if
both are approved. `yuid_personname`, its content and its loader are not
touched by either (Rob's standing instruction). M24 rewrites
`get_commons_license`'s body and goes after this.

#### Task M37. `Cleaner`: the `wikimedia` source on first use

**After.** None; **one PR with M1** if both are approved (same
constructor). Before M24. Rob's answer (warning, or a refusal in
`MergeManager.check`).

**Files and symbols.** `sources/lux/final/mapper.py`: `Cleaner.__init__`
(the `self.wikimedia` line), `get_commons_license`, `process_images` (its
caller). `tests/test_final_images.py` (builds the Cleaner with
`object.__new__` and sets `wikimedia` by hand). `tests/webui_fixtures.py`
(whether the fixture has a `wikimedia` record).

**Confirm first.** `grep -n "self\.wikimedia" lux_pipeline/sources/lux/final/mapper.py`:
one assignment in `__init__`, the reads all inside `get_commons_license`.
`grep -rn "\.wikimedia\b" tests | grep -v "external\["`: tests that assign
`cleaner.wikimedia = {...}` must keep working (a property with a setter,
or a plain attribute filled on first read, as M1 does for `metatypes`).

**Steps.**
1. Tests: a `Config` from `make_configs(tmp_path, instantiate=True)` with
   the `wikimedia` record removed instantiates (today `KeyError`); its
   Cleaner's `get_commons_license("X.jpg")` returns None and logs one
   warning for two calls; with the record present, the result is what
   `tests/test_final_images.py` pins today.
2. `wikimedia` as a lazy attribute; `get_commons_license` returns None
   when it is None.
3. `yuid_personname.lmdb` and the code that reads it are not touched.

**Must stay identical.** Every merged record on an installation with a
`wikimedia` source. Unit: step 1 and `tests/test_final_images.py`
unchanged. databox_dev: `mergecmp.py` (P0b) when it exists; until then,
say so in the PR.

**Docs.** `docs/modules.md`: the "`sources/lux/final/mapper.py`" section M1
adds (what the Cleaner reads and when).

**Not verifiable locally.** `mergecmp.py`.

**Size.** 10 lines + tests; an hour, inside M1's PR.

**Not verified (source).** That nothing but `get_commons_license` reads `self.wikimedia` (from a grep of `final/mapper.py`).

### AR7. Update-mode managers as subclasses

- **Ids:** `AR7` (assessment architecture; from arch C, S12), `P18` (assessment structure: marked a duplicate of AR7; "decided at AR7"), struct-process S12 (merged into it)
- **Status:** Awaiting Rob's decision: the order against DUP-3.11's `RecordPhaseManager`. Recommended: AR7 first. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR6a; INF-1 is merged (#704). Before DUP-3.11's `RecordPhaseManager` (outstanding). Shares files with other items (merge in this order, never two open together): `process/tasks/reconcile_task.py`, `merge_task.py`: INF-1, AR6a, AR7, then DUP-3.11's `RecordPhaseManager`.

**Proposal** (kind: move; risk: M; base class: no):

Merges arch proposal C and struct-process S12. The structure fragment's
P18 is this same change and is marked a duplicate of this item: one PR,
from this item's task.

**Now.** `ReconcileManager` tests `self.work_dir` seven times and
`MergeManager` five, with three update-only methods. (`ReconcileManager` tests it at `reconcile_task.py:151, 186, 203,
250, 272, 292, 338`; `MergeManager` at `merge_task.py:101, 139, 154, 239, 283`, and has
`check_work_dir` `:182`, `plan` `:200`, `_update_worker` `:249`.)
Each branch is "an update does this instead": different sources
(`maybe_add`), a different `check`, a different worker body, a different
driver sequence, no tail.

**Problem.** Two modes are two classes; the second is written inside the
first. A change to the build path has to be read around the update's.

**Proposed.** `UpdateReconcileManager(ReconcileManager)` and
`UpdateMergeManager(MergeManager)` in the same modules;
`cli/reconcile.make_manager` and `cli/merge.make_manager` choose by
`args.work_dir`. The subclass owns `work_dir`, `recids_by_source`,
`maybe_add`, `check` (`check_work_dir`'s body), `_distributed`
(`_update_worker`'s body), `process` (plan, clear the queues, no tail),
`why_not_finish`, `clear_stale`, `prepare_snapshot` ("live"). The parents
lose every `work_dir` test. Method bodies move verbatim.

DUP-3.11's `RecordPhaseManager` (the two build managers' shared parent) is
**already planned as DUP-3.11**; new here: do AR7 first, so DUP-3.11 is written
over managers with one mode each. What the two update subclasses share
(`recids_by_source[name][n::self.max_workers]`) goes to DUP-3.11's base as a
method both call.

**Benefit.** `MergeManager` and `ReconcileManager` read as a build.

**Risk: M.** Source order and slicing must come out the same.
`tests/test_update_patterns.py` runs both modes with an oracle rebuild;
about 20 test sites construct the managers. No loop edited.

**Decision.** Order against DUP-3.11: AR7 first (recommended).

**Task** (Update-mode managers as subclasses (move)):

**After.** AR6a and INF-1 merged. This task is the one implemented for
the structure fragment's P18 as well (its duplicate).

**Files and symbols.** `process/tasks/reconcile_task.py`:
`ReconcileManager` (`__init__`, `maybe_add`, `check`, `_distributed`,
`why_not_finish`, `clear_stale`, `clear_reference_queues`, `process`),
`changed_records`. `process/tasks/merge_task.py`: `MergeManager`
(`__init__`, `maybe_add`, `check`, `check_work_dir`, `plan`,
`prepare_snapshot`, `_distributed`, `_update_worker`, `process`).
`cli/reconcile.py`, `cli/merge.py`: `make_manager`.

**Confirm first.**
- `grep -n "work_dir" lux_pipeline/process/tasks/reconcile_task.py`: tests
  at seven places.
- The same for `merge_task.py`: five tests, and `check_work_dir`, `plan`,
  `_update_worker`.
- `grep -rn "ReconcileManager(\|MergeManager(" lux_pipeline tests`: the
  construction sites.

**Steps.**
1. Tests first: `cli/reconcile.make_manager` returns an
   `UpdateReconcileManager` with `--work-dir` and a `ReconcileManager`
   without; the same for merge. The parent classes' source no longer
   contains `work_dir` (`inspect.getsource`).
2. `UpdateReconcileManager(ReconcileManager)` in `reconcile_task.py`: each
   `if self.work_dir is not None:` branch's body becomes the subclass's
   override of that method, calling `super()` where the branch fell
   through to shared code. `process` is the update branch of today's
   `process`, verbatim.
3. `UpdateMergeManager(MergeManager)` the same; `check` is
   `check_work_dir`'s body; `_distributed` is `_update_worker`'s body;
   `prepare_snapshot` returns `"live"`; `plan` moves whole.
4. The parents lose the branches and the `work_dir = None` attribute. The
   update's second `self.check()` after `plan` stays, in the subclass.
5. `make_manager` in both CLI modules chooses by `args.work_dir`.
6. Tests that built a manager with `work_dir` build the subclass.

**Must stay identical.** For both modes: the sources selected and their
order, each worker's share, the driver's sequence of calls. Local:
`tests/test_update_patterns.py` (15 datasets with an oracle rebuild),
`test_update_merge.py`, `test_update_reconcile.py`, `test_reconcile_task.py`,
`test_merge_task.py`, the chain test. No file under `process/phases/`
changes.

**Docs.** `docs/modules.md` `reconcile_task`, `merge_task`, `cli/update.py`
sections; `docs/update.md` where it names the managers;
DUP-3.11 in the to-do files (a note: update mode is now a
subclass).

**Not verifiable locally.** `lux update` end to end on databox_dev (the
#633 test).

**Size.** About 200 lines moved, 60 removed. Half a day to a day.

#### The same item in assessment 2026-12-25, structure: P18. Build mode and update mode in `ReconcileManager` and `MergeManager`

- **Ids:** `P18` (assessment structure), `AR7` (assessment architecture)
- **Status:** Awaiting Rob's decision at AR7 (architecture), its duplicate: build and update managers as subclasses. Not implemented: there is no `UpdateReconcileManager` or `UpdateMergeManager` on main. One of the two is implemented, and where they differ AR7 is followed.
- **Priority:** 2
- **Source says it needs:** Decided at AR7; AR7's own order is before DUP-3.11's `RecordPhaseManager`.

**Duplicate of AR7 (architecture fragment); not implemented separately.**
Kept because Rob asked for every finding in full. Where the two differ,
AR7 is followed.

**Now.** `process/tasks/reconcile_task.py` reads `self.work_dir` at
`:151-153`, `:186`, `:203`, `:249-250`, `:260`, `:265`, `:272`, `:291-292`,
`:338-348`; `process/tasks/merge_task.py` at `:101-102`, `:139`,
`:153-155`, `:182`, `:196`, `:206`, `:239`, `:269`, `:280-287`. Each
`if self.work_dir:` is the update's path: no finishing steps, the changed
records sliced as `[n::max_workers]` instead of a datacache slice
(`reconcile_task.py:249-260`, read), the plan from `to_merge.txt`, always
the live idmap. `update/` already has one class per step (`UpdateStep`).

**Problem.** Two managers each hold two programs, chosen by one attribute
at eight or nine places. A change to a build's reconcile has to be read
past the update's branches, and the reverse.

**Proposed.** `UpdateReconcileManager(ReconcileManager)` and
`UpdateMergeManager(MergeManager)` in the same two files, overriding the
methods that branch (`maybe_add`, `check`, `_distributed`, `finish` in
reconcile; `check`, `plan`, `_distributed`, `prepare_snapshot` in merge);
the base classes lose every `work_dir` test. `cli/reconcile.py` and
`cli/merge.py` pick the class by `--work-dir`.

**Benefit.** A build's manager and an update's can each be read alone.

**Risk: L.** No record changes: the same calls reach `reconcile_slice` and
`merge_slice`. `tests/test_reconcile_task.py`, `test_merge_task.py`,
`test_update_reconcile.py`, `test_update_merge.py` and the
`tests/update_patterns/` oracle cover both modes.

**Decision.** This finding is also the architecture section's proposal C
(build and update as subclasses), which is item AR7 there. It is written out here because Rob asked
for every finding in full; **one** of the two is implemented, and where they
differ the architecture section's is the one to follow. Approve there.

#### Task P18. `UpdateReconcileManager`, `UpdateMergeManager`

**After / decision.** A duplicate of AR7 (the architecture section's
proposal C). Do **that** task, not this one, if both are approved; this entry is the
structure side's statement of the same work, for a reader of this file.

**Files and symbols.** `process/tasks/reconcile_task.py`: `ReconcileManager`
(`__init__`, `maybe_add`, `check`, `_distributed`, `finish`).
`process/tasks/merge_task.py`: `MergeManager` (`__init__`, `check`, `plan`,
`prepare_snapshot`, `_distributed`). `cli/reconcile.py`, `cli/merge.py`,
`process/update/` (whatever builds the managers for an update).

**Confirm first.** `grep -n "work_dir" lux_pipeline/process/tasks/
reconcile_task.py lux_pipeline/process/tasks/merge_task.py`: every branch;
sort them by method. `grep -rn "ReconcileManager(\|MergeManager("
lux_pipeline tests`: every constructor site.

**Steps.**
1. Tests exist for both modes (`tests/test_reconcile_task.py`,
   `test_merge_task.py`, `test_update_reconcile.py`, `test_update_merge.
   py`, `test_update_patterns.py`); they pass before and after with only
   the class name changed where a test builds an update's manager.
2. The subclasses in the same files, each overriding the methods that
   branch; the base classes lose every `work_dir` test and reject a
   `--work-dir` argument.
3. The CLI handlers and `process/update/` pick the class.

**Must stay identical.** The arguments each manager passes to
`reconcile_slice` / `merge_slice`; the refusals and their messages.

**Docs.** `docs/modules.md` "`process/tasks/reconcile_task.py`,
`cli/reconcile.py`", "`process/tasks/merge_task.py`, `cli/merge.py`",
"`cli/update.py`, `process/update/`".

**Not verifiable locally.** The update test on databox_dev.

**Size.** 1 day.

### AR5a. `Source(dict)`

- **Ids:** `AR5a` (assessment architecture; from arch A)
- **Status:** Awaiting Rob's decision: D1 (`Source`: a `dict` subclass, a wrapper, or leave; recommended `class Source(dict)` in `config.py`) and D2 (workers keep building every source, recommended, with the cost measured in AR5a; or build lazily); both sections are below. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR3 (the chain test is its check). ART-1 is merged (#703), so `config.py` is free of it. `Config` gains a class. Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`); `process/tasks/_task_manager.py`: AR6a, AR5a (one debug line), then DUP-3.11's helpers; `records.py`: INF-1, AR5a, IN35, IN36; `web/app.py`, `web/state.py`: AR5a (`state.py`), IN39.

**Proposal** (kind: move; risk: M; base class: `Config` gains a class):

**Now.** A source is a plain dict filed by `Config.handle_config_record`
(`config.py:396-398`). `Config.instantiate` (`:973-1014`) writes its built
components and `cfg["all_configs"] = self` into the same dict and rebuilds
on every call, so three callers guard "once" themselves:
`records.instantiate_source` (`records.py:79-89`),
`web/state.AppState.build_all` (`web/state.py:76-88`),
`cli/testinstall.check_components` (`testinstall.py:180-189`).

**Problem.** CLAUDE.md's rule 4 ("Several dicts with the same keys handed
from function to function are one class not yet written") describes the
dict exactly. The build-once rule has three copies.

**Proposed.** `class Source(dict)` in `config.py`: `configs`, `group`
(`internal` / `external` / `results`), `name`; `build()` (today's
`Config.instantiate` body; a built source is not built again; returns
`self`); `built`. `handle_config_record` files a `Source`.
`Config.instantiate` and `records.instantiate_source` are deleted and their
callers call `cfgs.source_config(name).build()` (`config.py:786-790`,
`records.py:88`, `testinstall.py:189`, `sources/wikidata/uploader.py:371`,
`cli/show.py` three sites, `artifacts/indexes.py:169`, `web/state.py:74`);
`instantiate_all` is a loop of `build()`. `build()` still sets
`self["all_configs"]`: its 49 readers do not change in this PR (AR18).

**Benefit.** One build-once rule; a home for a source's methods; the web
and AR3's fixture build a source the way a worker does.

**Risk: M.** Configuration loading and construction only; no loop edited;
the same components in the same order. To watch: 12 test lines file a
plain dict as a source (`tests/test_reconcile_task.py` ×4 and six other
files); `type(rec) is dict` (`config.py:362, 370`) runs before filing and
is not affected.

**Decision.** D1 and D2.

**Decision D1. `Source`: a `dict` subclass, a wrapper, or nothing (AR5)**

| Option | Cost | Gives |
|---|---|---|
| **(a) `class Source(dict)`** (recommended) | About 150 lines over 11 files. Every `cfg["recordcache"]`, `cfg["name"]`, `cfg["namespace"]` read stays as it is, the loops included. 12 test lines that file a plain dict as a source change. | One `build()` in place of three build-once guards; `Config.instantiate` and `records.instantiate_source` go; a home for a source's methods. |
| (b) a wrapper holding the dict | The loops read `cfg[...]`: they would have to change (not allowed), or the wrapper needs `__getitem__` forwarding (a shim). | Nothing (a) does not. |
| (c) leave | None. | The three guards and the 49 `all_configs` reads stay. |

Unblocks: AR5a, AR5b; later, `all_configs` as an attribute, so
`config_store.py`'s "never the live dict" warning and
`ArtifactRecord.sha256`'s strip can go. Not needed by AR1 to AR4.
Sub-decision: `Source` in `config.py` (recommended: beside `Config`, no new
import) or `lux_pipeline/source.py`.

**Decision D2. Do workers keep building all 31 sources? (AR5)**

Every worker calls `runtime.get_configs()` and so `instantiate_all`
(`process/tasks/_task_manager.py:179-181`): every datacache and recordcache
of every configured source is constructed, whether the phase reads the source
or not. The cost is not measured.

| Option | Cost | Risk |
|---|---|---|
| **(a) keep, and measure** (recommended) | One debug line with the seconds `instantiate_all` took in the worker start (inside AR5a, outside any `timer.stage`). | None. |
| (b) build a source on first component access | `Source.__getitem__` would build lazily: connections open at a different moment, and a missing class is found mid-phase, not at start. | M: changes when a worker fails. |

Unblocks nothing; it closes the question so AR5a is not held up by it.
Revisit (b) only if the measurement shows more than a few seconds a worker.

**Task** (`Source(dict)` (move)):

**After.** AR3 and ART-1 merged. Waits on D1, D2.

**Files and symbols.** `config.py`: `handle_config_record` (the `filed`
branch), `instantiate`, `instantiate_all`, `build_component`,
`give_networkmap`, `source_config`. `records.py`: `instantiate_source`.
`web/state.py`: `AppState.build_all`. `cli/testinstall.py`:
`check_components` (or where CLI-1 left it). `cli/show.py` (three calls).
`artifacts/indexes.py` (one). `sources/wikidata/uploader.py` (one).
`process/tasks/_task_manager.py`: `_run_worker`.

**Confirm first.**
- `grep -rn "\.instantiate(\|instantiate_source(" lux_pipeline tests --include=*.py | grep -v "def "`:
  config 3, records 1, show 3, testinstall 1, indexes 1, wikidata/uploader
  1, web/state 1; tests: `test_config_components` 1, `test_config_records`
  3, `test_marklogic_no_cache` 1, `test_records` 3,
  `test_show_judgments_rules` 1.
- `grep -rnE "\.(internal|external|results)\[[^]]+\] = " tests`: 12 lines
  in 7 files.
- `grep -n "type(.*) is dict\|is not dict" lux_pipeline/config.py lux_pipeline/config_store.py lux_pipeline/artifacts/record.py`:
  read each; note any a `Source` can reach.

**Steps.**
1. Tests first (`tests/test_config_components.py`): a filed source is a
   `Source` and a `dict`; `build()` twice returns the same component
   objects; `built`; `group`; `json.dumps` of an unbuilt `Source` equals
   that of its record; a failing component raises as `instantiate` did,
   with the same log line.
2. `class Source(dict)`: `__init__(self, record, configs=None,
   group=None)`; `name` property; `build()` = `instantiate`'s body from the
   path resolution to the component loop, verbatim, guarded by `built`;
   still sets `self["all_configs"]`.
3. `handle_config_record` files `Source(rec, configs=self, group=typ)` for
   the three source types.
4. Delete `Config.instantiate` and `records.instantiate_source`; change
   every caller to `cfgs.source_config(name).build()` (check what
   `source_config` returns for a results record; if it does not cover
   results, the caller reads `cfgs.results[name]`). `instantiate_all`: three
   loops of `.build()` in today's order.
5. `AppState.build_all` and `check_components`: loops of `build()`, keeping
   the lock and the carry-on-past-a-failure.
6. The 12 test lines file a `Source`.
7. A debug log line in `_run_worker` with the seconds `instantiate_all`
   took (D2); not inside any `timer.stage`.

**Must stay identical.** The components built, their order, the exceptions.
`tests/test_build_chain.py` and `tests/test_update_patterns.py` unchanged
and green. `git diff --stat main -- lux_pipeline/process/phases` is empty.

**Docs.** `docs/modules.md` `config.py` ("A source's components") and
`records.py` sections; `docs/codebase.md` "Where new code goes" (a row for
`Source`).

**Not verifiable locally.** `LUX_BASEPATH=../pipeline-configs/system lux
config check` locally; on databox_dev `lux testinstall`, `lux counts`, and
the `instantiate_all` seconds from one worker's log.

**Size.** About 150 lines over 11 files. 4 to 6 hours.

### AR5b. `Config.global_reconciler`

- **Ids:** `AR5b` (assessment architecture; from arch A)
- **Status:** Awaiting Rob's decision: D1 (`Source`: a `dict` subclass, a wrapper, or leave; recommended `class Source(dict)` in `config.py`) (see AR5a); and that tests set the merged reconciler on `cfgs`, not on a mapper. Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR5a. BASE CLASS (`Mapper`, the `Reconciler` orchestrator and `Collector` each lose an attribute for a property). Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`); `process/base/mapper.py`, `process/reconciler.py`, `process/collector.py`: IN1 (`mapper.py`), AR5b, IN35 (`reconciler.py`: `enable_debug`).

**Proposal** (kind: move; risk: L; base class: **yes**):

**Now.** `instantiate_all` builds internal, external, then results
(`config.py:784-790`), and three constructors read the merged results'
reconciler before it exists:

```python
# process/base/mapper.py:126; process/reconciler.py:30; process/collector.py:17
self.global_reconciler = self.configs.results["merged"].get("reconciler", None)
# process/base/mapper.py:326-327; process/reconciler.py:60-61; process/collector.py:112-113
if self.global_reconciler is None:
    self.global_reconciler = self.configs.results["merged"]["reconciler"]
```

So every internal and external mapper is built with `global_reconciler`
None, and each of the three classes re-fetches it on first use.

**Problem.** The cross-source dependency every mapper has is a
construction-order accident with three copies of its workaround; a fourth
class that needs it will copy it again.

**Proposed.** `Config.global_reconciler`: a property,
`self.results["merged"].get("reconciler")`. `Mapper`, `Reconciler` and
`Collector` lose the attribute and the lazy block and gain a read-only
property of the same name returning `self.configs.global_reconciler`, so
the method bodies that use `self.global_reconciler` do not change.

**Benefit.** The dependency has a name and one place.

**Risk: L.** The reconciler object used is the same one the lazy block
fetched, so reconcile output does not change. Six test files assign
`global_reconciler` on an instance: they set
`cfgs.results["merged"]["reconciler"]` instead.

**Decision.** D1. **BASE CLASS**: `Mapper`, `Reconciler` (the orchestrator)
and `Collector` each lose an attribute for a property.

**Task** (`Config.global_reconciler` (move) **BASE CLASS**):

**After.** AR5a merged.

**Files and symbols.** `config.py`. `process/base/mapper.py`:
`Mapper.__init__`, `trash_different_from`. `process/reconciler.py`:
`Reconciler.__init__`, `reconcile`, `diff_origin`. `process/collector.py`:
`Collector.__init__`, `collect`.

**Confirm first.**
- `grep -rn "global_reconciler" lux_pipeline --include=*.py`: 13 lines in
  the three files; none in `sources/`.
- `grep -rn "global_reconciler" tests`: 13 lines in 6 files
  (`test_pairs.py` 7).

**Steps.**
1. Test first: on the fixture installation after `instantiate_all`, every
   mapper's `global_reconciler` is `cfgs.results["merged"]["reconciler"]`.
2. `Config.global_reconciler`: `return self.results["merged"].get("reconciler")`.
3. In each of the three classes: remove the assignment in `__init__` and
   the two-line lazy block; add a read-only property `global_reconciler`
   returning the `Config`'s (`Reconciler` holds it as `self.config`). No
   other line of `reconcile`, `collect` or `trash_different_from` changes.
4. The six test files set `cfgs.results["merged"]["reconciler"]` where they
   assigned to an instance; a stub `cfgs` gains a `global_reconciler`
   attribute.

**Must stay identical.** Reconcile output. Local: the chain test (its
different-from case runs `trash_different_from` and the collector).
databox_dev: `lux reconcile --source ycba --no-finish`, assertion files
within main's run-to-run spread (about 30 lines in 166k).

**Docs.** `docs/modules.md` `config.py` section.

**Not verifiable locally.** The ycba comparison.

**Size.** About 30 lines. Two hours.

### AR6a. `TaskManager.check` and `run_workers`

- **Ids:** `AR6a` (assessment architecture; from arch B)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). **BASE CLASS** (`TaskManager`: a hook and a renamed body). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR3. BASE CLASS. Shares files with other items (merge in this order, never two open together): `process/tasks/_task_manager.py`: AR6a, AR5a (one debug line), then DUP-3.11's helpers; `process/tasks/reconcile_task.py`, `merge_task.py`: INF-1, AR6a, AR7, then DUP-3.11's `RecordPhaseManager`.

**Proposal** (kind: move; risk: L; base class: **yes**):

**Now.** Five managers have a `check()` (`reconcile_task.py:196`,
`merge_task.py:148`, `export_task.py:243`, `refetch_task.py:68`,
`validate_task.py:96`); download, load, harvest, upload and index have
none. Each of the five calls it from its own `process`, first, before its
destructive set-up; `TaskManager.process` (`_task_manager.py:300-315`) does
not call it.

**Problem.** A manager cannot be asked "would you run" in a uniform way,
and five cannot be asked at all. AR6c needs both.

**Proposed.** `TaskManager.check(self)`: a documented no-op hook ("raise
`ValueError` before any worker starts"). The body of today's
`TaskManager.process` moves to `run_workers(engine, prefix, view)`;
`process` becomes `self.check(); return self.run_workers(...)`. The five
managers that override `process` keep their own `self.check()` where it is
and call `self.run_workers(...)` where they call `super().process(...)`
today.

**Benefit.** Every manager has a `check`, called once, at the same moment
as now.

**Risk: L.** No manager's `process` changes its order of statements, only
the name of one call. (The review's correction: today every manager calls `self.check()` *before*
`clear_stale()`, `release_claims()`, `new_update_token(...)` and `prepare_snapshot()`
(`process/tasks/reconcile_task.py:352-356`, `merge_task.py:282-288`, `export_task.py:404-407`),
and `super().process` comes after them. Checked from the base, a refused run would first delete
the last run's files and mint a token; hence the `run_workers` split, not a `check()` moved into
`TaskManager.process`.)

**Decision.** **BASE CLASS**: `TaskManager` (a hook and a renamed body).

**Task** (`TaskManager.check` and `run_workers` (move) **BASE CLASS**):

**After.** AR3 merged.

**Files and symbols.** `process/tasks/_task_manager.py`:
`TaskManager.process`. The managers that override `process`:
`reconcile_task.py`, `merge_task.py`, `export_task.py`, `refetch_task.py`,
`validate_task.py`, and any other the grep finds.

**Confirm first.**
- `grep -n "super().process(" lux_pipeline/process/tasks/*.py`: every site.
- `grep -n "self.check()" lux_pipeline/process/tasks/*.py`: reconcile 2,
  merge 2, export 1, refetch 1, validate 1.
- Read each overriding `process`: `self.check()` comes before
  `clear_stale`, `release_claims`, `new_update_token`, `prepare_snapshot`.
  **This order must not change.**

**Steps.**
1. Tests first (`tests/test_task_engines.py`): a manager with no `check`
   runs; a manager whose `check` raises starts no worker; for
   `ReconcileManager` and `MergeManager`, a raising `check` leaves the
   previous run's files in place and mints no token (patch `clear_stale`
   and `new_update_token` to record calls).
2. `TaskManager.check(self)`: `pass`, docstring "raise `ValueError` before
   any worker starts".
3. Rename the body of `TaskManager.process` to `run_workers(engine, prefix,
   view)`; `process` becomes `self.check(); return self.run_workers(engine,
   prefix, view)`.
4. In each overriding `process`, replace `super().process(` with
   `self.run_workers(`. Nothing else in those methods changes.

**Must stay identical.** The order of statements in every manager's
`process`: its diff is one identifier per `super().process` call. The chain
test and `tests/test_update_patterns.py` green.

**Docs.** `docs/modules.md` `process/tasks/_task_manager.py` section.

**Not verifiable locally.** Nothing (Ray with `LUX_TEST_RAY` set).

**Size.** About 25 lines. Two hours.

### IN9. The build's artifact checks on `ArtifactCache` and `Runs`

- **Ids:** `IN9` (assessment architecture; from CLI-2)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** ART-1 is merged (#703). Shares files with other items (merge in this order, never two open together): `artifacts/cache.py`, `artifacts/artifact.py`: ART-1, IN9, IN10, IN11; `cli/build.py`: AR6b, IN9, AR6c; `progress.py`: AR6b, AR10, IN9 (`Runs.previous_build`).

**Proposal** (kind: move; risk: L; base class: no):

CLI-2. After ART-1.

**Now.** `cli/build.py:122-276`: `made_by_phases`, `check_artifacts`,
`artifact_versions`, `MAPPING_STORES`, `full_clear`, `previous_build`,
`mapping_changes`, `check_mapped_versions`; six take `cfgs` only to reach
`cfgs.artifacts_cache` or `cfgs.log_dir`. `tests/test_artifact_levels.py`
and `test_cli_build.py` import them from the CLI module.

**Problem.** Rules about artifacts and runs live in a command; anything
else that needs them (AR6c's `ready`, the web) imports `cli/`.

**Proposed.** `ArtifactCache.build_problems(made_here=(),
skip_indexes=False) -> (errors, warnings, noted)`;
`ArtifactCache.made_by_phase()`; `ArtifactCache.versions(content_for=())`
with `MAPPING_STORES` in `artifacts/stores/base.py` beside
`content_digest`; `ArtifactCache.mapping_changes(before, now)`;
`Runs.previous_build(exclude=None)` in `progress.py`. Where a rule is about
one artifact it is a method of ART-1's `Artifact`. The handler keeps
logging, the raise, `full_clear`, `check_mapped_versions`' message and
`--force`.

**Benefit.** The build's refusal rules are testable without the CLI.

**Risk: L.** The checks run before the first phase; what a build refuses
and the text it logs are pinned (`tests/test_cli_build.py:407-540`).

**Decision.** None.

**Task** (The build's artifact checks on `ArtifactCache` and `Runs` (move)):

**After.** ART-1 merged.

**Files and symbols.** `cli/build.py`: `made_by_phases`, `check_artifacts`,
`artifact_versions`, `MAPPING_STORES`, `previous_build`, `mapping_changes`,
`check_mapped_versions`, `full_clear`. `artifacts/cache.py`,
`artifacts/artifact.py`. `artifacts/stores/base.py`: `content_digest`.
`progress.py`: `Runs`.

**Confirm first.** Read ART-1's diff: did it move any of these already?
`grep -rn "build\.\(check_artifacts\|artifact_versions\|previous_build\|mapping_changes\|made_by_phases\|MAPPING_STORES\)" tests lux_pipeline`.

**Steps.** Tests first: the cases in `tests/test_artifact_levels.py` and
`test_cli_build.py` that import these from `cli.build` call the new
methods. Then `ArtifactCache.build_problems(made_here=(),
skip_indexes=False)`, `made_by_phase()`, `versions(content_for=())`,
`mapping_changes(before, now)`; `MAPPING_STORES` in
`artifacts/stores/base.py`; `Runs.previous_build(exclude=None)`. The
handler keeps logging, the `ValueError`, `--force`, `full_clear` and
`check_mapped_versions`' message.

**Must stay identical.** What a build refuses and the text it logs
(`tests/test_cli_build.py:407-540`, `test_artifact_levels.py`).

**Docs.** `docs/modules.md` `cli/build.py`, `artifacts/`, `progress.py`.

**Not verifiable locally.** `lux build --dry-run` on databox_dev.

**Size.** About 150 lines moved. Three to four hours.

### IN17. `SheetReader`; the generator owns the tabs

- **Ids:** `IN17` (assessment architecture; from ART-2)
- **Status:** Awaiting Rob's decision: the generator owns the sheet's parsers; the credentials class in `process/network/`. Recommended: yes; yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** Nothing before it. "Which checker wins" stays with DUP-3.10 (outstanding).

**Proposal** (kind: move; risk: L; base class: no):

ART-2.

**Now.** `process/sheets.py:110-338` `SheetImport` (229 lines) is three
jobs: the format contract (`describe`, `open`, `close`, `read_rows`,
`made_from`), which the Google, Xlsx and Csv subclasses implement; the
five tabs' parsers (`canonical_pairs`, `parse_fixes`, `parse_replacements`,
`parse_places`) with `write_pairs` / `keep` / `fetch`; and
`GoogleSheetImport.client` / `service_account` (110 lines of credentials).
`SheetArtifact.generate` (`artifacts/sheets.py:99-121`) is a thin wrapper;
the tab-to-file knowledge is split between constants in both modules.

**Problem.** A reader of a file format also knows what the sheet's tabs
mean and how Google authenticates.

**Proposed.** (1) `process/sheets.py` keeps readers: `SheetReader` and
`GoogleSheetReader`, `XlsxSheetReader`, `CsvSheetReader`,
`sheet_reader(cfgs, path)`. (2) The parsers, `keep`, `write_pairs`,
`fetch`'s body and the constants move to `SheetArtifact`; `FIX_FIELDS` is
one definition (`artifacts/stores/record_fixes.py:33`). (3)
`GoogleCredentials(cfgs)` in `process/network/google.py`.

**Benefit.** Three subjects in three places; DUP-3.10's constant note
closed.

**Risk: L.** The five files are byte-identical if the parsers move
unchanged. "Which checker wins" (**already planned as DUP-3.10**'s sheets
bullet) is not decided here.

**Decision.** The generator owns the parsers (recommended: yes); the
credentials class in `process/network/` (recommended: yes).

**Task** (`SheetReader`; the generator owns the tabs (move)):

**After.** None. Waits on IN17's decision.

**Files and symbols.** `process/sheets.py`: `SheetImport`,
`GoogleSheetImport`, `XlsxSheetImport`, `CsvSheetImport`, `SHEET_FILES`,
`EMPTY`, `PLACES_TABLE`, `FIX_FIELDS`. `artifacts/sheets.py`:
`SheetArtifact`, `TAB_FILES`. `artifacts/stores/record_fixes.py`:
`FIX_FIELDS`. New `process/network/google.py`.

**Confirm first.** `grep -n "^class \|    def " lux_pipeline/process/sheets.py`;
`grep -rn "SheetImport\|FIX_FIELDS\|SHEET_FILES\|TAB_FILES" lux_pipeline tests`.

**Steps.** Test first: for `tests/sheet_fixtures.py`'s sheet, the five
files `SheetArtifact.generate` writes are saved from main and compared
byte for byte after. Then: readers stay in `process/sheets.py` (renamed
`SheetReader` and subclasses; `sheet_reader(cfgs, path)`); parsers, `keep`,
`write_pairs`, `fetch`'s body and the constants to `SheetArtifact`;
`self.bad` becomes `self.left_out`; `FIX_FIELDS` once;
`GoogleCredentials(cfgs)` with `service_account_path`, `oauth_paths`,
`write_secret`, `credentials()`, `service_account(key)`.
`tests/test_sheets_portal.py`'s `Memory(SheetImport)` becomes a
`SheetReader` handed to a `SheetArtifact`.

**Must stay identical.** The five files; the `left_out` rows. Which
checker wins (DUP-3.10) is not changed.

**Docs.** `docs/modules.md` "`process/sheets.py`, `artifacts/sheets.py`",
`process/network/`; `docs/artifacts.md` item 4.

**Not verifiable locally.** A real Google sheet: `lux artifact
google_sheets` on databox_dev, files equal to the previous make.

**Size.** About 330 moved. Most of a day.

### IN18. `AiResults`: `LeftOut`, `how()`, the tail functions

- **Ids:** `IN18` (assessment architecture; from ART-3)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After IN15 (ART-1 is merged, #703). Shares files with other items (merge in this order, never two open together): `artifacts/ai.py`: IN15, IN18.

**Proposal** (kind: move; risk: L; base class: no):

ART-3.

**Now.** `artifacts/ai.py:459-500`: `generate` picks dump, full pull or
update by six conditions on `params` and the previous file's `meta`;
`full_pull` / `update` (`:504-629`) carry `state = {"counts", "kept"}`
through `_leave_out` (`:451-455`) with 45-line nested closures. The tail:
`ai_store(configs, name)` (`:872`), `describe` (`:894`), `ai_artifacts` /
`values_for` (`:861, 881`), `at_confidence` / `min_confidence_problems`
(`:839-856`) called identically by both processors.

**Problem.** The mode choice cannot be tested alone; state travels as a
dict; four module functions are methods of classes that exist.

**Proposed.** `LeftOut` (counts, kept, `add`, `meta()`, `stats()`,
`from_meta`); `AiResults.how(previous_meta)` returning `("dump", path)` /
`("full", why)` / `("update", None)`; `AiStore.opened(configs, name)`
classmethod and `AiStore.describe` static; `AiResults.configured(configs)`
and `values_for(configs, uris)` classmethods;
`AiProcessor.at_confidence(values)` and a `minConfidence` check in
`AiProcessor.record_problems`. `records.py:560-567` and `cli/show.py:100`
updated.

**Benefit.** The six conditions get a table-driven test.

**Risk: L.** File and meta unchanged if `LeftOut.meta()` writes the same
two keys.

**Decision.** None. After ART-1.

**Task** (`AiResults`: `LeftOut`, `how()`, the tail functions (move)):

**After.** ART-1 and IN15 merged.

**Files and symbols.** `artifacts/ai.py`: `AiResults.generate`,
`full_pull`, `update`, `_leave_out`; `ai_store`, `describe`,
`ai_artifacts`, `values_for`, `at_confidence`, `min_confidence_problems`;
`AiStore`, `AiProcessor`. `artifacts/ai_links.py`, `ai_classes.py`.
`records.py` (`Journey.ai_values`), `cli/show.py`.

**Confirm first.** `grep -rn "ai_store\|values_for\|ai_artifacts\|at_confidence\|min_confidence_problems" lux_pipeline tests`.

**Steps.** Tests first: `AiResults.how(previous_meta)` for each of the six
conditions (table-driven); `LeftOut.meta()` writes the same two keys as
today's `state`. Then the classes and classmethods of IN18;
the four module functions deleted and their callers changed.

**Must stay identical.** The store file and its meta for
`tests/test_artifact_ai.py`'s fixtures.

**Docs.** `docs/modules.md` "`artifacts/ai.py`..."; `docs/ai-artifacts.md`
if it names `at_confidence`.

**Not verifiable locally.** A pull from the real CHAI database (the local
Postgres `chai` database is the test, never the RDS).

**Size.** About 150 lines. Half a day.

### IN19. `ParentResolver`

- **Ids:** `IN19` (assessment architecture; from ART-4)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** Nothing.

**Proposal** (kind: move; risk: L; base class: no):

ART-4.

**Now.** `artifacts/places.py:237-326`: `resolver()` opens datacaches and
label indexes, defines `close`, `split`, `find`, `wikidata_tgns`, `resolve`
as closures over eight variables, and returns `(resolve, counts, close)`.

**Problem.** Three closures over shared state are a class; the indexes are
closed by a hand-written try/except calling a function not yet returned.

**Proposed.** `ParentResolver(generator)` in `places.py`: `__init__` opens
nothing; `__enter__` / `__exit__` open and close the label indexes; `find`,
`wikidata_tgns`, `resolve` (memoised) methods; `split` static.

**Benefit.** The resolver can be tested with a fake index; the close is
guaranteed.

**Risk: L.** The `place_parentheticals` table must be equal.

**Decision.** None.

**Task** (`ParentResolver` (move)):

**After.** None.

**Files and symbols.** `artifacts/places.py`: `resolver`, `generate`.

**Confirm first.** `grep -n "        def \|return resolve" lux_pipeline/artifacts/places.py`:
five inner functions, one return of three.

**Steps.** Test first: `tests/test_place_parentheticals.py` unchanged and
green; add one that the label indexes are closed after an exception inside
the `with`. Then `ParentResolver(generator)`: `__init__` opens nothing;
`__enter__` / `__exit__`; `find`, `wikidata_tgns`, `resolve` (memoised in
`self.done`), `split` static; `generate` uses `with self.resolver() as
resolve:`.

**Must stay identical.** The `place_parentheticals` table for the fixture.

**Docs.** One phrase in `docs/modules.md`'s rules section.

**Not verifiable locally.** `lux artifact place_parentheticals` on
databox_dev: file md5 equal to the previous make from the same inputs.

**Size.** About 100 lines, one file. Two to three hours.

### IN20. `Uris`, inherited by `Config`

- **Ids:** `IN20` (assessment architecture; from CFG-1)
- **Status:** Awaiting Rob's decision: D4 (`Uris` inherited by `Config`, recommended; a held object with four loop lines edited, which needs Rob's exception to CLAUDE.md; or leave); section below. **BASE CLASS** (`Config` gains a base). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR5b. BASE CLASS. May be split in two PRs (the class; the test stubs). Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`).

**Proposal** (kind: move; risk: M; base class: **yes**):

CFG-1.

**Now.** `config.py:528-735`: 14 methods, 208 lines (`is_qua`,
`make_qua`, `split_qua`, `split_curie`, `fix_identifier`,
`class_fix_identifier`, `pre_split_fix_uri`, `build_match_index`,
`_finish_split`, `_split_uri_scan`, `split_uri`, `canonicalize`,
`rewrite_uri`, `_canonicalize`), with `match_at_start`, `MATCH_PREFIX`,
`CONTROL_CHARS` (`:18-35`). State: `_match_pairs` (`:215`), `_canon_cache`
(`:221`) and `_class_fixers`, never declared, made by
`self.__dict__.setdefault("_class_fixers", {})` (`:602`).
`tests/test_config_store.py:167-169` resets two of them by hand.

**Problem.** `Config` has two subjects. 29 test files hand-write the qua
and split methods, most without `make_qua`'s parent-type folding.

**Proposed.** `lux_pipeline/uris.py`, `class Uris`: the 14 methods
verbatim, the three module names, `__init__` declaring the three pieces of
state, `rebuild()` (today's `build_match_index`, also clearing
`_canon_cache`). `class Config(Uris)`. `Uris.of(ok_record_types,
parent_record_types, sources=(), other_external_matches=(),
external_uri_rewrites=None)` builds one with no `Config`; the 29 test
files' stubs use it. No call site of the 14 methods changes; no loop line
changes.

**Benefit.** `config.py` has one subject left; tests use the pipeline's key
format.

**Risk: M.** `canonicalize` and `split_uri` run on every record in
reconcile, merge and reidentify. The methods move verbatim and resolve
through one more class in the MRO. A test whose stub skipped the
parent-type folding may see its keys change: the PR lists each.

**Decision.** D4. **BASE CLASS**: `Config` gains a base. May be split in
two PRs (the class; the test stubs).

**Decision D4. `Uris` out of `Config`, and the four loop lines (IN20)**

The structure review looked at this and wrote "Not worth it now"
(STRUCT-NOTES): about 75
call sites, five in the protected files, and a delegating method would be a
shim. The new evidence is on the test side: 29 test files carry hand-written
copies of `make_qua` / `split_qua` / `split_uri` / `is_qua`, most without
the parent-type folding `make_qua` does (`config.py:533-542`), so a test's
keys can differ from the pipeline's. The count in the loops is four, and
they are inside the loops.

| Option | Cost | Gives |
|---|---|---|
| **(a) `class Uris` in `uris.py`; `class Config(Uris)`** (recommended) | About 230 lines moved, no call site changes, no loop line changes. Tests build `Uris.of(...)` in place of their stubs. | `config.py` about 790 lines; one real implementation in tests; `_class_fixers` declared; `rebuild()` in place of two private attributes reset by hand. The methods stay in `Config`'s namespace. |
| (b) `cfgs.uris.make_qua(...)`: a held object, every caller renamed | The above, plus about 100 call-site edits and **four lines inside the verbatim loops** (a receiver rename, no logic). Needs Rob's explicit exception to CLAUDE.md's rule. | `Config`'s namespace loses 14 names. |
| (c) leave | None. | The 29 stub files stay. |

Recommended (a) now; (b) is a later rename Rob can approve or not, and (a)
does not make it harder. The reviewer recommended (b). Unblocks: IN20.

**Task** (`Uris`, inherited by `Config` (move) **BASE CLASS**):

**After.** AR5b merged. Waits on D4. May be two PRs: (a) the class, (b)
the test stubs.

**Files and symbols.** `config.py`: `match_at_start`, `MATCH_PREFIX`,
`CONTROL_CHARS`, the 14 methods from `is_qua` to `_canonicalize`,
`_match_pairs`, `_canon_cache`, `_class_fixers`. New `lux_pipeline/uris.py`.
`process/utils/uricache.py` (stays).

**Confirm first.**
- `grep -n "    def is_qua\|    def _canonicalize" lux_pipeline/config.py`:
  the range.
- `grep -rn "build_match_index\|_match_pairs\|_canon_cache\|_class_fixers" lux_pipeline tests`.
- `grep -rln "def make_qua\|def split_qua\|def split_uri\|def is_qua" tests`:
  29 files.

**Steps.**
1. New `tests/test_uris.py` first: the split / canonicalize / qua cases
   moved from `tests/test_config_store.py`, run against `Uris.of(...)`;
   `make_qua` folds a parent type; `rebuild()` picks up a changed `matches`
   and clears the canonical cache.
2. `uris.py`: `class Uris` with `__init__` (the three pieces of state),
   the methods verbatim, `rebuild()`, `Uris.of(...)`, which sets the
   attributes the methods read (`internal`, `external`, `results`,
   `ok_record_types`, `parent_record_types`, `other_external_matches`,
   `external_uri_rewrites`, `component_path`).
3. `class Config(Uris)`; `Uris.__init__(self)` in `Config.__init__`;
   `global_keys` stays on `Config`.
4. `build_match_index` → `rebuild` at every caller; the hand reset in
   `tests/test_config_store.py:167-169` becomes `c.rebuild()`.
5. (Part b) In each of the 29 files the stub configuration inherits `Uris`
   or holds one, and its hand-written methods go. Five files at a time.
   Where a test's expected keys change, list it in the PR with the old and
   new key; do not change production code.

**Must stay identical.** Every URI split and canonical form.
`git diff --stat main -- lux_pipeline/process/phases` empty. Local:
`tests/test_config_store.py`, `test_untrusted_input.py`, the chain test.
databox_dev: `mapcmp2.py` on all sources (identical files); `lux reconcile
--source ycba --no-finish` within main's spread.

**Docs.** `docs/modules.md` `config.py` (the URI paragraph moves to a new
`uris.py` section); `docs/codebase.md` code layout;
STRUCT-NOTES, "Looked at and not proposed"
(`Config`: superseded).

**Not verifiable locally.** The two databox_dev comparisons.

**Size.** About 230 lines moved; 29 test files. A day in all.

### IN22. `Config.__init__` in three named steps

- **Ids:** `IN22` (assessment architecture; from CFG-2, LDR-3)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR5a, IN20, IN21 and IN23: last of the `config.py` moves. Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`).

**Proposal** (kind: move; risk: L; base class: no):

CFG-2 / LDR-3.

**Now.** `config.py:154-322`: 166 lines, twelve ordered steps: the
attribute block; the bootstrap `ConfigCache` built by hand (`:223-242`);
find `system` or `base`; env settings; local overrides; `process_base`;
required settings; `settle_settings`; the validator; the main directory's
records; the sub-config loop; the legacy `caches` default;
`derive_index_artifacts`. The order is load-bearing and nothing names it.
`if configcache: pass else:` (`:224-227`) is left from an older signature.

**Problem.** A reader cannot see where one step ends; a change in the
middle risks the order.

**Proposed.** `read_base(configcache)`, `read_stores(configcache)`,
`settle_caches()`, called in order from `__init__`, which keeps the
attribute block and the bootstrap. Bodies verbatim.

**Benefit.** The three stages have names the docs can use.

**Risk: L.** Configuration reading only.

**Decision.** None. The report's optional second step is IN56.

**Task** (`Config.__init__` in three named steps (move)):

**After.** AR5a, IN20, IN21, IN23 merged (last of the `config.py` moves).

**Files and symbols.** `config.py`: `Config.__init__`.

**Confirm first.** Read `__init__` whole; mark where the base record is
found, where the sub-config loop starts, where the `caches` default is
settled.

**Steps.** `read_base(configcache)`, `read_stores(configcache)`,
`settle_caches()`; `__init__` keeps the attribute block and the bootstrap
store and calls the three in order. Invert `if configcache: pass else:`.
Bodies verbatim.

**Must stay identical.** Everything `Config` holds after construction.
Local: `tests/test_config*.py`, `test_local_config.py`,
`test_subconfig_stores.py`, `test_env_settings.py`;
`LUX_BASEPATH=../pipeline-configs/system lux config check`.

**Docs.** `docs/modules.md` `config.py` ("how the configuration is read").

**Not verifiable locally.** Nothing beyond the config check.

**Size.** About 70 lines moved. One hour.

### IN28. `InstallationChecks`

- **Ids:** `IN28` (assessment architecture; from CLI-5)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** CLI-1 is merged (#702). Shares files with other items (merge in this order, never two open together): `cli/testinstall.py`: CLI-1, IN28, AR6c, IN6.

**Proposal** (kind: move; risk: L; base class: no):

CLI-5. After CLI-1.

**Now.** `cli/testinstall.py:118-434`: the handler (318 lines, 21 methods)
is the check runner. `check_pg_tune` (`:340-358`) repeats
`web/api/maintenance.tune_data` (`:31-37`).

**Problem.** The checks can only be run by building a command handler; the
web does so with a fake `Namespace` (IN29).

**Proposed.** `InstallationChecks(cfgs=None, workers=0, spawn=True,
pg_tune=True, on_result=None)` in `cli/testinstall.py` with `run(out=None,
stop_on_fail=True)`; `CommandHandler.process` builds it from `args` with
keywords. `check_pg_tune` and the web's `tune_data` call one function. It
uses CLI-1's `PostgresServer` for the Postgres probe.

**Benefit.** The checks are an object anything can run.

**Risk: L.** `lux testinstall` output unchanged
(`tests/test_testinstall_checks.py`).

**Decision.** None.

**Task** (`InstallationChecks` (move)):

**After.** CLI-1 merged.

**Files and symbols.** `cli/testinstall.py`: `CommandHandler`
(`run_checks`, the `check_*` methods, `check_pg_tune`).
`web/api/maintenance.py`: `tune_data`. `storage/postgres/server.py`
(`PostgresServer`, from CLI-1).

**Confirm first.** Read CLI-1's diff of `cli/testinstall.py`.
`grep -n "    def check_\|def run_checks" lux_pipeline/cli/testinstall.py`.

**Steps.** Tests first: `tests/test_testinstall_checks.py` builds
`InstallationChecks(...)` with keywords; `lux testinstall` output saved
from main and compared. Then `InstallationChecks(cfgs=None, workers=0,
spawn=True, pg_tune=True, on_result=None)` with `run(out=None,
stop_on_fail=True)` holding the `check_*` methods; the handler's `process`
builds one from `args`; `check_pg_tune` and `tune_data` share one function.

**Must stay identical.** `lux testinstall` output and exit status.

**Docs.** `docs/modules.md` "`cli/counts.py`, `testinstall.py`, `list.py`".

**Not verifiable locally.** `lux testinstall` on databox_dev.

**Size.** About 80 lines. Three to four hours.

### IN30. `Uploads`

- **Ids:** `IN30` (assessment architecture; from CLI-3)
- **Status:** Awaiting Rob's decision: the name `Uploads`. Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** Nothing.

**Proposal** (kind: move; risk: L; base class: no):

CLI-3.

**Now.** `cli/upload.py:52-172` (`reads_build`, `upload_names`,
`check_upload` returning a 4-tuple, `build_check`) and
`process/base/uploader.py:139-160, 910-940` (`uploader_class`,
`make_uploader`, `idmap_backups`, `backup_reminder`) all take `(cfgs,
name)`; `after` is read in three places (`upload.py:167`,
`cli/_steps.py:72-73`, `cli/update.py:161-169`). `lux build` runs
`build_check` as a subprocess and `tests/test_idmap_backup.py` imports it
from the CLI module.

**Problem.** The set of upload records has no object; a library rule (the
idmap must be backed up before a build) lives in a command.

**Proposed.** `Uploads(cfgs)` in `process/base/uploader.py`: `names()`,
`select(which=None, all=False)`, `after(step)`, `idmap_backups()`,
`backup_reminder(map_name)`, `reads_build(name)`, `uploader(name,
params)`, `check(name) -> UploadCheck` (a dataclass: `problem`, `stale`,
`dest`, `current`), `build_check(phases) -> (errors, warnings)`.
`list_lines`, `check_lines`, `summary_line` stay in the handler.

**Benefit.** One reader of `after`; the build check importable from
`process/`.

**Risk: L.** The idmap backup's refusal rule moves verbatim.

**Decision.** The name `Uploads`.

**Task** (`Uploads` (move)):

**After.** None.

**Files and symbols.** `cli/upload.py`: `reads_build`, `upload_names`,
`check_upload`, `build_check`. `process/base/uploader.py`:
`uploader_class`, `make_uploader`, `idmap_backups`, `backup_reminder`.
`cli/_steps.py`, `cli/update.py`: `uploads_after`. Callers:
`cli/restore.py`, `cli/pg_maintain.py`, `process/tasks/upload_task.py`
(not read by the reviewers: read it).

**Confirm first.** `grep -rn "make_uploader\|idmap_backups\|backup_reminder\|uploader_class\|build_check\|check_upload\|uploads_after" lux_pipeline tests`.

**Steps.** Tests first: `tests/test_uploads.py` and `test_idmap_backup.py`
call `Uploads(cfgs)`; `after(step)` equals all three present readers for
the fixture's records. Then the class with the methods of IN30; the eight functions deleted; `UploadCheck` replaces the 4-tuple;
`list_lines`, `check_lines`, `summary_line` stay in the handler.

**Must stay identical.** The build's refusal without an idmap backup and
its `--force` (`tests/test_idmap_backup.py`); `lux upload --list` and
`--check` text.

**Docs.** `docs/modules.md` uploader section.

**Not verifiable locally.** `lux upload --build-check` on databox_dev.

**Size.** About 120 lines, 6 modules. Three hours.

### IN31. `ReferenceGraph.update_problems`

- **Ids:** `IN31` (assessment architecture; from CLI-6)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** Nothing.

**Proposal** (kind: move; risk: L; base class: no):

CLI-6.

**Now.** `cli/update.py:83, 99`: `QLEVER_MISSING = "qlever is not on PATH"`
and `if answers and msg.startswith(QLEVER_MISSING)` over
`ReferenceGraph.check()`'s messages.

**Problem.** A reworded message makes every update refuse on a machine
whose QLever server runs elsewhere.

**Proposed.** `ReferenceGraph.update_problems()` in
`storage/qlever/refgraph.py`, with the "it answers, so the binary is not
needed" rule inside; `check_ready` keeps the token check and the raise; the
CLI constant goes.

**Benefit.** No matching on another class's text.

**Risk: L.** When `lux update` refuses is pinned by
`tests/test_cli_update.py`.

**Decision.** None.

**Task** (`ReferenceGraph.update_problems` (move)):

**After.** None.

**Files and symbols.** `cli/update.py`: `QLEVER_MISSING`, `check_ready`.
`storage/qlever/refgraph.py`: `ReferenceGraph.check`, `available`.

**Confirm first.** `grep -rn "QLEVER_MISSING\|is not on PATH" lux_pipeline tests`.

**Steps.** Test first (`tests/test_refgraph.py`): with `qlever` absent
from PATH and a server that answers, `update_problems()` is empty; absent
and not answering, it names both. Then the method; `check_ready` calls it;
the constant goes.

**Must stay identical.** When `lux update` refuses, and the text
(`tests/test_cli_update.py`).

**Docs.** `docs/modules.md` refgraph section.

**Not verifiable locally.** `lux update --dry-run` on databox_dev.

**Size.** About 20 lines. One hour.

### IN32. `pg_maintain`: expiry scope, token date, formatters

- **Ids:** `IN32` (assessment architecture; from CLI-4)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After IN41 (INF-1 is merged, #704). Shares files with other items (merge in this order, never two open together): `cli/pg_maintain.py`: INF-1, IN41, IN32.

**Done since** (PR #704, INF-1): the `_has` / `callable(getattr(idmap, ...))` probes are gone (one `isinstance(idmap, PostgresIdMap)`); `token_date` is `AbstractIdmap.token_date` (`storage/idmap/abstract.py:228`); `keep_missing` is read plainly (`idmap.keep_missing`). Dropped below.

**Proposal** (kind: move; risk: L; base class: no):

CLI-4.

**Now.** `cli/pg_maintain.py`: `expiry_scope` (`cli/pg_maintain.py:235-253`)
assembles `expire_yuids`' keyword arguments from `--namespace` and the
record's `keepMissing`; `_elapsed` (`cli/pg_maintain.py:405`) is a third
duration formatter.

**Problem.** Facts about the idmap (its expiry scope) are in a command.

**Proposed.** `PostgresIdMap.expiry_scope(namespaces=None) -> dict`;
`_elapsed` replaced by `timing_report.fmt_duration` if the format is the
same (SUSPECTED; `tests/test_cli_pg_maintain.py` pins `_elapsed` three
times). With IN41 the expiry calls go through `YuidExpiry`.

**Benefit.** About 40 lines out of the command.

**Risk: L.** Maintenance only. The scope handed to expiry must be equal.

**Decision.** None. The single byte formatter is IN59.

**Task** (`pg_maintain`: expiry scope, token date, formatters (move)):

**After.** IN41 merged.

**Files and symbols.** `cli/pg_maintain.py`: `expiry_scope`, `_elapsed`.
`storage/idmap/postgres.py`: `IdMap`. `process/utils/timing_report.py`:
`fmt_duration`.

**Confirm first.** Compare `_elapsed` and `fmt_duration` on 0, 59, 60,
3599, 3600, 90000 seconds: equal or not.

**Steps.** Tests first: `PostgresIdMap.expiry_scope(namespaces)` returns
the dict the CLI method returns for the same record and arguments. Then
the move. `_elapsed` is replaced only if the comparison showed equal
output; otherwise it stays, and the PR says so.

**Must stay identical.** The scope passed to expiry; `lux pg-maintain`'s
text.

**Docs.** `docs/modules.md` `cli/pg_maintain.py`.

**Not verifiable locally.** `lux pg-maintain --expire-yuids --dry-run` on
databox_dev: breakdown equal to main's.

**Size.** About 40 lines. Ninety minutes.

### IN35. `records.py`: `Ref` methods, `sample`, `identity_graph`

- **Ids:** `IN35` (assessment architecture; from REC-1)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After AR5a (INF-1 is merged, #704). Shares files with other items (merge in this order, never two open together): `process/base/mapper.py`, `process/reconciler.py`, `process/collector.py`: IN1 (`mapper.py`), AR5b, IN35 (`reconciler.py`: `enable_debug`); `records.py`: INF-1, AR5a, IN35, IN36.

**Done since** (PR #704, INF-1): `AbstractCache.sample(n, typ=None, since=None)` (`storage/cache/abstract.py:294`) with `PooledCache.sample` ending its own iteration (`storage/cache/postgres.py:458`); `records.sample` is gone. So the item is no longer a base-class change. Dropped below.

**Proposal** (kind: move; risk: L; base class: **yes**):

REC-1.

**Now.** `records.resolve`, `record_types`, `record_keys`
(`records.py:102-192`, through `record_keys`) take `cfgs` and a `Ref` or make one.
`records.identity_graph` (`records.py:659`) imports `cli.viz.graph_data`:
library importing a command. `group_of` (`records.py:72`) is
`Config.source_group` (`config.py:884`, DUP-3.4).

**Problem.** Functions that are methods of a dataclass that exists; a
library module that imports `cli/`.

**Proposed.** `Ref.resolve(cfgs, text, source=None)` (classmethod),
`Ref.record_keys(cfgs, group, rectype)`, `Ref.types(cfgs)`;
`cli/viz.graph_data`'s replay as the body of `records.identity_graph`;
`Reconciler.enable_debug(store=False)` (`process/reconciler.py` holds
`debug` / `debug_graph` already); `lux viz` keeps `render`; `group_of`
replaced by `Config.source_group`.

**Benefit.** `records.py` imports nothing from `cli/`.

**Risk: L.** Reads only.

**Decision.** None. After AR5a.

**Task** (`records.py`: `Ref` methods, `sample`, `identity_graph` (move) **BASE CLASS**):

**After.** AR5a merged.

**Files and symbols.** `records.py`: `Ref`, `group_of`, `resolve`,
`record_types`, `record_keys`, `validate`, `identity_graph`.
`cli/viz.py`: `graph_data`, `enable_debug`. `process/reconciler.py`:
`Reconciler` (`debug`, `debug_graph`).

**Confirm first.** `grep -n "from lux_pipeline.cli" lux_pipeline/records.py`;
`grep -rn "records\.\(resolve\|record_keys\|record_types\|group_of\)" lux_pipeline tests`.

**Steps.** Tests first: `lux viz`'s graph data for the fixture saved and
compared. Then `Ref.resolve` (classmethod), `Ref.record_keys`,
`Ref.types`; the replay into `records.identity_graph`;
`Reconciler.enable_debug(store=False)`; `group_of` replaced by
`Config.source_group`.

**Must stay identical.** `lux show`, `lux viz` and the web record page's
output. `Reconciler.reconcile` is not edited (only a method added).

**Docs.** `docs/modules.md` "`records.py`, `cli/show.py`", `cli/viz.py`.

**Not verifiable locally.** `lux show <uri>` on databox_dev.

**Size.** About 120 lines moved. Half a day.

### IN41. `YuidExpiry`

- **Ids:** `IN41` (assessment architecture; from STO-1)
- **Status:** Awaiting Rob's decision: `missing_summary` / `missing_member_summary` (tests only): move with the class, or delete. Recommended: move with the class. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** STO-2 (#701) and INF-1 (#704) are merged. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8; `cli/pg_maintain.py`: INF-1, IN41, IN32.

**Proposal** (kind: move; risk: L; base class: no):

STO-1. After STO-2.

**Now.** `storage/idmap/postgres.py:898-1161`: the retention window as
nine methods (`expiry_token`, `missing_member_summary`, `missing_summary`,
`expiry_report`, `expiry_prefixes`, `_like_any`, `_expiry_filters`,
`expire_yuids`, `_delete_empty`). `_expiry_filters(only, keep)` (`:1020`)
returns two closures; `expiry_report` (`:929`) calls it twice and passes
four closures into an inner function; `expire_yuids(dry_run=True)` counts
a second way; the `_changes_members` decorator finds `dry_run` by method
name and argument position (`:82-83`). Only `cli/pg_maintain.py` calls any
of it.

**Problem.** One operation's state (cutoff, scope, compiled patterns)
passed as closures; a decorator with a special case for one method's
argument.

**Proposed.** `IdMap.expiry(cutoff, only=(), keep=()) -> YuidExpiry`
holding the map, cutoff and patterns, with the two filter fragments as
methods; `report()`, `count()`, `run(chunk=1000)` (which calls
`_members_changing()` itself, so the decorator's special case goes).
`expiry_token` and `expiry_prefixes` stay on `IdMap`.

**Benefit.** The only code that deletes YUIDs is one class, readable top
to bottom.

**Risk: L.** Maintenance only. The SQL and the batch loop move verbatim;
the statements executed must be equal byte for byte.

**Decision.** `missing_summary` / `missing_member_summary` (tests only):
move with the class (recommended) or delete.

**Task** (`YuidExpiry` (move)):

**After.** STO-2 and INF-1 merged.

**Files and symbols.** `storage/idmap/postgres.py`: `_changes_members`,
`expiry_token`, `missing_member_summary`, `missing_summary`,
`expiry_report`, `expiry_prefixes`, `_like_any`, `_expiry_filters`,
`expire_yuids`, `_delete_empty`. `cli/pg_maintain.py` (the callers).

**Confirm first.** `grep -rn "expire_yuids\|expiry_report\|_expiry_filters" lux_pipeline tests`:
only `pg_maintain` and tests call them. Before changing anything, save the
SQL and parameters each method executes against a fake cursor (a script in
the scratchpad), with and without `only` / `keep`.

**Steps.** Tests first: the saved SQL and parameters are equal after the
change for `report()`, `count()` and `run()`; `run()` discards the snapshot
(`_members_changing` called), `count()` does not. Then `YuidExpiry` and
`IdMap.expiry(cutoff, only=(), keep=())`; the decorator's special case
removed; `cli/pg_maintain.py` calls the class.

**Must stay identical.** Every statement `--expire-yuids` and its dry run
execute, byte for byte, and their order. The assertions of
`tests/test_idmap_expire_scope.py`, `test_idmap_presence.py`,
`test_idmap_member_presence.py`, `test_cli_pg_maintain.py` unchanged.

**Docs.** `docs/modules.md` `cli/pg_maintain.py`.

**Not verifiable locally.** `lux pg-maintain --expire-yuids --dry-run` on
databox_dev: the breakdown equal to main's. Never the real expiry as a
test.

**Size.** About 330 lines moved. Half a day.

### IN42. The subsidiary idmap's copies

- **Ids:** `IN42` (assessment architecture; from STO-3)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** STO-2 (#701) and IN2 (#704) are merged; after IN41. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8; `storage/idmap/subsidiary.py`: STO-2, INF-1, IN4, IN2, IN42.

**Proposal** (kind: move; risk: M; base class: no):

STO-3. After STO-2 (same `_prepare` / `_run`).

**Now.** `storage/idmap/subsidiary.py`: 48 methods; seven copy a parent
body with changes (`_prepare`, `_absorb_many` ×2, `_local_yuids`, `remint`
×2, `set`, `clear`, `optimize`; 59 lines). `ON CONFLICT (yuid) DO NOTHING`
is written six times across the two files (`postgres.py:635, 791, 871,
1188`; `subsidiary.py:413, 740`); a four-line hydrate prologue opens seven
writes.

**Problem.** A fix to the parent's SQL has to be made again in the child.

**Proposed.** (a) `IdMap._prepare` formats `self.PREPARED` with
`self._statement_names()`; the subsidiary extends the table and loses its
`_prepare` and `shutdown`. (b) `IdMap._register(ivalues, token=None)` for
the six INSERTs. (c) `IdMap._any(sql, keys, chunk)` for the `WHERE col =
ANY(%s)` batch loop. (e) `clear` / `optimize` through DUP-3.12's
`_tables()`. (f) the subsidiary's `_before_write(key, typ) -> (ckey, ikey,
old)` for the seven prologues. (The report's (d) is IN57.)

**Benefit.** About 80 lines removed; one registry INSERT.

**Risk: M.** `idmap_sam` runs as a plain map today, so the subsidiary is
not exercised by a build; the parent's SQL text must not change, `mint`
above all.

**Decision.** None.

**Task** (The subsidiary idmap's copies (move)):

**After.** STO-2, IN2, IN41 merged.

**Files and symbols.** `storage/idmap/postgres.py`: `_prepare`,
`PREPARED`, `_statement_names`, `mint`, `_absorb_many`, `get_multi`,
`clear`, `optimize`. `storage/idmap/subsidiary.py`: the seven copied
bodies (table with both line ranges in `struct-infra-storage.md`, STO-3).

**Confirm first.** `grep -n "ON CONFLICT (yuid) DO NOTHING" lux_pipeline/storage/idmap/*.py`:
four and two. Read both ranges of each copy. Save the parent map's SQL
against a fake cursor for `mint`, `set`, `assign_bulk`, `get_multi`
before changing anything.

**Steps.** One helper per commit, the suite green after each: (a)
`_prepare` formats `self.PREPARED`; the subsidiary extends the table. (b)
`_register(ivalues, token=None)`. (c) `_any(sql, keys, chunk)`. (e)
`clear` / `optimize` through DUP-3.12's `_tables()` if it exists, else
leave. (f) the subsidiary's `_before_write`. After each, the saved SQL is
equal.

**Must stay identical.** The plain map's SQL text and parameters.
`tests/test_idmap_subsidiary.py`, `test_idmap_noop_writes.py`,
`test_idmap_vacuum.py`. databox_dev: `day8.sh`.

**Docs.** `docs/subsidiary-idmap.md` if it names a removed method.

**Not verifiable locally.** `day8.sh`.

**Size.** About 80 lines removed. Three to four hours.

### IN44. The catalogue on `PostgresStorage`

- **Ids:** `IN44` (assessment architecture; from STO-4)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). **BASE CLASS** (`PostgresStorage` additions). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After DUP-3.12's iterators (outstanding, not started) and IN42. BASE CLASS. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8; `storage/cache/postgres.py`: INF-1, DUP-3.12's iterators, IN44, IN45, IN46, IN8.

**Proposal** (kind: move; risk: L; base class: **yes**):

STO-4. Beyond DUP-3.12.

**Now.** A table's columns are read from `pg_attribute`
(`storage/postgres/base.py:421, 566`) and from `information_schema`
(`storage/cache/postgres.py:527, 567, 1270`); its indexes five ways
(`base.py:577` (at f3e9c633), `idmap/postgres.py:203, 1292`, `cache/postgres.py:1283`,
`pg_tune.py:282` (at f3e9c633)); ten streaming cursors are named by the caller in two
conventions (`f"{time.time()}"...` and `id(self) & 0xffff`, which also
names the PREPARE statements); "take the connection again" is written
three times (`cache/postgres.py:309-310, 322-325, 1111-1112`).

**Problem.** The same catalogue question answered by different SQL in
different classes.

**Proposed.** On `PostgresStorage`, each taking a cursor:
`table_columns(cur, table) -> [(name, type, width)]`, `table_indexes(cur,
table) -> [(name, definition, is_primary, bytes)]`, `_streaming(prefix,
itersize)` naming the cursor itself; `PooledCache._conn()`.

**Benefit.** About 60 lines removed; one answer per question.

**Risk: L.** Hot-path SQL unchanged; these are start-up and maintenance
reads.

**Decision.** **BASE CLASS** (`PostgresStorage` additions). The row
estimate is IN58.

**Task** (The catalogue on `PostgresStorage` (move) **BASE CLASS**):

**After.** DUP-3.12's iterator item and IN42 merged.

**Files and symbols.** `storage/postgres/base.py`: `PostgresStorage`,
`_table_columns`. `storage/cache/postgres.py`, `storage/idmap/postgres.py`,
`storage/postgres/pg_tune.py` (the readers).

**Confirm first.** `grep -n "pg_attribute\|information_schema\|pg_index\b" lux_pipeline/storage/postgres/*.py lux_pipeline/storage/cache/postgres.py lux_pipeline/storage/idmap/postgres.py`;
`grep -n "time.time()}\".replace\|id(self) & 0xffff" lux_pipeline/storage -r`.

**Steps.** Test first over a fake cursor: `table_columns` and
`table_indexes` return what each present reader returns for canned rows.
Then the methods; each reader calls them; `_streaming(prefix, itersize)`
names the cursor; `PooledCache._conn()`. In `len_estimate`: the table name
as a query parameter and a narrowed `except`, the formula unchanged
(IN58's safe half): check on a real table that the number is the same.

**Must stay identical.** Hot-path SQL. `tests/test_idmap_indexes.py`,
`test_cli_pg_maintain.py`, `test_pg_tune.py`.

**Docs.** `docs/modules.md` `storage/postgres/base.py`.

**Not verifiable locally.** `lux pg-maintain --bloat`, `lux pg-tune`, `lux
counts` on databox_dev, equal to main's.

**Size.** About 60 lines removed. Three hours.

### IN49. `load_export` removed

- **Ids:** `IN49` (assessment architecture; from LDR-2)
- **Status:** Awaiting Rob's decision: `load_export`: (a) delete, or (b) a DSL entry. **BASE CLASS** (`Loader` loses a method). Recommended: (a), delete. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** After IN1. BASE CLASS. Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: fix; risk: L; base class: **yes**):

LDR-2.

**Now.** `process/base/loader.py:1350-1373` opens
`<dumps_dir>/harvested/export_<name>.jsonl.gz` by hand, unsliced, with its
own progress; `override_file` (`:1153-1166`) and `prepare` carry its mode;
`process/tasks/load_task.py:135-139` runs it on worker 0 only. The DSL
reads the same shape as `lines.gz/tabjson`. The live configuration has
`export` entries for aat, gbif, tgn, ulan and no `harvested` path, so this
runs only for `lux load --type export` on a source with no entry, or
`--file` with a file the sniffer cannot place.

**Problem.** A second walk of one format, with its own mode in three
places.

**Proposed.** (a) Delete it and the three mode sites; `lux load --type
export` with no entry logs "No configured file" (already at `prepare`); an
unplaceable `--file` needs `--file-type`. Or (b) synthesise a DSL entry
(changes how a line that is exactly `{"data": ...}` is read).

**Benefit.** About 45 lines; every load goes through the DSL.

**Risk: L.** A fix: that one invocation loads nothing where it read a file
by convention.

**Decision.** (a), recommended. **BASE CLASS**: `Loader` loses a method.

**Task** (`load_export` removed (fix) **BASE CLASS**):

**After.** IN1 merged. Waits on its decision.

**Files and symbols.** `process/base/loader.py`: `load_export`,
`override_file`, `prepare` (the mode). `process/tasks/load_task.py` (the
worker-0 branch).

**Confirm first.** `grep -rn "load_export\|harvested" lux_pipeline tests docs ../pipeline-configs/subs`:
no configured source has a `harvested` path.

**Steps.** Tests first: `lux load --type export` on a source with no
`export` entry logs "No configured file" and loads nothing; an unplaceable
`--file` asks for `--file-type`. Remove the method and its three mode
sites; `tests/test_load_task.py:159-166` goes;
`tests/test_loader_dsl.py:581-590` becomes "raises, give `--file-type`".

**Must stay identical.** `lux load --type export` for a source with an
entry (aat, gbif, tgn, ulan). databox_dev: `loadcmp2.py` on aat's export
entry.

**Docs.** `docs/loader-dsl.md:94, 480-481`; the loader docstring.

**Not verifiable locally.** The aat comparison.

**Size.** About 45 lines. One to two hours.

### P11. The orchestrator renamed `RecordReconciler`

- **Ids:** `P11` (assessment structure)
- **Status:** Awaiting Rob's decision: the name `RecordReconciler`, and that the import and set-up line of `phases/reconcile.py` may change. Recommended: yes. If P2(b) was chosen to avoid touching that file, leave this.
- **Priority:** 3
- **Source says it needs:** After P10.

**Now.** Two classes are named `Reconciler`: `process.reconciler.Reconciler`
(runs every source's reconciler over a record) and
`process.base.reconciler.Reconciler` (the base of a source's reconciler).
The first is imported by `phases/reconcile.py`, `tasks/reconcile_task.py`,
`cli/viz.py` and tests. No configuration record names either module path
(reviewer's grep of pipeline-configs `subs/`; to be confirmed by the task).

**Problem.** `from ...reconciler import Reconciler` means two different
things depending on the module, and both appear in `process/`.

**Proposed.** Rename the orchestrator `RecordReconciler`. No shim.
`phases/reconcile.py`'s import line and its one set-up line change.

**Benefit.** One name, one meaning.

**Risk: L.** No output change.

**Decision.** The name; and that the import and set-up line of the phase
file may change. If P2(b) was chosen to avoid touching that file, leave this.

#### Task P11. The orchestrator renamed `RecordReconciler`

**After.** P10 merged. Rob's answer.

**Files and symbols.** `process/reconciler.py`: `class Reconciler`.
Importers: `process/phases/reconcile.py` (the import and the set-up line),
`process/tasks/reconcile_task.py`, `cli/viz.py`, tests.

**Confirm first.** `grep -rn "process.reconciler\|from .reconciler\|from
\.\.reconciler" lux_pipeline tests docs`; `grep -rn "process.reconciler"
../pipeline-configs`: expected none.

**Steps.** Rename; change every import and use. In `phases/reconcile.py`
only the import line and the `reconciler = ...` line change.

**Must stay identical.** Everything.

**Docs.** Every `docs/` mention of the class (`grep -rn "Reconciler"
docs`), told apart from the base class.

**Not verifiable locally.** Nothing.

**Size.** 1 hour.

**Not verified (source).** That no pipeline-configs record names `process.reconciler` (the task greps).

### P12. One "already fetched since" check for the harvesters

- **Ids:** `P12` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `HarvestProtocol.fetched_since`. Recommended: yes.
- **Priority:** 3
- **Source says it needs:** Nothing. BASE CLASS.

**Now.** `process/base/harvester.py:541-549` (`ASProtocol.process_items`)
and `:817-824` (`ASHarvester.harvest_from_list`) both read the datacache
row's `insert_time`, treat a missing row as None, and skip the fetch when it
is later than the change. `process_items` is 93 lines (`:473-567`).

**Problem.** One rule ("do not fetch what was stored after the change") in
two classes; a fix to one is not a fix to the other.

**Proposed.** `HarvestProtocol.fetched_since(self, cache, ident, dt)`
(**BASE CLASS**) called by both; `ASProtocol._change_of(self, it)` for the
item-to-`(chg, ident, dt)` part of `process_items` (`:475-527`), returning
None for an item to skip. The "done with the stream" return, the yields and
the fetch stay in `process_items`.

**Benefit.** One place for the freshness rule.

**Risk: L.** Harvest. Identical; `tests/test_harvester_protocols.py` and
`test_harvest_task.py` cover both paths with file feeds.

**Decision.** A method on `HarvestProtocol`. Recommended yes.

#### Task P12. One "already fetched since" check for the harvesters

**After.** None. Rob's answer (base class).

**Files and symbols.** `process/base/harvester.py`: `HarvestProtocol`,
`ASProtocol.process_items`, `ASHarvester.harvest_from_list`.

**Confirm first.** Read both checks; they must differ only in the name of
the cache variable. `grep -rn "insert_time" lux_pipeline/process/base/
harvester.py lux_pipeline/sources/*/harvester.py`: any third copy.

**Steps.**
1. Tests: `tests/test_harvester_protocols.py` and `test_harvest_task.py`
   already drive both paths; add one case each where the datacache row is
   newer than the change (no fetch) and older (fetch).
2. **BASE CLASS**: `HarvestProtocol.fetched_since(self, cache, ident,
   dt)`; both sites call it (`harvest_from_list` through
   `self.protocol`).
3. `ASProtocol._change_of(self, it)` for the part of `process_items`
   before the yields, only if it can return a value for every path without
   changing the order of the `seen` / `deleted` updates; if it cannot,
   leave `process_items` as it is and say so.

**Must stay identical.** Which items are fetched, yielded and skipped, in
order. Unit: step 1.

**Docs.** None unless `docs/modules.md` "`process/base/file_feed.py`"
describes the check.

**Not verifiable locally.** A live harvest (`lux harvest --source ycba`)
is the coordinator's.

**Size.** 3 hours.

### P13. `Mapper.__init__`: tables built once

- **Ids:** `P13` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `Mapper`'s tables as class attributes, factory flags left in `__init__`. Recommended: yes.
- **Priority:** 3
- **Source says it needs:** Nothing. BASE CLASS.

**Now.** `process/base/mapper.py:26-136`. Every mapper instance: sets seven
process-wide `model.factory` flags (`:28-36`); scans `vocab.instances` for
languages, materials and units (`:38-48`); builds a 65-entry
`lang_three_to_two` dict (`:50-115`) and `must_have` (`:117`); compiles two
regular expressions (`:130-136`). No file is opened. About thirty mappers
are instantiated per process. Nothing in the package writes to any of the
tables after `__init__` (grep), and nothing registers a vocabulary instance
at run time.

**Problem.** A 110-line constructor, most of it constants, run about thirty
times a process; what is a constant and what is per-instance state cannot be
told apart.

**Proposed.** **BASE CLASS.** `LANG_THREE_TO_TWO`, `MUST_HAVE` and the two
regexes as class attributes; the vocabulary scan in a classmethod that
caches its three results on `Mapper` at first use; `__init__` binds the same
names on the instance (`self.process_langs = ...`) so no mapper changes. The
factory flags stay in `__init__` as they are: `sources/pleiades/mapper.py:9`
and an unconfigured source set one of them again, and moving them to import
time would change which assignment is last.

**Benefit.** `__init__` drops from 110 lines to about 25, and what is a
constant looks like one.

**Risk: L.** Constants. The instance attributes become shared objects: a
mapper that mutated one would now change it for all. None does today; the
task greps again.

**Decision.** Base class. Recommended yes, with the factory flags left.

#### Task P13. `Mapper.__init__`: tables built once

**After.** None. Rob's answer (base class).

**Files and symbols.** `process/base/mapper.py`: `Mapper.__init__`.

**Confirm first.** `grep -rn "process_langs\[.*\] *=\|lang_three_to_two\
[.*\] *=\|aat_material_ids\.\|aat_unit_ids\.\|must_have\.\|must_have *="
lux_pipeline --include=*.py | grep -v "^lux_pipeline/old"`: the only
writers are in `Mapper.__init__`. `grep -rn "register_instance\|register_
vocab_class\|register_aat" lux_pipeline`: none outside `old/`.

**Steps.**
1. A test: two mappers built over `make_configs(...)` have equal
   `process_langs`, `aat_material_ids`, `aat_unit_ids`,
   `lang_three_to_two`, `must_have`, and equal regex patterns, before and
   after (record the lengths and a few entries on `main`).
2. `LANG_THREE_TO_TWO`, `MUST_HAVE`, `SINGLE_CENTURY`, `RANGE_CENTURIES`
   as class attributes; `_vocab_tables()` a classmethod caching on
   `Mapper`; `__init__` binds the instance names to them.
3. The seven factory lines stay in `__init__`, in order.

**Must stay identical.** Every mapped record. Unit: step 1, `tests/
test_mapper_period_dates.py`, `test_mapper_dated_event.py`. databox_dev:
`mapcmp2.py` for three sources that use the tables (wikidata, pleiades,
ils).

**Docs.** `docs/modules.md`: add "`process/base/mapper.py`".

**Not verifiable locally.** `mapcmp2.py`.

**Size.** 2 hours.

### P15. `ReferenceManager`: `Metatypes` and `DoneRefs` split out

- **Ids:** `P15` (assessment structure)
- **Status:** Awaiting Rob's decision: whether this is wanted at all. Recommended: **defer**.
- **Priority:** 3
- **Source says it needs:** INF-1 (PR #704) has merged: met.

**On main (checked 2027-01-02).** INF-1 merged on 2026-12-25 (PR #704); read its diff for what it did to `prepare_queue` and `marks_claims` before starting.

**Now.** `process/reference_manager.py`: one class with three jobs: the
metatypes files (`write_metatypes`, `merge_metatypes`); the done-references
file (`write_done_refs`, `iter_done_refs`, `_split_done_ref`); the live
reference queue (`_claim_size`, `pop_ref`, `did_ref`, `resolve_refs`,
`walk_for_refs`, ...). `__init__` (`:30-84`) instantiates two map stores
(`:34-35`) and calls the store's `prepare_queue()` (`:71-73`), which in
Postgres makes an index.

**Problem.** One class with three jobs and a constructor that does store work.

**Proposed.** `Metatypes(work_files)` and `DoneRefs(work_files, done_refs,
idmap)` in the same module, holding the first two jobs; `ReferenceManager`
keeps the queue and every name the verbatim loops call (`pop_ref`,
`did_ref`, `walk_top_for_refs`, `write_metatypes` as a one-line call to its
`Metatypes`, ...). `prepare_queue()` moves to a method
`ReferenceManager.prepare()` called from the reconcile set-up.

**Benefit.** Modest. The queue is the hard part of the class and would be
read without the file handling around it.

**Risk: M.** Reconcile and merge. Identical. The delegating one-line
methods kept for the loops are close to what the no-shim rule forbids.

**Decision.** Whether this is wanted at all. Recommended: **defer**. The
loops pin most of the names, so the split leaves a `ReferenceManager` that
delegates, and `prepare()` needs a new set-up line in
`phases/reconcile.py`. The task is written out in full for a yes. Related:
the `getattr(self.all_refs, "prepare_queue", None)` and `marks_claims`
probes in this constructor (`:70-73`, `:81-82`) are instances of INF-1
(store capabilities probed, not declared), approved and merged (#704);
INF-1 has merged (#704); this item takes whatever declared form INF-1
gave those two capabilities.

#### Task P15. `ReferenceManager`: `Metatypes` and `DoneRefs`

**After.** INF-1 merged. Rob's yes (the recommendation is to defer).

**Files and symbols.** `process/reference_manager.py`: `ReferenceManager.
__init__`, `write_metatypes`, `merge_metatypes`, `write_done_refs`,
`iter_done_refs`, `_split_done_ref`. Callers: `process/phases/reconcile.py`
(set-up, `write_refs`), `process/phases/merge.py` (set-up),
`process/update/identify.py`, `process/tasks/reconcile_task.py`,
`process/tasks/merge_task.py`, `cli/metatypes.py`, `cli/write_refs.py`.

**Confirm first.** `grep -rn "ref_mgr\.\|ReferenceManager(" lux_pipeline`:
every method the loops in `process/phases/` call on it; those names stay
on `ReferenceManager`. Read what INF-1 did to `prepare_queue` and
`marks_claims`.

**Steps.**
1. Tests: `tests/test_reference_*.py` cover the queue; add tests of
   `write_metatypes` / `merge_metatypes` and `write_done_refs` /
   `iter_done_refs` round trips on `main` if there are none.
2. `class Metatypes` and `class DoneRefs` in the same module with the
   moved bodies. `ReferenceManager` holds one of each and keeps one-line
   methods only for the names the loops call; every other caller uses the
   new classes directly.
3. `ReferenceManager.prepare()` holds the `prepare_queue` call;
   `reconcile_slice`'s set-up calls it on the line after the manager is
   built (one new line, set-up block only). Every other constructor site
   that relied on it calls it too (`grep`).

**Must stay identical.** The metatypes and done-references files; the
queue's behaviour. Unit: step 1, the phase tests. databox_dev: the
reconcile assertions comparison; `mergecmp.py`'s references part.

**Docs.** `docs/modules.md`: "`process/phases/reconcile.py`",
"`cli/identify.py`, `new_token.py`, `metatypes.py`, `write_refs.py`".

**Not verifiable locally.** Both comparisons.

**Size.** 1 day.

### P16. `ValidationTally`

- **Ids:** `P16` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `process/tasks/validate_task.py:182`: `_one(self, rec, name,
ctype, v, counts, kinds, samples, report)`; `counts`, `kinds` and `samples`
are three accumulators made in `_distributed` (`:154-180`) and summarised
there.

**Problem.** Four accumulators handed through a method's signature are one
class not yet written (CLAUDE.md, "State belongs to a class").

**Proposed.** `ValidationTally` in the same module: `counts`, `kinds`,
`samples`; `add(cls, found)`; `kinds_list()` (`:178-179`). `_one` takes
`(rec, v, tally, report)`.

**Benefit.** `_one` takes four arguments instead of eight.

**Risk: L.** `lux validate` only; its report identical
(`tests/test_validate_task.py`).

**Decision.** None.

#### Task P16. `ValidationTally`

**After.** None.

**Files and symbols.** `process/tasks/validate_task.py`: `ValidateManager.
_distributed`, `_one`, `summary`.

**Confirm first.** Read `_distributed` and `_one`: what each of `counts`,
`kinds`, `samples` holds and where each is written.

**Steps.** A test first asserting the worker's returned dict for a small
store with one invalid record (extend `tests/test_validate_task.py`).
`class ValidationTally` with `counts`, `kinds`, `samples`, `add(cls,
found)`, `kinds_list()`; `_one(self, rec, v, tally, report)`.

**Must stay identical.** The report files and the summary. Unit: the test.

**Docs.** `docs/modules.md` "`process/tasks/validate_task.py`,
`cli/validate.py`" if it gives `_one`'s signature.

**Not verifiable locally.** Nothing.

**Size.** 2 hours.

### P17. `Acquirer.acquire`: six mode switches

- **Ids:** `P17` (assessment structure)
- **Status:** Awaiting Rob's decision: do it, moving the `timing.stage` blocks whole, or leave `acquire` as it is. **BASE CLASS**. Recommended: **leave**.
- **Priority:** 3
- **Source says it needs:** Rob's yes. BASE CLASS.

**Now.** `process/base/acquirer.py:130-212`:
`acquire(self, identifier, rectype=None, dataonly=False, store=True,
reference=False, refetch=False, data=None, cached=True)`. Its 83 lines are:
validate the identifier (`:139-142`); the recordcache lookup, under
`with timing.stage("acquire.cache_hit")` (`:145-164`); the fetch, under
`acquire.fetch` (`:166-169`); settle the type from the fetched data
(`:171-182`); `mapper.transform` under `acquire.map`, with the event for a
mapper that raises (`:184-198`); `do_post_map` under `acquire.post_map`
(`:206-212`). `dataonly`, `reference`, `refetch` and `cached` each switch
off one or more of these. The verbatim loops call it with keyword flags.

**Problem.** Eight parameters, five of them switches; which stages run for
which combination is read from four `if`s spread down the method.

**Proposed.** The signature stays. The body becomes four private methods on
`Acquirer`, each holding one whole stage block, unedited:
`_cached(identifier, rectype)` (the block at `:145-164`, returning the
record or None), `_settle_type(rec, rectype)` (`:171-182`, returning the
type, or a marker for the dict case that returns None today),
`_map(rec, rectype, reference, identifier)` (`:184-203`) and the existing
`do_post_map`. `acquire` is then the conditions and four calls.

**Benefit.** The switches are readable in one screen. Small: the stage
names already label the sections.

**Risk: M.** Reconcile, merge's references, refetch. Identical. The four
`with timing.stage(...)` blocks would move whole, which is the closest any
item here comes to the rule "never edit a `with timer.stage(...)` block":
the rule is written for `timer.stage`, and these are the module-level
`timing.stage`, but the intent is the same.

**Decision.** Do it, moving the stage blocks whole, or leave `acquire` as it
is. Recommended: **leave**. It is the one long method in `process/` whose
sections are already named, and it is 83 lines. If Rob says yes the task is
written out below and is half a day.

#### Task P17. `Acquirer.acquire` as four stage methods

**After.** Rob's yes (the recommendation is to leave it). **BASE CLASS.**

**Files and symbols.** `process/base/acquirer.py`: `acquire`.

**Confirm first.** `grep -rn "def acquire\|def do_fetch\|def do_post_map"
lux_pipeline/sources`: subclasses that override any of them (their
overrides must still be called at the same points).

**Steps.**
1. Tests exist: `tests/test_acquire_supplied_row.py`,
   `test_mapper_error_handling.py`, `test_refetch_task.py`. Add a table
   test of the flag combinations the package uses (`grep -rn "\.acquire("
   lux_pipeline`) with stub caches, fetcher and mapper, asserting which of
   the four are called.
2. `_cached`, `_settle_type`, `_map` as the review describes. Each `with
   timing.stage(...)` block is cut and pasted whole; `git diff -w` of the
   block's lines shows only indentation.

**Must stay identical.** The returned record for every combination; the
stage names and what each times; the `maps` event. Unit: step 1.
databox_dev: the reconcile assertions comparison; `lux timing-report`
shows the four `acquire.*` stages with comparable call counts.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

### P19. The lifecycle of `process/base/` classes

- **Ids:** `P19` (assessment structure)
- **Status:** Awaiting Rob's decision: the lifecycle paragraph; **BASE CLASS** `Fetcher.session` lazy. Recommended: the paragraph yes, now; the lazy session inside DUP-3.2 (`HttpClient`, not on main), not as a separate change.
- **Priority:** 3
- **Source says it needs:** Paragraph: nothing. Session: DUP-3.2.

**Now.** Two lifecycles exist and neither is written down. The components
a source instantiates (`Mapper`, `Acquirer`, `Fetcher`, `Reconciler`) have
`__init__` and one verb (`transform`, `acquire`, `fetch`, `reconcile`). The
sliced workers (`Sliced` subclasses: downloader, harvester, loader, index
loader, uploader) have `__init__`, `prepare(my_slice, max_slice, ...)` and
`process`. Three classes do work in `__init__` that neither lifecycle
allows: `Fetcher.__init__` opens a `requests.Session`
(`process/base/fetcher.py:21`), once per source per process through
`instantiate_all`; `Collector.__init__` instantiates the networkmap store
(P2); `ReferenceManager.__init__` instantiates two map stores and calls
`prepare_queue()` (P15).

**Problem.** "A component's `__init__` opens no files" is a rule with no
statement of where the work goes instead; each new class has to infer it.

**Proposed.** (1) A paragraph in `docs/codebase.md` naming the two
lifecycles and saying which a new class follows. (2) **BASE CLASS**:
`Fetcher.session` as a property that makes the `requests.Session` on first
use and sets the headers then.

**Benefit.** The rule has a positive form; thirty sessions per process are
not made for fetchers that never fetch.

**Risk: L.** No record changes. A session made lazily sends the same
requests.

**Decision.** The paragraph: recommended yes. The lazy session: DUP-3.2
(`HttpClient`, open) replaces the fetchers' sessions altogether;
recommended: **do it there**, not as a separate change, and only the
paragraph now.

#### Task P19. The two lifecycles written down

**After.** None. Rob's answer.

**Files and symbols.** `docs/codebase.md` ("Where new code goes" or the
section on `process/base/`). For the session, if approved separately from
DUP-3.2: `process/base/fetcher.py`: `Fetcher.__init__`, every
`self.session` use in `process/base/fetcher.py` and `sources/*/fetcher.py`.

**Confirm first.** `grep -n "class .*Sliced\|def prepare\|def process"
lux_pipeline/process/base/*.py`: the table in the review is still right.
`grep -rn "\.session" lux_pipeline/process/base/fetcher.py lux_pipeline/
sources`: every use.

**Steps.**
1. The paragraph: the two lifecycles, one sentence each on what
   `__init__` may do, where the work goes (`prepare`, or first use), and
   the three exceptions with the items that remove them (P2, P15, dup
   DUP-3.2).
2. Only with Rob's yes to doing it now: **BASE CLASS** `Fetcher.session`
   as a property creating the session and setting `self.headers` on first
   use; a test that building a fetcher creates no session and that the
   first `fetch` sends the configured headers.

**Must stay identical.** The requests sent.

**Docs.** That is the task.

**Not verifiable locally.** Nothing.

**Size.** 1 hour for the paragraph; 2 hours for the session.

### M9. Reconcilers' name tables built once

- **Ids:** `M9` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `base.Reconciler.extract_names` builds its table once. Recommended: yes; small.
- **Priority:** 3
- **Source says it needs:** Nothing. BASE CLASS.

**Now.** `process/base/reconciler.py:69-87` (`Reconciler.extract_names`)
and `sources/getty/reconciler.py:5-19` (`AatReconciler.extract_names`)
build a language-priority dict and three or four AAT ids on every call,
once per record per worker. The two tables differ (the base has `fr: 3`,
AAT `fr: 2`, and so on down): kept.

**Problem.** A dict of eight entries and several string concatenations built
once per record per worker, in reconcile and in every index build.

**Proposed. BASE CLASS** (the body of a base method). A lazily built
`self._name_tables` in each, in the `LazyIndexes` pattern; the loops below
unchanged; dict order kept (a comment at `:110` relies on it).

**Benefit.** A small, measurable saving per record; the table reads as a table.

**Risk: M.** Reconcile and index building. Identical; the reconcile
assertion comparison, and an index build compared.

**Decision.** Base class. Recommended yes; small.

#### Task M9. Reconcilers' name tables built once

**After.** None. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/reconciler.py`: `Reconciler.
extract_names`. `sources/getty/reconciler.py`: `AatReconciler.
extract_names`.

**Confirm first.** Read both; the tables depend only on `self.configs`.
Find the comment that relies on dict order.

**Steps.** A test of `extract_names` on a record with names in three
languages for each class, on `main`. `_name_tables()` on each, cached on
the instance at first use (not in `__init__`: `self.configs.external
["aat"]` may not be built then). The two tables stay different.

**Must stay identical.** `extract_names`'s result, order included. The
reconcile assertions comparison; one name index built by both trees and
compared.

**Docs.** None.

**Not verifiable locally.** Both comparisons.

**Size.** 2 hours.

### M10. `GettyMapper`: three helpers and `UlanMapper.transform`

- **Ids:** `M10` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG2, BUG11 (PR #714), BUG49 and BUG50 (PR #752) merged: met.

**On main (checked 2027-01-02).** BUG49 (PR #752) made the statement language pick the first short code, as the name's does, and BUG50 (same PR) made both broader blocks build a new list (`list(brdrs) + list(brdrs2)`) instead of extending the row's `part_of`. So `_language_code` needs no `first` argument, and `_broaders` has no in-place `extend` to keep.

**Now.** `sources/getty/mapper.py` (563 lines).

- A statement's or name's language is resolved twice:
  `process_getty_name` `:70-90` and `process_getty_statement` `:119-135`.
  Both take `js["language"][0]["_label"]`, pick a short code when the label
  is a list, cut to two letters and look it up in `process_langs`. They
  differ on purpose in the result (a name in an unmapped language is
  dropped, `:86-87`; a statement is kept without a language) and by
  accident in the pick: the name loop `break`s on the first code shorter
  than four letters (`:74-77`), the statement loop has no `break` and keeps
  the last (`:123-125`).
- The broader terms are gathered twice: `AatMapper.transform` `:332-346`
  and `TgnMapper.transform` `:537-568`: `part_of` then `broader`, each made
  a list, a string member made a dict, a dict label unwrapped. Both do
  `brdrs.extend(brdrs2)` on the list taken from the record (`:338`,
  `:546`), so the datacache row's `part_of` grows in place.
- The classification loop is written twice: `UlanMapper.transform`
  `:392-420` (accept, ignore, then nationality / gender / occupation / role
  by meta-class) and `TgnMapper.transform` `:524-533` (accept and ignore
  only).
- `UlanMapper.transform` (`:370-485`) is 114 lines.

**Problem.** Three copies that have each drifted once already, in the
mapper of three authorities.

**Proposed.** On `GettyMapper`, bodies verbatim:

- `_language_code(self, js)`: the pick and the cut (both callers now take
  the first short code, since BUG49); each keeps its own lookup and its
  own policy;
- `_broaders(self, rec)`: yields `(id, label)`, over the new list both
  blocks build since BUG50;
- `_classify(self, rec, top, meta=False)`: the loop; `meta=True` is
  Ulan's `else` branch (`:404-420`);
- `UlanMapper.transform`: the block at `:422-482` (everything a Person
  or Group has beyond the common part: birth and death, then activities)
  cut into `_lifecycle(rec, top)` and `_activities(rec, top)`.

**Benefit.** About 60 lines fewer; the first-against-last difference in the
language pick is one visible argument.

**Risk: M.** Mapping of aat, ulan, tgn. Identical by `mapcmp2.py` for the
three.

**Decision.** None for the move. Three things in these lines change output
and are elsewhere: the `_label` comparison (BUG2), the unbound `lng`
(BUG11), and whether the statement pick should be the first code like the
name's (BUG49). The `brdrs.extend` that changes the row's own list is
BUG50. Where a
helper would cross one of those, that fix merges first.

#### Task M10. `GettyMapper`: three helpers, `UlanMapper.transform`

**After.** BUG2 and BUG11 merged (BUG49 and BUG50 too, if approved: they
edit the statement language pick and the `broader` list in these lines).

**Files and symbols.** `sources/getty/mapper.py`: `process_getty_name`,
`process_getty_statement`, `AatMapper.transform`, `UlanMapper.transform`,
`TgnMapper.transform`.

**Confirm first.** `diff` the two language blocks (the `break` is in one
only); the two broader blocks; the two classification loops.

**Steps.** Fixture tests for one AAT, one ULAN person, one ULAN group, one
TGN record, plus a name and a statement whose language label is a list of
two short codes (assert the first for both, as BUG49 left them).
`_language_code(js)`, `_broaders(rec)`, `_classify(rec, top, meta)`, `UlanMapper._lifecycle`,
`_activities`.

**Must stay identical.** The comparison: aat, ulan, tgn.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

**Not verified (source).** The inside of `UlanMapper.transform`'s block `:422-482` (the reviewer read only its outline).

### M11. `DnbMapper`: the home page block, and `handle_person` and `transform` as methods

- **Ids:** `M11` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG28, BUG29 (PR #731) merged: met. M5 not merged yet.

**Now.** `sources/dnb/mapper.py` (443 lines). A home page is made into a
`LinguisticObject` carried by a `WebPage` twice: in `handle_lds`
(`:288-297`) and in `transform` (`:377-396`). They are not the same code:
the first builds the `DigitalObject` before it tests whether the URL is the
record's own, and has no guard; the second tests first and wraps the build
in a `try` with a `maps` event. `handle_person` (`:25-147`) is 124 lines in
nine sections (birth date and place `:28-46`; death `:48-68`; period and
place of activity `:70-107`; gender `:108-118`; occupation `:119-128`;
affiliation `:129-138`; lifespan `:139-146`). `transform` (`:338-443`) is
names (`:356-373`), biography, home page, depiction (`:398-414`), `sameAs`
(`:415-431`), the class handler, then `unknowns = []` and a loop over it
that can never run (`:436-439`).

**Problem.** Long methods; one statement built two ways.

**Proposed.** On `DnbMapper`: `_homepage(self, top, url, record_number)`
holding `transform`'s form (test, guarded build), called from `transform`
only; `handle_lds` keeps its own lines (joining them would change what an
unbuildable URL does there). `handle_person` as `_birth`, `_death`,
`_activity`, `_person_classes` (gender, occupation, affiliation), then M5's
lifespan call. `transform` as `_names`, `_depictions`, `_equivalents`. The
`unknowns` loop deleted.

**Benefit.** Each of the mapper's statements has a name; four dead lines
go.

**Risk: M.** Mapping of dnb. Identical by `mapcmp2.py` for dnb.

**Decision.** None. `pn` unbound in the depiction label and
`periodOfActivity`'s split are BUG28 and BUG29 (one old id, two items
now): both merge first, since
`_depictions` and `_activity` would hold those lines.

#### Task M11. `DnbMapper`: home page, `handle_person`, `transform`

**After.** BUG28, BUG29 and M5 merged.

**Files and symbols.** `sources/dnb/mapper.py`: `handle_person`,
`transform`, `handle_lds` (read only).

**Confirm first.** Read the two home page blocks; confirm they differ as
the review says. `unknowns = []` is followed by a loop over it.

**Steps.** Fixture tests (a person, a corporate body, a place, an LDS
record). `_homepage` (used by `transform` only), `_birth`, `_death`,
`_activity`, `_person_classes`, `_names`, `_depictions`, `_equivalents`;
delete the `unknowns` loop.

**Must stay identical.** The comparison: dnb.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 1 day.

**Not verified (source).** `handle_lds` beyond `:285-299`.

### M12. `BnfXmlMapper`: `_about` and `_first`

- **Ids:** `M12` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG18 (PR #722), BUG51 and BUG52 (PR #753) merged: met.

**On main (checked 2027-01-02).** BUG51 (PR #753) made `handle_person` read the gender relative to `me` (`./foaf:gender`, `:98`), and BUG52 (same PR) made `transform` raise a `maps` event for a row with no XML or XML that does not parse. The two neighbours this item left out are done.

**Now.** `sources/bnf/mapper.py:17-265` (the live mapper; `BnfMapper`
below it is DUP-2.4). The XPath for the record's own description,
`rdf:Description[@rdf:about='https://data.bnf.fr/ark:/12148/{ident}#about']`,
is written four times: `guess_type` `:41` (with `//`), `handle_person`
`:85`, `handle_place` `:124`, `handle_group` `:144` (each with `./`).
"First text value of this XPath, as a plain string" is written at `:46`,
`:88`, `:126`, `:147`, `:182` and for the dates.

**Problem.** One namespace-heavy expression in four places; one of them
differs (`//`), and nobody can tell whether on purpose.

**Proposed.** `_about(self, rec, ident, anywhere=False)` returning the
element (`anywhere=True` is `guess_type`'s `//`), and `_first(self, node,
xpath)` for the first-value sites.

**Benefit.** The record's own node is found in one place.

**Risk: M.** Mapping of bnf. Identical by `mapcmp2.py` for bnf.

**Decision.** None for the move. (Its two neighbours, the gender read from
the document root and the silent `return None`, were BUG51 and BUG52, both
fixed in #753; BUG18's contentless `Description` in #722.)

#### Task M12. `BnfXmlMapper`: `_about`, `_first`

**After.** BUG18 merged (BUG51 and BUG52 too, if approved).

**Files and symbols.** `sources/bnf/mapper.py`: `BnfXmlMapper.guess_type`,
`handle_person`, `handle_place`, `handle_group`, `handle_common`.

**Confirm first.** `grep -n "#about" lux_pipeline/sources/bnf/mapper.py`:
four in `BnfXmlMapper`, one with `//`. For each "first value" site note
whether it is guarded by a `try` or an `if`; `_first` must fail the same
way at each (if they differ, `_first` raises and each site keeps its
guard).

**Steps.** Fixture tests (person, group, place, concept). `_about`,
`_first`.

**Must stay identical.** The comparison: bnf.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

### M13. `BneMapper.handle_person` as methods

- **Ids:** `M13` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG6, BUG16, BUG17 (PR #720) merged: met. M5 not merged yet (or Rob's word that this goes first).

**On main (checked 2027-01-02).** BUG6 (PR #720) reduced the equivalents to `sameAs`; the section lines below are as main has them now.

**Now.** `sources/bne/mapper.py:134-248`, 118 lines: names (`:135-145`);
equivalents from `P5024`, `seeAlso` and `sameAs` (`:147-157`); birth
(`:159-180`); death (`:181-202`); gender (`:203-211`); depiction
(`:212-221`); biography (`:222-228`); nationality and classification
(`:229-240`); lifespan (`:241-248`).

**Problem.** One method for a person's whole record.

**Proposed.** On `BneMapper`: `_names`, `_equivalents`, `_lifecycle`
(birth and death: death reads `d` from birth, `:186`), `_person_classes`
(gender, nationality, classification), with depiction and biography left in
`handle_person`; M5's call for the lifespan.

**Benefit.** Readable; the equivalents rule is one method, which is where
BUG6 will change it.

**Risk: M.** Mapping of bne. Identical by `mapcmp2.py` for bne.

**Decision.** None. BUG6 (`closeMatch` / `seeAlso` as equivalents), BUG17
(places on the TimeSpan) and BUG16 (a Group with nothing) change these
lines' output:
they merge first, or Rob says the move goes first and they rebase.

#### Task M13. `BneMapper.handle_person` as methods

**After.** BUG6, BUG16, BUG17 and M5 merged (or Rob's word that this goes
first).

**Files and symbols.** `sources/bne/mapper.py`: `handle_person`.

**Confirm first.** Mark the sections; `d` from the birth block is read by
the death block.

**Steps.** A person fixture. `_names`, `_equivalents`, `_lifecycle`,
`_person_classes`.

**Must stay identical.** The comparison: bne.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

### M14. `OrcidMapper.transform` as methods

- **Ids:** `M14` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG15 (PR #729) merged: met.

**Now.** `sources/orcid/mapper.py:103-304`, 201 lines: the root and the
identifier (`:104-127`); names; biography and links; external identifiers;
distinctions; then, inside a nested `act_xpath` helper (`:231`),
employments (`:274-286`) and memberships (`:288-298`), which are the same
eleven lines but for the XPath: organisation name, organisation id, and
`top.member_of = model.Group(...)` when the id starts `http`.

**Problem.** A 200-line method; a twin.

**Proposed.** On `OrcidMapper`: `add_names`, `add_biography_and_links`,
`add_external_ids`, `add_distinctions`, and `add_affiliations(self, top,
nodes)` called twice. `transform` keeps the root handling and the wrap.

**Benefit.** Each part testable with a small XML fragment.

**Risk: M.** Mapping of orcid. Identical by `mapcmp2.py` for orcid.

**Decision.** None. The `"None Smith"` label is BUG15 and merges first.

#### Task M14. `OrcidMapper.transform` as methods

**After.** BUG15 merged.

**Files and symbols.** `sources/orcid/mapper.py`: `transform`.

**Confirm first.** Read `transform` whole; mark its sections (the review
read only its head and tail); `diff` the employment and membership blocks.

**Steps.** A fixture with names, a biography, two external ids, an
employment and a membership. `add_names`, `add_biography_and_links`,
`add_external_ids`, `add_distinctions`, `add_affiliations`.

**Must stay identical.** The comparison: orcid.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

**Not verified (source).** `OrcidMapper.transform` `:128-270` (section names from the review).

### M15. `GnMapper.transform` as methods

- **Ids:** `M15` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG14 (PR #716) merged: met.

**Now.** `sources/geonames/mapper.py:52-163`, 112 lines: the pass-through
for a Place the loader already built (`:55-64`); the parse (`:66-72`);
twelve XPath reads (`:76-89`); names gathered into `pnames` and `anames`
by language (`:92-126`); the Place and its names (`:128-141`); the point
(`:143-146`); the parent (`:148-153`); `seeAlso` (`:155-157`); the wrap.

**Problem.** The name gathering (35 lines of fallbacks) sits in the middle
of the method and cannot be tested without a whole document.

**Proposed.** On `GnMapper`: `names(self, feature)` returning `(name,
pnames, anames)` (`:76-79`, `:92-126`) and `add_names(self, top, pnames,
anames)` (`:130-141`).

**Benefit.** The fallback order has a test.

**Risk: M.** Mapping of geonames. Identical by `mapcmp2.py` for geonames
(RDF records; the dump-loaded Places take the pass-through).

**Decision.** None. `pnames.values()[0]` (`:121, 124`) is BUG14 and merges
first.

#### Task M15. `GnMapper.transform` as methods

**After.** BUG14 merged.

**Files and symbols.** `sources/geonames/mapper.py`: `transform`.

**Confirm first.** Read the name gathering; list what it reads from the
XPath results above it.

**Steps.** An RDF fixture with official, alternate and short names in two
languages, and one with no `gn:name`. `names(feature)`, `add_names(top,
pnames, anames)`.

**Must stay identical.** The comparison: geonames (RDF rows in the sample;
if the sample has none, the coordinator adds some).

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

### M16. `PleiadesMapper.parse_place` as methods

- **Ids:** `M16` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing (BUG36, PR #736, merged). M19 waits on it.

**Now.** `sources/pleiades/mapper.py:108-203`, 96 lines: names gathered
and the first made primary (`:115-148`); description (`:151-157`); place
types (`:159-162`); geometry from one of four fields (`:164-177`);
connections (`:179-196`); references (`:198-200`); the wrap.

**Problem.** A method with five jobs.

**Proposed.** On `PleiadesMapper`: `add_names(self, top, rec)` (returning
False for a record with no name, `:127-129`), `add_geometry`,
`add_connections`. Description, types and references stay in
`parse_place`.

**Benefit.** Readable.

**Risk: M.** Mapping of pleiades. Identical by `mapcmp2.py` for pleiades.

**Decision.** None. `guess_type` against the string comparison in
`transform` is BUG36; it touches other lines.

#### Task M16. `PleiadesMapper.parse_place` as methods

**After.** None (BUG36 touches `guess_type` and `transform`, not
`parse_place`; if it is open, wait for it).

**Files and symbols.** `sources/pleiades/mapper.py`: `parse_place`.

**Confirm first.** Mark the sections.

**Steps.** A fixture with three names, a geometry, a connection.
`add_names`, `add_geometry`, `add_connections`.

**Must stay identical.** The comparison: pleiades.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

### M17. `WofMapper.transform` as methods

- **Ids:** `M17` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG12, BUG13, BUG21 (PR #742), BUG43 (PR #747) merged, BUG44 closed by BUG21: met.

**On main (checked 2027-01-02).** Part done: the 50-line block that rounds and reduces a polygon is now `WofMapper.simplify_ring(ring)` (BUG21, PR #742; BUG43's repeated-point removal inside it, PR #747), and `transform` handles a real MultiPolygon. `polygon(coords)` is no longer needed; the rest of the split is still to do, on the code as those fixes left it (`transform` is now `:115-273`).

**Now.** `sources/wof/mapper.py:115-273`, 159 lines: names from the
properties (`:131-151`); concordances (`:153-167`); the parent
(`:169-184`); the bounding box (`:186-197`); a representative point from
one of three property pairs (`:199-205`); the geometry by type
(`:207-237`); each ring reduced through `simplify_ring` (`:74-113`); the box as a polygon when there is no other (`:243-262`);
`defined_by` (`:264-270`); the wrap.

**Problem.** The longest of the small mappers, and the part with the most
arithmetic is in the middle of it.

**Proposed.** On `WofMapper`: `add_names`, `add_concordances`,
`add_parent`, `bounding_box(rec, props)`, `representative_point(props)`,
`box_polygon(bbox)` (the box as a polygon when there is no other).
(`polygon(coords)` is done: it is `simplify_ring`.)

**Benefit.** The geometry code can be tested without a record.

**Risk: M.** Mapping of wof. Identical by `mapcmp2.py` for wof.

**Decision.** None for the move. It was to go after BUG12, BUG13, BUG21,
BUG43 and BUG44, which are all done (#742, #747): it works on what they
left.

#### Task M17. `WofMapper.transform` as methods

**After.** BUG12, BUG13 and BUG21 merged (BUG43 and BUG44 too, if approved).

**Files and symbols.** `sources/wof/mapper.py`: `transform`.

**Confirm first.** Read `transform` as those two fixes left it; mark the
sections; list the locals each geometry section reads (`bbox`, `point`,
`coords`).

**Steps.** Fixtures: a polygon, a point-only record, a box-only record.
`add_names`, `add_concordances`, `add_parent`, `bounding_box`,
`representative_point`, `box_polygon` (`polygon` exists as `simplify_ring`).

**Must stay identical.** The comparison: wof.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** Half a day.

**Not verified (source).** `WofMapper`'s geometry block (read as an outline only).

### M18. `RorMapper.transform`: the hand-built TimeSpan, and methods

- **Ids:** `M18` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** BUG3 (PR #717) merged: met.

**On main (checked 2027-01-02).** BUG3 (PR #717) moved the external ids into `RorMapper.external_id` (`:123`); the hand-built TimeSpan is still at `:67-75`.

**Now.** `sources/ror/mapper.py:28-121`, 93 lines: the v1/v2 shapes
(`:34-45`); names (`:53-65`); the Formation, with a TimeSpan built by hand
from the year (`:67-75`: `begin_of_the_begin = f"{b}-01-01T00:00:00"`,
`end_of_the_end = f"{b}-12-31T23:59:59"`, a `DisplayName` of the year);
places (`:81-89`); links (`:91-102`); external ids (`:104-112`);
relationships (`:114-117`).

**Problem.** `Mapper.dated_event(top, prop, cls, text)` exists for exactly
`:67-75` (DUP-4.3 moved five other sources to it and did not reach ROR).

**Proposed.** `:67-75` becomes `self.dated_event(top, "formed_by",
model.Formation, str(b))`; `add_names`, `add_places`, `add_links` on
`RorMapper`.

**Benefit.** One fewer hand-built TimeSpan.

**Risk: M.** Mapping of ror. The reviewer checked `make_datetime("1701")`
gives the same two strings; the display name and the property order inside
the TimeSpan must also be the same. Proved by `mapcmp2.py` for ror; if
there is any difference, `:67-75` stays as it is and only the methods move.

**Decision.** None. The equivalents built as `isni<n>` / `wdQ<n>`
(`:104-112`) are BUG3 and merge first.

#### Task M18. `RorMapper.transform`: `dated_event`, methods

**After.** BUG3 merged.

**Files and symbols.** `sources/ror/mapper.py`: `transform`.
`process/base/mapper.py`: `dated_event`, `time_span`.

**Confirm first.** In a Python shell: build the Formation by hand as the
code does for 1701 and by `dated_event(top, "formed_by", model.Formation,
"1701")`; compare `model.factory.toJSON` of both, key order included. Try
a three-digit year and a year before 1000. If any differs, do only the
methods.

**Steps.** A fixture (v2 record with `established`). The `dated_event`
call if the check passed; `add_names`, `add_places`, `add_links`.

**Must stay identical.** The comparison: ror.

**Docs.** None.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

### M19. `Mapper.language(code)` for three-letter codes

- **Ids:** `M19` (assessment structure)
- **Status:** Awaiting Rob's decision: **BASE CLASS**: `Mapper.language(code)`. Recommended: yes.
- **Priority:** 3
- **Source says it needs:** After M16. BASE CLASS.

**On main (checked 2027-01-02).** Open question 51 to Rob: `Mapper.process_langs` has an entry for the empty string (Serbo-Croatian), fixed for GBIF only in PR #735; removing the `""` key is proposed separately. `language("")` in the task's test depends on that answer.

**Now.** "A three-letter code becomes its two-letter form, then the
`Language`" is written three times: `sources/pleiades/mapper.py:133-137`
and `:143-147` (`lang_three_to_two.get(code, code)`, then `if code in
self.process_langs`), and `sources/gbif/mapper.py:76-84`
(`lang_three_to_two.get(code, None)`, then `process_langs.get(...)`). The
two forms differ for a three-letter code that is not in the table: Pleiades
looks the three-letter code itself up; GBIF looks up None.

**Problem.** Three copies of a lookup whose tables are the base's.

**Proposed. BASE CLASS.** `Mapper.language(self, code)` returning the
`model.Language` or None: Pleiades's form (fall back to the code as given).
The three sites call it.

**Benefit.** The base class owns both tables and the lookup over them.

**Risk: M.** Mapping of pleiades and gbif. Identical unless
`process_langs` has a three-letter key that `lang_three_to_two` lacks,
which would give GBIF a language it does not get today; the task lists
`process_langs`'s keys first and stops if there is one.

**Decision.** A method on `Mapper`. Recommended yes.

#### Task M19. `Mapper.language(code)`

**After.** M16 merged. Rob's answer (**BASE CLASS**).

**Files and symbols.** `process/base/mapper.py`: `Mapper`.
`sources/pleiades/mapper.py` (two sites), `sources/gbif/mapper.py` (one).

**Confirm first.** In a shell: `[k for k in mapper.process_langs if len(k)
== 3]` and whether each is a key of `lang_three_to_two`. If a three-letter
key of `process_langs` is not in the table, GBIF's result would change:
stop and report.

**Steps.** A test of `language("eng")`, `("en")`, `("xxx")`, `("")`.
`Mapper.language`; the three sites.

**Must stay identical.** The comparison: pleiades, gbif.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 1 hour.

**Not verified (source).** `process_langs`'s keys (the task lists them first).

### M20. ORCID's and GeoNames's own XML parsing beside `Mapper.parse_xml`

- **Ids:** `M20` (assessment structure)
- **Status:** Awaiting Rob's decision: a parameter on a base-class method (**BASE CLASS**) for two callers with two policies. Recommended: **no** (about fifteen lines saved, and the base method gets a mode switch).
- **Priority:** 3
- **Source says it needs:** After M14 and M15; Rob's yes. BUG52 (the BnF site alone) is done separately (PR #753).

**Now.** `Mapper.parse_xml` (`process/base/mapper.py:239-251`) parses with
`safe_xml`, returns the first match of the mapper's `XML_ROOT`, None when
there is no such element, and **raises** when the XML does not parse. Two
mappers do the same by hand with other policies:
`OrcidMapper.get_dom` (`orcid/mapper.py:48-63`) returns None for no XML and
for unparseable XML, the second with a `maps` event, and `transform` then
finds the root itself (`:121-126`) and returns None without one;
`GnMapper.transform` (`geonames/mapper.py:66-72`) returns None on a parse
failure and **raises** `IndexError` on a missing root (`[0]`, "if doesn't
exist, v broken"), and calls its namespaces `self.namespaces`, not
`self.nss`.

**Problem.** Three failure policies for one job; the base's helper is
there and two XML mappers cannot use it.

**Proposed. BASE CLASS.** `Mapper.parse_xml(self, xml, on_error="raise")`
with `on_error` one of `"raise"` (today's), `"none"` (GeoNames's) and
`"event"` (ORCID's: a `maps` event with `failure="unparseable"`, then
None). ORCID sets `XML_ROOT = "/record:record"` and calls it with
`"event"`; GeoNames sets `XML_ROOT = "/rdf:RDF/gn:Feature"`, renames
`self.namespaces` to `self.nss`, calls it with `"none"`, and keeps a raise
for a missing root.

**Benefit.** One parser for the XML mappers.

**Risk: M.** Mapping of orcid and geonames. Identical records; identical
events for ORCID if the message text is kept.

**Decision.** A parameter on a base-class method for two callers with two
policies. Recommended: **no**. The gain is about fifteen lines and the base
method gets a mode switch. Written out because Rob asked; the task is
ready if the answer is yes.

#### Task M20. `Mapper.parse_xml` with a failure policy

**After.** M14 and M15 merged. Rob's yes (the recommendation is no).
**BASE CLASS.**

**Files and symbols.** `process/base/mapper.py`: `parse_xml`.
`sources/orcid/mapper.py`: `get_dom` and `transform`'s root lookup.
`sources/geonames/mapper.py`: `transform`'s parse, `self.namespaces`.
`tests/test_mapper_parse_xml.py`.

**Confirm first.** `grep -rn "parse_xml(" lux_pipeline`: the existing
callers (they keep `"raise"`). ORCID's event text and fields; GeoNames's
behaviour for unparseable XML (None) and for a missing root (IndexError).

**Steps.** Tests of the three policies in `test_mapper_parse_xml.py`.
`on_error` parameter; ORCID with `"event"` (same message and fields);
GeoNames with `"none"`, raising `IndexError` itself for a missing root;
`self.namespaces` -> `self.nss` (grep its uses).

**Must stay identical.** The comparison: orcid, geonames; ORCID's `maps`
events for an unparseable row.

**Docs.** The "`process/base/mapper.py`" section.

**Not verifiable locally.** The comparison.

**Size.** 3 hours.

### M21. `JapanMapper`: `time_span` narrows the base, and the twin preambles

- **Ids:** `M21` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `sources/japan/mapper.py:74`: `def time_span(self, text)`
overrides `Mapper.time_span(self, text, display=True, require_end=False)`
(`process/base/mapper.py:465`) with fewer parameters. `Mapper.dated_event`
calls `self.time_span(text, display=..., require_end=...)`, so calling the
base's `dated_event` on a `JapanMapper` is a `TypeError`; the mapper uses
its own `add_event` (`:89`) instead. `JapanMapper.transform` (`:140-156`)
and `JapanShMapper.transform` (`:199-211`) open with the same lines: guess
the class, read the label from `prefLabel.literalForm` or `label`, return
None without one, build `top`. They differ in how `rectype` overrides the
guess (`:146-149`, with a debug line, against `:204`).

**Problem.** An override that breaks the base's own caller; a preamble
written twice.

**Proposed.** Rename the override `year_span(self, text)` (its docstring
says "a year as NDL writes it"), and its one caller in `add_event`. A
shared `_begin(self, record, rectype)` on `NdlMapper`, the base of both
(`:15`), returning `(top, rec)` or None, with the `rectype` rule passed in by each.

**Benefit.** `dated_event` works on every mapper; one preamble.

**Risk: M.** Mapping of japan and japansh. Identical by `mapcmp2.py`.

**Decision.** None. (`docs/modules.md` "`sources/japan/`, `artifacts/
ndl.py`" names the method if it names any: the task checks.)

#### Task M21. `JapanMapper`: `year_span`, one preamble

**After.** None.

**Files and symbols.** `sources/japan/mapper.py`: `NdlMapper`,
`JapanMapper.time_span`, `add_event`, `JapanMapper.transform`,
`JapanShMapper.transform`.

**Confirm first.** `grep -rn "time_span(" lux_pipeline/sources/japan`: the
callers of the override. `diff` the two preambles.

**Steps.** Fixtures for a person, a group and a subject heading. Rename to
`year_span`. `NdlMapper._begin(self, record, rectype, override)` only if
the two `rectype` rules can each be passed in without changing either; if
not, leave the preambles and say so.

**Must stay identical.** The comparison: japan, japansh.

**Docs.** `docs/modules.md` "`sources/japan/`, `artifacts/ndl.py`" if it
names `time_span`.

**Not verifiable locally.** The comparison.

**Size.** 2 hours.

**Not verified (source).** `JapanMapper` `:74-95` beyond the signature.

### M22. `ViafMapper.transform` as methods, and one `source_links`

- **Ids:** `M22` (assessment structure)
- **Status:** Awaiting Rob's decision about VIAF's future (no item asks it); then approval of the move.
- **Priority:** 3
- **Source says it needs:** Rob's VIAF decision. M32 is done inside it if both are approved.

**On main (checked 2027-01-02).** BUG23 (the unbound `what`) and BUG24 option (b) (M23) merged in PR #725: `ViafMapper` now has `wikidata_config` and `wikidata_mapper` properties, and `ViafLoader.index_entries` reads `mapper.wikidata_mapper`.

**Now.** `sources/oclc/mapper.py:132-278`, 147 lines: the class from
`nameType` (`:141-146`; the caller's `rectype` is not used); names and the
primary (`:150-175`); equivalents (`:177-200`); dates for a person or
corporate body (`:202-265`); lifespan (`:267-275`); the wrap. `xml =
rec["xml"]` (`:135`) is unused.

The loop over a cluster's `viaf:source` entries (split `which|val`; an LC
id starting `s` is LCSH; skip DNB and BNF; strip FAST's `fst`; strip
spaces; take a WKP link only when the Wikidata reference has the cluster's
class) is written in the mapper (`:180-200`) and again in
`sources/oclc/loader.py:125-146`, and `loader.py:19-28` (`index_key`) does
the LC and space parts a third time. `ViafLoader.index_entries`
(`loader.py:98-107`) reads the mapper's `nss`, `nameTypeMap`,
`viaf_prefixes` and `wikidata_config`.

**Problem.** One normalisation in three places; the load depends on four
of the mapper's attributes.

**Proposed.** `ViafMapper.source_links(self, top, class_name)` yielding
`(which, val, wd_reference)` with the whole loop, the Wikidata check
included and unchanged; `transform` turns each into an equivalent, the
loader into an index key. `transform` as `process_names`,
`process_equivalents`, `process_dates`; the unused `xml` gone.

**Benefit.** The mapping and the index cannot disagree about a link.

**Risk: M.** The VIAF load's `reconcile_id` rows and the VIAF mapping.
Identical (`tests/test_viaf_loader.py`; `loadcmp2.py` and `mapcmp2.py` for
viaf).

**Decision.** Waits on Rob's decision about VIAF's future. The unbound
`what` was BUG23, fixed in #725.

#### Task M22. `ViafMapper`: methods and `source_links`

**After.** Rob's VIAF decision.

**Files and symbols.** `sources/oclc/mapper.py`: `ViafMapper.transform`.
`sources/oclc/loader.py`: `index_key`, `ViafLoader.index_entries`.
`tests/test_viaf_loader.py`.

**Confirm first.** `diff` the two loops; list every difference (expected:
`to_plain_string`; how the cluster's class is found for the WKP check;
what is done with a link).

**Steps.** A mapping fixture with LC `n`, LC `s`, FAST, WKP of the right
and wrong class, DNB. `source_links` on the mapper; both callers use it;
`index_key` keeps only what the loop does not already do.
`process_names`, `process_equivalents`, `process_dates`. Delete `xml`,
and M32's two tables.

**Must stay identical.** `tests/test_viaf_loader.py`; `loadcmp2.py` and
the comparison for viaf.

**Docs.** None.

**Not verifiable locally.** Both.

**Size.** 1 day.

### M29. `test_birth_death` has two bodies

- **Ids:** `M29` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** After M5 (or inside M5's PR if Rob prefers one base-class change).

**Now.** `process/utils/mapper_utils.py:145-196`: `if type(person) ==
dict:` reads `person["born"]["timespan"]["begin_of_the_begin"]` and the
death the same way; `else:` reads the same from a crom object with
`hasattr`; then one comparison (`:184-196`). The dict form has one caller,
the Cleaner (`final/mapper.py:892`); the crom form has five (M5) and the
unconfigured `fast`.

**Problem.** One function, two inputs, told apart by a type test.

**Proposed.** After M5: `lifespan_possible(begin, end)` holding the
comparison (`:212-224`); `Mapper.drop_impossible_lifespan` reads the two
values from the crom object (the `else` branch) and calls it; the Cleaner
reads them from the dict and calls it. `test_birth_death` stays as a
two-line function for `fast` until DUP-2.2 removes that source, or goes at
once if `fast` is changed in the same PR.

**Benefit.** Each caller reads its own shape; the rule is one small
function with a test.

**Risk: M.** Mapping of the five sources and merge (the Cleaner).
Identical: `mapcmp2.py` for lcnaf, ulan, dnb, bne, viaf; P0 for the
Cleaner.

**Decision.** None. After M5; small enough to be part of M5's PR if Rob
prefers one base-class change to two.

#### Task M29. `test_birth_death`: one rule, two readers

**After.** M5 merged.

**Files and symbols.** `process/utils/mapper_utils.py`: `test_birth_death`.
`process/base/mapper.py`: `drop_impossible_lifespan`.
`sources/lux/final/mapper.py`: the lifespan block. `sources/fast/mapper.
py`.

**Confirm first.** `grep -rn "test_birth_death" lux_pipeline tests`.

**Steps.** A test of `lifespan_possible(begin, end)`: over 122 years; end
before begin; BC dates; an unparseable value (True). `lifespan_possible`
in `mapper_utils`; the base method reads the crom values; the Cleaner the
dict values; `test_birth_death` reduced to a call for `fast`, or removed
with `fast`'s call changed.

**Must stay identical.** The comparison: lcnaf, ulan, dnb, bne, viaf;
P0a's lifespan case; `mergecmp.py`.

**Docs.** None.

**Not verifiable locally.** The comparisons.

**Size.** 2 hours.

### M31. `WdLoader` subclasses `WdFetcher`

- **Ids:** `M31` (assessment structure)
- **Status:** Awaiting Rob's approval (proposed 2026-12-25; no question beyond approve or not).
- **Priority:** 3
- **Source says it needs:** Nothing.

**Now.** `sources/wikidata/loader.py:8`: `class WdLoader(WdFetcher,
WdConfigManager, Loader)`, and `__init__` calls `WdFetcher.__init__`
(`:19`), which opens a `requests.Session` the loader never uses. The
loader inherits `fetch` and `fetch_many`. It wants one method:
`WdFetcher.post_process` (`wikidata/fetcher.py:71`), which turns an entity
into the form the datacache keeps (`loader.py:29`).

**Problem.** A loader that is also a fetcher, for one method.

**Proposed.** `post_process` moves to `WdConfigManager`
(`wikidata/base.py`), which both `WdFetcher` and `WdLoader` already
inherit; `WdLoader(WdConfigManager, Loader)`. `self._modified` (`:20`) is
unchanged.

**Benefit.** The loader opens no session and has no `fetch`.

**Risk: L.** Load of wikidata. Identical rows (`tests/test_wikidata_loader.
py`; `loadcmp2.py` for wikidata). The class path
`sources.wikidata.loader.WdLoader` does not change.

**Decision.** None. If `post_process` reads fetcher state (the task reads
it first), it stays on the fetcher and the loader calls
`self.config["fetcher"].post_process` instead.

#### Task M31. `WdLoader` no longer a `WdFetcher`

**After.** None.

**Files and symbols.** `sources/wikidata/loader.py`: `WdLoader`.
`sources/wikidata/fetcher.py`: `WdFetcher.post_process`.
`sources/wikidata/base.py`: `WdConfigManager`.

**Confirm first.** Read `post_process` whole: every `self.` it reads must
be on `WdConfigManager`. `grep -n "self\.\(session\|fetch\|headers\|
networkmap\|enabled\)" lux_pipeline/sources/wikidata/loader.py`: none.

**Steps.** Move `post_process` to `WdConfigManager` (or, if it reads
fetcher state, call the source's fetcher from the loader); `class
WdLoader(WdConfigManager, Loader)`; drop the `WdFetcher.__init__` call.

**Must stay identical.** `tests/test_wikidata_loader.py`; `loadcmp2.py`
for wikidata.

**Docs.** None. pipeline-configs: the class path is unchanged; say so.

**Not verifiable locally.** `loadcmp2.py`.

**Size.** 1 hour.

**Not verified (source).** Whether `WdFetcher.post_process` reads fetcher state beyond `:71-85`.

### P20. `merge_slice` and `reconcile_slice`: 365 and 250 lines

- **Ids:** `P20` (assessment structure)
- **Status:** Awaiting Rob's decision: cut the two slice functions. Recommended: **don't** (CLAUDE.md: the loops in `process/phases/` are not edited). Confirming "don't" is itself the decision.
- **Priority:** 3
- **Source says it needs:** Not started unless Rob lifts the rule; then P0b and the reconcile assertion comparison first.

**Now.** `process/phases/merge.py:86-450`, `merge_slice`: one function of
365 lines. `process/phases/reconcile.py:211-460`, `reconcile_slice`: 250
lines. Each is the set-up for a slice followed by the loop over its
records, with the `with timer.stage(...)` blocks that the timing report
reads. They are the two longest functions in `process/`.

**Problem.** By the measure used for every other item here (a long run of
sections that share locals) these two are the worst cases in the package.
A reader has to hold the whole loop to change one line of it.

**Proposed.** Nothing. CLAUDE.md: "the loops in `process/phases/` were moved
verbatim and are not edited", and "Never edit a `with timer.stage(...)`
block". The loops were kept verbatim so that a build's output could be
compared before and after the refactor; base-record selection inside
`merge_slice` already delegates to `ClusterClaims.claim_member`. The items
that do touch these files change set-up lines only and say so (P2, P11,
P15; architecture IN20 is specified so that no loop line changes).

**Benefit.** None claimed.

**Risk: H** if it were done: every record of reconcile and merge, and every
stage timing.

**Decision.** Recommend **don't**. Written out so that the finding is on
record with its reason. If Rob ever lifts the rule, the order would be: P0
(merge) and the reconcile assertion comparison first, then the set-up
before the loop as a method of the manager, and the loop body last.

#### Task P20. `merge_slice` and `reconcile_slice`: not to be done

**After.** Not started: the recommendation is "don't" (CLAUDE.md: the loops
in `process/phases/` are not edited).

**Files and symbols.** `process/phases/merge.py`: `merge_slice`.
`process/phases/reconcile.py`: `reconcile_slice`.

**Confirm first.** Nothing to confirm unless Rob lifts the rule.

**Steps.** None. If Rob decides otherwise, this entry is rewritten first:
P0b for merge and the reconcile assertion comparison are prerequisites,
and no `with timer.stage(...)` block is cut.

**Must stay identical.** Everything: no change is made.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** None.

### M38. `QleverMapper.transform`: 512 lines

- **Ids:** `M38` (assessment structure)
- **Status:** Awaiting Rob's decision: split `QleverMapper.transform`. Recommended: **don't**; reconsider after the MarkLogic export has gone, with an export timing before and after.
- **Priority:** 3
- **Source says it needs:** Not started.

**Now.** `sources/lux/qlever/mapper.py:249-760`: one method, 512 lines, the
longest in the package. It binds its namespaces and triple builders to
locals on purpose (`:268-271`), for speed in the export's inner loop, and
then walks the record class by class.

**Problem.** Too long to read in one sitting; a change to one class's
triples is made in the middle of it.

**Proposed.** Nothing now. The 2026-12-24 review left it alone for two
reasons that still hold: the local bindings are a measured optimisation
(export is the phase the 2026-12-18 build work shortened), and splitting
the method means passing those locals to every piece or giving the
optimisation up; and the method is pinned by 37 tests that would have to
be re-cut. M2 (the constructor's idmap reads) is the one change proposed in
this file.

**Benefit.** None claimed.

**Risk: M** if it were done: every exported triple; proved only by P0b's
N-Triples output or a full export diff.

**Decision.** Recommend **don't**. Reconsider after the MarkLogic export
has gone (the QLever mapper is then the only export mapper and may change
for other reasons), and only with an export timing before and after.

#### Task M38. `QleverMapper.transform`: not to be done

**After.** Not started: the recommendation is "don't".

**Files and symbols.** `sources/lux/qlever/mapper.py`:
`QleverMapper.transform`.

**Confirm first.** Nothing unless Rob decides otherwise; then an export
timing on databox_dev before any change.

**Steps.** None. If Rob decides otherwise: one PR per record class's
section, the local bindings passed as one small object, each checked by
the 37 existing tests unchanged and P0b's N-Triples output.

**Must stay identical.** Every triple and its order in the file.

**Docs.** None.

**Not verifiable locally.** Export timing; a full export diff.

**Size.** None now; a week if done.

### AR6b. `BUILD_PHASES` in `progress.py`

- **Ids:** `AR6b` (assessment architecture; from arch B, I)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `cli/build.py`: AR6b, IN9, AR6c; `progress.py`: AR6b, AR10, IN9 (`Runs.previous_build`).

**Proposal** (kind: move; risk: L; base class: no):

**Now.** `cli/build.py:110`: `PHASES = ("clear", "artifacts", "reconcile",
"identify", "merge", "portal", "export")`. `process/base/uploader.py:95`:
the same tuple as `BUILD_PHASES`, copied because `process/` may not import
`cli/`, pinned equal by `tests/test_idmap_backup.py:293`.
`process/utils/timing_report.py:42-48`: `PHASE_ORDER`, its own vocabulary
(`"sheets"`, `"export-merged"` and others that are no longer a step;
`"artifacts"` missing).

**Problem.** Two copies kept equal by a test; the timing report sorts a
build's `artifacts` and `export-lmdb` runs last, by name.

**Proposed.** `BUILD_PHASES` in `progress.py` beside `DRIVER_COMMANDS`
(the module both `cli/` and `process/` import). `uploader.BUILD_PHASES` is
deleted and its readers use `progress`'s; `cli/build.PHASES` is that
object. `timing_report.PHASE_ORDER` is built from it plus the sub-step
names `build.CommandHandler.steps` uses; names no step has any more are
dropped (old flat runs are not read since #396).

**Benefit.** One tuple; the report in build order.

**Risk: L.** The build's plan and `after` values are pinned by tests.

**Decision.** None.

**Task** (`BUILD_PHASES` in `progress.py` (move)):

**After.** None.

**Files and symbols.** `progress.py` (beside `DRIVER_COMMANDS`).
`cli/build.py`: `PHASES`. `process/base/uploader.py`: `BUILD_PHASES`,
`UPLOAD_AFTER`. `process/utils/timing_report.py`: `PHASE_ORDER`.
`tests/test_idmap_backup.py:293`.

**Confirm first.** `grep -rn "BUILD_PHASES\|PHASE_ORDER\|build\.PHASES\|import PHASES" lux_pipeline tests --include=*.py`
and read each. Read `build.CommandHandler.steps` for the sub-step names a
run directory can have.

**Steps.**
1. Test first: `timing_report.PHASE_ORDER` contains every name
   `build.CommandHandler.steps` can produce, in build order; a report with
   an `artifacts` and an `export-lmdb` run orders them in place.
2. `progress.BUILD_PHASES`; delete `uploader.BUILD_PHASES` and change its
   readers; `cli/build.PHASES = BUILD_PHASES`.
3. `PHASE_ORDER`: the pre-build names (`download`, `harvest`, `load`),
   then each build phase followed by its sub-steps. Drop names no step has
   (`sheets`, `export-merged`, ...): old flat runs are not read (#396). Say
   so in the PR.
4. The pinning test becomes a test that there is one tuple.

**Must stay identical.** `lux build`'s plan and `lux upload`'s `after`
values (`tests/test_cli_build.py`, `test_idmap_backup.py`,
`test_uploads.py`).

**Docs.** `docs/modules.md` `progress.py`, `cli/build.py`, uploader
sections.

**Not verifiable locally.** `lux timing-report` over a real build's runs on
databox_dev (order only).

**Size.** About 30 lines. Two hours.

### AR8. `SnapshotIdMap` is an `AbstractIdmap`; what arch D adds beyond INF-1

- **Ids:** `AR8` (assessment architecture; from arch D)
- **Status:** Awaiting Rob's decision: D3's second sub-decision (`SnapshotIdMap` an `AbstractIdmap`; recommended yes); section below. **BASE CLASS** (a class gains a base). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** INF-1 (#704) and IN2 (done in #704) are merged, so it can start; waits on D3. BASE CLASS. Shares files with other items (merge in this order, never two open together): `storage/idmap/abstract.py`, `tests/test_idmap_abstract.py`: INF-1, AR1, IN2, AR8; `storage/idmap/snapshot.py`: IN2, AR8.

**Proposal** (kind: addition; risk: L; base class: **yes**):

**Now.** `SnapshotIdMap` (`storage/idmap/snapshot.py:262`) has no base
class; it lacks `iter_keys`, `__len__`, `is_token`, `update`, and is not in
the conformance test's `MAPS` (`tests/test_idmap_abstract.py:20`). "Is this
the idmap" is otherwise decided by exact type (`snapshot.py:408`, B2's
recorded decision, #691) and by `isinstance(master, postgres.IdMap)`
(`subsidiary.py:247, 597`). `memory.IdMap.mint(key, slug="")`
(`memory.py:194`) lacks the abstract's `typ` (`abstract.py:167`). The
comment at `process/reference_manager.py:410` still names a Redis backend.

**Problem.** Merge and export are handed a `SnapshotIdMap` in place of the
idmap, and nothing checks that it answers what an idmap answers.

**Proposed.** `class SnapshotIdMap(AbstractIdmap)`: the read methods it has
stay; every inherited write refuses with `ReadOnlyIdMapError`; `iter_keys`
and `__len__` over the snapshot. It joins the conformance test for the read
half. `memory.IdMap.mint` takes `typ=""`. The Redis comment goes. INF-1
already declares `enable_memory_cache` / `disable_memory_cache`,
`iter_items`, `is_empty`, `master_name`; `delete_empty_yuids` is AR1;
`strict` is IN2; reading the distribution store through its class is
**already planned as DUP-3.12** (new there: `LmdbFile.items_with_prefix`,
about 10 lines, since `items_from` scans whole databases).

**Benefit.** `isinstance(x, AbstractIdmap)` is true of everything the
phases are handed as an idmap.

**Risk: L.** No read path changes; merge reads the same values.

**Decision.** D3's second sub-decision. **BASE CLASS** (a class gains a
base). The exact-type test in `IdmapSnapshot.supported` stays (B2, #691).

**Decision D3. Storage abstracts: what is left after INF-1 (AR8, IN2)**

**Decided 2026-12-25** for the main question: defaults and class attributes
on the bases, `isinstance(PostgresStorage)` for maintenance, identify's and
backup's probes left (INF-1). Of the three sub-decisions, the first
(`strict` on `get_multi`, IN2) was done in #704; two remain, each **BASE
CLASS**:

- `SnapshotIdMap` as an `AbstractIdmap` subclass, in the conformance test
  (AR8). Recommended: yes.
- `AbstractReferenceQueue(AbstractMap)` for the eleven queue methods
  `ReferenceManager` calls. Recommended: not now. Only
  `postgres.ReferenceMap` implements them; write the abstract when a second
  queue exists.

**Task** (`SnapshotIdMap` is an `AbstractIdmap` (addition) **BASE CLASS**):

**After.** INF-1 and IN2 merged. Waits on D3.

**Files and symbols.** `storage/idmap/snapshot.py`: `SnapshotIdMap`,
`ReadOnlyIdMapError`, `_refuse`. `storage/idmap/memory.py`: `mint`.
`process/reference_manager.py` (the comment naming Redis).
`tests/test_idmap_abstract.py`: `MAPS`.

**Confirm first.** `grep -n "^class SnapshotIdMap" lux_pipeline/storage/idmap/snapshot.py`
(no base). List `AbstractIdmap`'s and `AbstractMap`'s public methods and
mark which `SnapshotIdMap` defines, which it refuses, which it would
inherit.

**Steps.**
1. Tests first: the snapshot in the conformance test for reads
   (`get`, `get_multi`, `get_cluster`, `has_item`, `iter_keys`, `__len__`);
   every write method raises `ReadOnlyIdMapError`, the inherited ones
   included (`update`, `mint`, `assign_bulk`, `clear`, `delete`).
2. `class SnapshotIdMap(AbstractIdmap)`; do not call a base `__init__` that
   opens anything; `iter_keys` and `__len__` over the snapshot file.
3. `memory.IdMap.mint(key, slug="", typ="")`.
4. The Redis comment in `reference_manager.py` rewritten.

**Must stay identical.** Every value a snapshot answers
(`tests/test_idmap_snapshot.py`, `test_pinned.py`). `IdmapSnapshot.supported`
keeps its exact-type test.

**Docs.** `docs/modules.md` `storage/idmap/snapshot.py`,
`storage/idmap/abstract.py`.

**Not verifiable locally.** A merge reading the real snapshot: the next
databox_dev build's merge (no separate run).

**Size.** About 40 lines. Three hours.

### AR11. `lux_pipeline/__init__.py`

- **Ids:** `AR11` (assessment architecture; from arch H)
- **Status:** Awaiting Rob's decision: D5 (add `lux_pipeline/__init__.py`, recommended unless a second distribution installs modules into `lux_pipeline`; or keep the namespace package); section below. It reverses a choice CLAUDE.md states. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing before it; waits on D5.

**Proposal** (kind: fix; risk: L; base class: no):

**Now.** `pyproject.toml:52` has `namespaces = true` and there is no
`lux_pipeline/__init__.py`; six sub-packages have one.

**Problem.** D5: two checkouts on `sys.path` mix silently.

**Proposed.** One empty file; CLAUDE.md's first paragraph and
`docs/codebase.md` lose "namespace package". A test asserts
`lux_pipeline.__file__` is not None.

**Benefit.** The first checkout on the path wins whole.

**Risk: L.** None to a build. On databox_dev the checkout is installed
editable: confirm the import after the pull.

**Decision.** D5: a fix that reverses a stated choice.

**Decision D5. `lux_pipeline/__init__.py` (AR11)**

CLAUDE.md states the choice: "a namespace package: no `__init__.py`". Its
effect is that every `lux_pipeline` directory on `sys.path` is a portion of
one package, so two checkouts' modules can mix in one process with no
error. Agents working in worktrees meet this. Six sub-packages already have
an `__init__.py` (`cli/`, `web/`, `web/api/`, `web/routers/`,
`process/tasks/`, `process/phases/`).

| Option | Cost | Risk |
|---|---|---|
| **(a) add one empty `__init__.py`** (recommended, if the answer below is no) | One file; one sentence of CLAUDE.md and of `docs/codebase.md`. `importObject` paths, `python -P -m lux_pipeline.cli._entry` and `packages.find` are unaffected. | None to a build. |
| (b) keep the namespace package | None. | The hazard stays; say so in `docs/install.md`. |

The question only Rob can answer: is there, or will there be, a second
distribution that installs modules into `lux_pipeline` (a private source
package, say)? If yes, the namespace package is doing a job and (b) is
right. Unblocks: AR11; it removes a hazard for every worktree-based task.

**Task** (`lux_pipeline/__init__.py` (fix)):

**After.** None. Waits on D5.

**Files and symbols.** New `lux_pipeline/__init__.py`. `pyproject.toml`.
`CLAUDE.md`, `docs/codebase.md`.

**Confirm first.** `find lux_pipeline -name __init__.py -not -path '*/old/*'`:
six, none at the top. `grep -n "namespaces" pyproject.toml`.

**Steps.** Test first: `import lux_pipeline; assert lux_pipeline.__file__`.
Add the empty file. Check `pip install -e .` in a scratch venv finds the
same packages (`namespaces = true` may stay). CLAUDE.md's first paragraph
and `docs/codebase.md` lose "namespace package: no `__init__.py`".

**Must stay identical.** Every import; `python -P -m
lux_pipeline.cli._entry help`.

**Docs.** As above.

**Not verifiable locally.** On databox_dev after the pull: `python -c
"import lux_pipeline; print(lux_pipeline.__file__)"` and `lux help`.

**Size.** One file, two doc sentences. Thirty minutes.

### AR15. A `Phase` registry

- **Ids:** `AR15` (assessment architecture; from arch Q3)
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started unless Rob overrides the recommendation.

**Proposal** (kind: **don't**; risk: L; base class: no):

**Now.** "A phase" has no one definition: its name and order in
`cli/build.PHASES`, its inputs in each manager's `check` and `clear_stale`,
its run directory in `build.CommandHandler.steps` and `progress`, its facts
as class attributes of its handler (`cli/_handler.py:69-113`).

**Problem.** The knowledge is spread over four places.

**Proposed (by the question the review was asked).** A registry: one table
of `Phase(name, handler, reads, writes, check)` that `lux build`,
testinstall, the web and the timing report iterate.

**Benefit.** One place to read what a phase is.

**Risk: L.** But it contradicts `docs/modules.md`, `cli/_entry.py` section:
"The facts about a command are class attributes of its handler, never
tables keyed by its name."

**Decision.** Recommended: **don't**. AR6 gives the same answers with the
facts on the classes.

**Task** (A `Phase` registry: not to be done):

**After.** Not started: the recommendation is "don't". AR6 answers the
same need.

**If Rob decides otherwise.** Files: a new `process/phases/registry.py`;
`cli/build.py`, `progress.py`, `timing_report.py`, `web/api/commands.py`.
Confirm first: `docs/modules.md` `cli/_entry.py` section's "never tables
keyed by its name", which the change would have to rewrite. Steps: one
`Phase` dataclass per build phase; `PHASES` derived; the four readers
changed. Must stay identical: the build's plan. Docs: `docs/modules.md`,
`docs/rebuild.md`. Size: a day.

### AR16. `AbstractReferenceQueue`

- **Ids:** `AR16` (assessment architecture; from arch D)
- **Status:** Awaiting Rob's decision; the recommendation is **not now**, and confirming it is the approval of no change. **BASE CLASS** if done. D3's third sub-decision (`AbstractReferenceQueue`; recommended not now). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started; write it with a second reference queue.

**Proposal** (kind: **not now**; risk: L; base class: **yes**):

**Now.** `ReferenceManager` calls `merge_refs`, `popitems`, `get_multi`,
`delete_multi`, `iter_items` unguarded
(`process/reference_manager.py:190-464`) and probes `prepare_queue` (`:71`),
`marks_claims` / `mark_done` (`:81-82`), `queue_length` (`:292`),
`get_multi_pair` (`:411`), `release_claims` (`reconcile_task.py:312`). Only
`postgres.ReferenceMap` implements any.

**Problem.** The interface `ReferenceManager` is written against is not
written down; the tests' in-memory queues re-derive it.

**Proposed.** `class AbstractReferenceQueue(AbstractMap)` in
`storage/idmap/abstract.py` declaring the eleven methods (about 40 lines);
`ReferenceMap` and the tests' queue (`tests/memory_refs.py`) subclass it;
the six probes become calls.

**Benefit.** A second queue could be written from the abstract.

**Risk: L.** No behaviour change; the probes are in reconcile's reference
loop set-up, which is not edited.

**Decision.** Recommended: **not now**. There is one implementation and no
second planned; INF-1 left the queue's probes. Write it with the second
queue. **BASE CLASS.**

**Task** (`AbstractReferenceQueue`: not now **BASE CLASS**):

**After.** Not started. Write it with a second queue implementation.

**If Rob decides otherwise.** Files: `storage/idmap/abstract.py`,
`storage/idmap/postgres.py` (`ReferenceMap`), `process/reference_manager.py`,
`process/tasks/reconcile_task.py` (`release_claims`), `cli/write_refs.py`,
`tests/memory_refs.py`, `tests/test_update_patterns.py` (`Queue`). Confirm
first: `grep -n "getattr(.*\(prepare_queue\|marks_claims\|mark_done\|queue_length\|get_multi_pair\|release_claims\)" lux_pipeline -r`.
Steps: tests first (a conformance test over `ReferenceMap` on a fake
connection and the in-memory queue); the abstract with the eleven methods;
the six probes become calls. Must stay identical: the order references are
popped in (`tests/test_reference_queue_claim.py`); reconcile assertion
files on ycba within main's spread. Docs: `docs/modules.md`
`storage/idmap/abstract.py`. Size: about 40 lines and tests; half a day.

### AR17. Build a source's components on first use

- **Ids:** `AR17` (assessment architecture; from arch A)
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Revisit only if AR5a's timing line shows more than a few seconds a worker (D2). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started; after AR5a's measurement if ever.

**Proposal** (kind: **don't**; risk: M; base class: no):

**Now.** Every worker runs `instantiate_all`: every component of all 31
configured sources, about two connections and sixty catalogue queries a
process (`storage/postgres/base.py:177-183, 426-440`), whether the phase
touches the source or not. Not measured.

**Problem.** Start-up work a phase may not need; it is why `AppState` and
`records` avoid `instantiate_all`.

**Proposed.** `Source.__getitem__` builds the component asked for on first
access; `instantiate_all` becomes a no-op kept for callers that want
everything.

**Benefit.** A worker opens only what it reads.

**Risk: M.** Connections open mid-phase; a missing class or bad record is
found when first read, not at start; `instantiate_all` running every
`__init__` is the check the rule "a component's `__init__` opens no files"
relies on.

**Decision.** Recommended: **don't**, until AR5a's timing line shows the
cost is more than a few seconds a worker (D2).

**Task** (Build a source's components on first use: not to be done):

**After.** Not started. Reconsider only if AR5a's timing line shows more
than a few seconds a worker.

**If Rob decides otherwise.** Files: `config.py` (`Source`),
`runtime.py`, `process/tasks/_task_manager.py`. Confirm first: the measured
seconds. Steps: tests first (a worker that reads one source builds one);
`Source.__getitem__` building on a miss for component names;
`instantiate_all` kept for `lux testinstall`. Must stay identical: records;
but when a failure surfaces changes, which is the reason not to. Size: a
day, plus a databox_dev build.

### AR18. `all_configs` as an attribute only

- **Ids:** `AR18` (assessment architecture; from arch A)
- **Status:** Awaiting Rob's decision; the recommendation is **not now**, and confirming it is the approval of no change. Wait until AR5a has been in a build, then spec it against the code as it is. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After AR5a, and a build with it.

**Proposal** (kind: **not now**; risk: M; base class: no):

arch proposal A, step 3.

**Now.** `cfg["all_configs"] = self` (`config.py:1001`; also `:800` for
maps, `:829` for config stores, `artifacts/download.py:113`). 49 lines read
it. `config_store.py:25-26` warns "Never the live dict" because of it and
`ArtifactRecord.sha256` strips it (`artifacts/record.py:91`).

**Problem.** The whole `Config` is a value inside a configuration record.

**Proposed.** After AR5a: readers use `source.configs`; `build()` stops
setting the key; `merge_configs` and `sha256` lose the special case. Maps
and config stores need the same treatment (they are not `Source`s).

**Benefit.** A record is data again; two workarounds go.

**Risk: M.** 49 readers, including every base component's `__init__`, and
source classes outside the package's tests (`sources/lc/mapper.py:64`,
`sources/lux/final/mapper.py:23`).

**Decision.** Recommended: **not now**. Wait until AR5a has been in a
build; then spec it against the code as it is.

**Task** (`all_configs` as an attribute only: not now):

**After.** Not started. After AR5a has been in a build.

**If Rob decides otherwise.** Files: every reader of `all_configs` (49
lines: `grep -rn "all_configs" lux_pipeline --include=*.py`), `config.py`
(`merge_configs`, `instantiate_map`, `instantiate_config`),
`config_store.py:25-26`, `artifacts/record.py:91`,
`artifacts/download.py:113`. Steps: tests first; components read
`config.configs` (a `Source` attribute; caches are built from a merged
plain dict, so they need the `Config` passed another way: design question,
ask Rob); `build()` stops setting the key. Must stay identical:
`mapcmp2.py` on all sources; `ArtifactRecord.sha256` of every record
(manifest staleness must not flip). Size: two days.

### AR19. The update's export through the build's code

- **Ids:** `AR19` (assessment architecture; from arch Q2), lands in `DUP-4.4` and `STRUCT-C2` (outstanding)
- **Status:** Not a separate task: it lands in DUP-4.4 / STRUCT-C2 (outstanding), when the MarkLogic export goes. Neither is started. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** DUP-4.4 / STRUCT-C2; the MarkLogic export being dropped.

**Proposal** (kind: lands in DUP-4.4, STRUCT-C2; risk: M; base class: no):

**Now.** `ExportStep.marklogic_line` and `discovery_lines`
(`process/update/export.py:308-334`) restate `export_slice`'s per-record
transform (`process/phases/export.py:185-200`) and `NtFile.lines`
(`:287-303`). Confirmed drift: the event's key is `str(row.get("yuid") or
uuid_of(id))` (`update/export.py:312`) against `str(rec["yuid"])`
(`phases/export.py:185`), and the update deep-copies each row for each
mapper (`:266, :272`).

**Problem.** An update can write a record differently from a build.

**Proposed.** **Already planned as DUP-4.4 and STRUCT-C2**
(`ExportFile`): `ExportStep.write_records` calls the build's `ExportFile`.
Nothing new but the drift above, which is evidence for DUP-4.4.

**Benefit.** One transform for both.

**Risk: M.** Output must be byte-identical (DUP-4.4's own check).

**Decision.** Lands in DUP-4.4 / STRUCT-C2, when the MarkLogic export goes (the
MarkLogic half goes with it). No separate task.

**Task** (The update's export through the build's code: no task here):

Lands in DUP-4.4 and STRUCT-C2. When that task is written, add the
drift this review confirmed as a test: the event key for a row with no
`yuid` (`process/update/export.py:312` against `process/phases/export.py:185`).

#### The same item in earlier reviews (outstanding.md): STRUCT-C2. `ExportFile` for the record and triple files

- **Ids:** `STRUCT-C2` (outstanding), `AR19` (assessment architecture; lands here and in DUP-4.4)
- **Status:** Awaiting Rob's decision: now, or with the removal of the MarkLogic export (recommended: with the removal; MarkLogic is to be dropped "in the next few months", Rob 2026-12-22).
- **Priority:** unset
- **Source says it needs:** Rob's approval and the answer to "when". MarkLogic is to be dropped "in the next few months" (Rob, 2026-12-22).

- **From:** `docs/structure-2026-12-24.md` C2; tasks "C2. `ExportFile`".
- **Kind:** move
- **Status on 2026-12-25:** not started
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
- **Size:** S; one module and its manager.

#### The same item in earlier reviews (outstanding.md): DUP-4.4. The update's export restates the build's

- **Ids:** `DUP-4.4` (outstanding), `AR19` (assessment architecture; lands here and in STRUCT-C2)
- **Status:** Not yet proposed to Rob. The MarkLogic half waits for MarkLogic to go (with STRUCT-C2). The assessment's AR19 is recommended to land here.
- **Priority:** unset
- **Source says it needs:** **Opus writes, Fable reviews.** An update on databox_dev compared (the update test of #633).

- **From:** `docs/duplication-2026-12-23.md` 4.4. Assessment AR19 "lands in
  dup 4.4 / C2".
- **Kind:** move
- **Status on 2026-12-25:** not started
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
- **Size:** S for the QLever half.

### IN8. Real stores over a fake connection; nine guards go

- **Ids:** `IN8` (assessment architecture; from STO-13)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN2 to IN7 (IN2, IN3, IN5, IN7 done in #704; IN4 and IN6 partly) and IN42 to IN45. Last of the storage items. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8; `storage/cache/postgres.py`: INF-1, DUP-3.12's iterators, IN44, IN45, IN46, IN8.

**Proposal** (kind: move; risk: L; base class: no):

STO-13.

**Now.** Nine guards in `storage/idmap/postgres.py:305, 344-345,
1797-1805` and `storage/cache/postgres.py:170-172, 193, 563-565, 1278`
exist for instances twelve test files make with `object.__new__`, skipping
`__init__`.

**Problem.** Production code defends against objects only tests create.

**Proposed.** One fixture module in `tests/` that constructs a real
`IdMap`, `PooledCache` and `ReferenceMap` through `__init__` over a fake
connection (the `FakeCursor` pattern of `tests/test_idmap_get_cluster.py`);
the twelve files use it; then the guards go.

**Benefit.** Tests exercise `__init__`; nine guards removed.

**Risk: L.** No SQL changes.

**Decision.** None. Last of the storage items.

**Task** (Real stores over a fake connection; nine guards go (move)):

**After.** IN2 to IN7 and IN42 to IN45 merged (the last of the storage
items).

**Files and symbols.** `storage/idmap/postgres.py`,
`storage/cache/postgres.py` (the guards for attributes `__init__` sets).
The twelve test files that call `object.__new__` or `Class.__new__`.
`tests/test_idmap_get_cluster.py` (the `FakeCursor` pattern).

**Confirm first.** `grep -rln "__new__(" tests` (12);
`grep -n "getattr(self, \"_\|hasattr(self, " lux_pipeline/storage/idmap/postgres.py lux_pipeline/storage/cache/postgres.py`.

**Steps.** A fixture module `tests/pg_fakes.py`: `fake_idmap(**config)`,
`fake_cache(**config)`, `fake_refs()` building real instances through
`__init__` with `psycopg2.connect` and the pool faked. Convert the twelve
files (commit 1; suite green with the guards still in). Remove the guards
(commit 2).

**Must stay identical.** No SQL text. The 19 Postgres-stubbing test
modules.

**Docs.** `tests/README.md` (if AR13 merged): one line on the fixture.

**Not verifiable locally.** Nothing.

**Size.** Half a day.

### IN10. `artifact_path` and `index_path` on `Artifact`

- **Ids:** `IN10` (assessment architecture; from CFG-3)
- **Status:** Awaiting Rob's decision: whether `Config` keeps one-line `artifact_path` / `index_path` for the short spelling. Recommended: no (a kept one is a shim). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** ART-1 is merged (#703). Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`); `artifacts/cache.py`, `artifacts/artifact.py`: ART-1, IN9, IN10, IN11.

**Proposal** (kind: move; risk: L; base class: no):

CFG-3. After ART-1.

**Now.** `config.py:476-521` (`artifact_path`, 45 lines) decides where an
artifact's file is read from: the cache's path with a staleness warning,
else `<data_dir>/<file>` with a "has not been made" warning, else a legacy
file with a "no record" warning. `index_path` (`:901-919`) repeats the
staleness warning for an index. 7 package callers, 26 test calls.

**Problem.** Rules about artifacts on `Config`; the `<data_dir>` fallback
is the second place a file can come from that `docs/data-files.md` lists
as the disaster-recovery gap.

**Proposed.** `Artifact.read_path(file)` and `Artifact.index_path(warn)`;
the callers (`process/base/reconciler.py` ×2, `reconcile_task.py`,
`cli/list.py`, `cli/_targets.py`, `artifacts/stores/base.py`) reach them
through `cfgs.artifacts_cache.artifact(name, check_sources=False)`. The
two `Config` methods are deleted. The fallbacks and warnings move
verbatim; removing the `<data_dir>` fallback is a separate question, not
proposed.

**Benefit.** `config.py` loses 60 lines that are not about configuration.

**Risk: L.** The reconcilers open their indexes through this path: the
paths returned must be equal.

**Decision.** Whether `Config` keeps one-line `artifact_path` /
`index_path` for the short spelling. Recommended: no (a kept one is a
shim).

**Task** (`artifact_path` and `index_path` on `Artifact` (move)):

**After.** ART-1 merged. Not beside AR5a, IN20 (same file).

**Files and symbols.** `config.py`: `artifact_path`, `index_path`.
`artifacts/artifact.py`. Callers: `process/base/reconciler.py` (two),
`process/tasks/reconcile_task.py`, `cli/list.py`, `cli/_targets.py`,
`artifacts/stores/base.py`.

**Confirm first.** `grep -rn "artifact_path(\|index_path(" lux_pipeline tests | wc -l`
(7 package callers, 26 test calls). Read ART-1's diff for either method.

**Steps.** Tests first: the 26 test calls go through
`cfgs.artifacts_cache.artifact(name, check_sources=False).read_path(file)`
/ `.index_path(warn)`, asserting the same paths and the same three
warnings. Then move the bodies verbatim; delete the `Config` methods;
change the callers.

**Must stay identical.** The path returned for an artifact file that is
made, not made (the `<data_dir>` fallback), and without a record (the
legacy file); each warning's text.

**Docs.** `docs/modules.md` `config.py`, `artifacts/`; `docs/artifacts.md`
where it names `Config.artifact_path`.

**Not verifiable locally.** `lux reconcile --recid` of one record on
databox_dev (the reconcilers open their indexes through this).

**Size.** About 60 lines moved. Two hours.

### IN12. `Making` for `lux artifact`

- **Ids:** `IN12` (assessment architecture; from CLI-7)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN11 (ART-1 is merged, #703). Shares files with other items (merge in this order, never two open together): `cli/artifact.py`, `_artifact_listing.py`, `list.py`: ART-1, IN11, IN12, IN33.

**Proposal** (kind: move; risk: L; base class: no):

CLI-7.

**Now.** `cli/artifact.py:87-93` keeps per-run state as class attributes
set to `()` and read with `getattr` (`:313-315`); `--type` is validated in
more than one method.

**Problem.** A run's state lives on the handler as sentinels.

**Proposed.** `Making(cache, force=False, params=None)` beside `Result` and
`Summary`: `results`, `left`, `unmendable`, `mendable()`, `make_all`,
`from_files`, `indexes`, `summary`; the handler validates `--type` once and
builds one. If IN11 moves `Row` to `artifacts/listing.py`, `Making` goes
with it.

**Benefit.** About 80 lines regrouped; no sentinel attributes.

**Risk: L.** `lux artifact`'s output and exit status are pinned by
`tests/test_artifact_view.py` and `test_artifacts.py`.

**Decision.** None. After ART-1 and IN11.

**Task** (`Making` for `lux artifact` (move)):

**After.** IN11 merged.

**Files and symbols.** `cli/artifact.py`: the class-attribute sentinels,
`mendable`, the `--type` validation, `Result`, `Summary`.

**Confirm first.** `grep -n "getattr(self, " lux_pipeline/cli/artifact.py`;
list the attributes set to `()` at class level.

**Steps.** Tests first: `tests/test_artifact_view.py` and
`test_artifacts.py`'s `lux artifact` cases unchanged; one unit test of
`Making.mendable()`. Then `Making(cache, force=False, params=None)` with
`results`, `left`, `unmendable`, `mendable()`, `make_all`, `from_files`,
`indexes`, `summary`; the handler builds one per run.

**Must stay identical.** `lux artifact`'s output and exit status.

**Docs.** `docs/modules.md` "`artifacts/`, `cli/artifact.py`".

**Not verifiable locally.** Nothing.

**Size.** About 80 lines. Two to three hours.

### IN13. `made_from` and `md5s` declared on `ArtifactGenerator`

- **Ids:** `IN13` (assessment architecture; from ART-5)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). **BASE CLASS** (two attributes on `ArtifactGenerator`). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** ART-1 is merged (#703). BASE CLASS. Shares files with other items (merge in this order, never two open together): `artifacts/base.py` (`ArtifactGenerator`): IN13, IN25.

**Proposal** (kind: move; risk: L; base class: **yes**):

ART-5.

**Now.** `ArtifactCache.make` (`artifacts/artifact.py:635-637` (`Artifact.make` since ART-1, #703)) reads the
generator's `made_from` and `md5s` with `getattr`; four subclass
`__init__`s exist to set them.

**Problem.** Two attributes every generator may set are declared by none.

**Proposed.** `ArtifactGenerator.__init__` sets `self.made_from = None`,
`self.md5s = {}` beside `left_out`; the four subclass `__init__`s that only
did that go; `make` (on `Artifact` after ART-1) reads the attributes.

**Benefit.** About 20 lines.

**Risk: L.** Manifest entries unchanged.

**Decision.** **BASE CLASS** (two attributes on `ArtifactGenerator`).

**Task** (`made_from` and `md5s` declared on `ArtifactGenerator` (move) **BASE CLASS**):

**After.** ART-1 merged.

**Files and symbols.** `artifacts/base.py`: `ArtifactGenerator.__init__`.
The four subclass `__init__`s that set the two attributes. `make` (on
`Artifact` after ART-1).

**Confirm first.** `grep -rn "made_from\b\|md5s\b" lux_pipeline/artifacts | grep -n "getattr\|__init__\|self\.\(made_from\|md5s\) ="`.

**Steps.** Test first: a generator that sets neither still makes, and its
manifest entry is as today. Then the two attributes on the base; the
subclass `__init__`s that only set them go; `make` reads them plainly.

**Must stay identical.** Manifest entries (`from`, `md5`) for every
generator in the artifact tests.

**Docs.** `docs/artifacts.md` where it lists what a generator may set.

**Not verifiable locally.** Nothing.

**Size.** About 20 lines. One hour.

### IN14. `Download.record_problems`

- **Ids:** `IN14` (assessment architecture; from ART-6)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14.

**Proposal** (kind: move; risk: L; base class: no):

ART-6.

**Now.** `artifacts/download.py:56-90`: a module function
`download_problems(record)`; `config_checks.py:416-427` imports and calls
it, though every generator has a `record_problems` hook.

**Problem.** A check outside the hook that exists for it.

**Proposed.** `Download.record_problems` takes the function's body;
`NtPairs` and `TableDownload` call `super()`; `config_checks.py:427` drops
the import.

**Benefit.** About 15 lines; one way a generator's record is checked.

**Risk: L.** `lux config check` may list a download problem under another
heading: the PR shows before and after.

**Decision.** None.

**Task** (`Download.record_problems` (move)):

**After.** None. Not beside AR9, IN25 (`config_checks.py`).

**Files and symbols.** `artifacts/download.py`: `download_problems`,
`Download`. `artifacts/pairs.py` (`NtPairs`), the table download generator.
`config_checks.py` (its import and call).

**Confirm first.** `grep -rn "download_problems" lux_pipeline tests`.

**Steps.** Test first: `lux config check` on fixture records with a bad
download key; save main's output. Then the body moves to
`Download.record_problems`; subclasses call `super()`; the import goes.

**Must stay identical.** The problems reported. The heading one appears
under may change: show before and after in the PR.

**Docs.** None.

**Not verifiable locally.** `lux config check` on pipeline-configs.

**Size.** About 15 lines. One hour.

### IN15. `AiResults` uses the configuration's `ArtifactCache`

- **Ids:** `IN15` (assessment architecture; from ART-7)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). May be done inside IN18 (same file) if Rob prefers one PR. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** ART-1 is merged (#703). Shares files with other items (merge in this order, never two open together): `artifacts/ai.py`: IN15, IN18.

**Proposal** (kind: move; risk: L; base class: no):

ART-7.

**Now.** `artifacts/ai.py:412` and `:664` build `ArtifactCache(self.configs)`
to ask about their own artifact; `self.configs.artifacts_cache` is the one
every other caller uses.

**Problem.** A second cache object, reading the manifest again.

**Proposed.** `self.configs.artifacts_cache` at both sites (after ART-1,
`...artifact(self.name)`).

**Benefit.** Two lines; one cache.

**Risk: L.**

**Decision.** None. May be done inside IN18 (same file) if Rob prefers one
PR.

**Task** (`AiResults` uses the configuration's `ArtifactCache` (move)):

**After.** ART-1 merged.

**Files and symbols.** `artifacts/ai.py`: `AiResults.previous`,
`blocker_steps`.

**Confirm first.** `grep -n "ArtifactCache(" lux_pipeline/artifacts/ai.py`:
two.

**Steps.** Both become `self.configs.artifacts_cache` (with ART-1,
`.artifact(self.name)`). `tests/test_artifact_ai.py` unchanged.

**Must stay identical.** The AI store and its manifest entry.

**Docs.** None.

**Not verifiable locally.** Nothing (the local Postgres `chai` test
database, never the RDS).

**Size.** Two lines. Fifteen minutes.

### IN16. `package_path` out of `copied.py`

- **Ids:** `IN16` (assessment architecture; from ART-8)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `artifacts/copied.py`, `pairs.py`: IN16.

**Proposal** (kind: move; risk: L; base class: no):

ART-8.

**Now.** `artifacts/copied.py:71-92`: `package_path` and `PACKAGE`,
re-exported at `artifacts/pairs.py:46` for one test
(`tests/test_pairs.py:469`); a dangling comment at `artifacts/getty.py:57`.

**Problem.** A helper about the package's own files lives in one generator
module and is re-exported from another.

**Proposed.** `package_path` and `PACKAGE` to `process/utils/objects.py`;
the re-export and the test's import change; the comment goes.

**Benefit.** One home.

**Risk: L.**

**Decision.** None.

**Task** (`package_path` out of `copied.py` (move)):

**After.** None.

**Files and symbols.** `artifacts/copied.py`: `package_path`, `PACKAGE`.
`artifacts/pairs.py` (the re-export). `artifacts/getty.py:57` (comment).
`process/utils/objects.py`. `tests/test_pairs.py:469`.

**Confirm first.** `grep -rn "package_path\|PACKAGE\b" lux_pipeline tests`.

**Steps.** Move the function and constant; change every importer; remove
the re-export and the comment.

**Must stay identical.** The paths resolved for `package:` files
(`tests/test_copied.py`, `test_pairs.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes.

### IN21. Base-record keys as `Config` attributes

- **Ids:** `IN21` (assessment architecture; from CFG-4)
- **Status:** Awaiting Rob's decision: attributes set from the schema table, or an explicit block. Recommended: from the table. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After AR9 (which catalogues three of the seven defaults). Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`); `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14.

**Proposal** (kind: move; risk: L; base class: no):

CFG-4.

**Now.** `process_base` (`config.py:523-526`) `setattr`s every key of the
base record; `Config` declares none, so 120 sites read `getattr(cfgs,
"key", default)` on 48 keys, seven restating a default:
`reference_idle_timeout` 60 and `reference_idle_poll` 2
(`reference_manager.py:60-61`), `max_workers` 1 (`_task_manager.py:238`),
`download_verify_ssl` True (`downloader.py:126`), `allow_network` False
(`harvester.py:298`, `web/routers/graph.py:20`), `max_cluster_equivs`
(`reidentifier.py:41`).

**Problem.** A default is written at the call site and again in the
catalogue's prose; nothing makes them agree.

**Proposed.** `Config` class attributes for every `config_schema.BASE` key,
set from the table's `default`; the seven call-site defaults go; other
`getattr(cfgs, "x", None)` reads become `cfgs.x` where a file is otherwise
being edited (no sweep of 120 sites).

**Benefit.** The catalogue is the one place a default is written.

**Risk: L**, if each of the seven defaults equals the catalogue's.

**Decision.** Attributes set from the schema table (recommended), or an
explicit block. After AR9 (which catalogues three of the seven).

**Task** (Base-record keys as `Config` attributes (move)):

**After.** AR9 merged.

**Files and symbols.** `config.py`: `Config`, `process_base`.
`config_schema.py`: `BASE`. The seven call sites in IN21.

**Confirm first.** For each of the seven, the catalogue's `default` equals
the call site's. If one differs, stop and report (do not pick one).

**Steps.** Test first: a `Config` whose base record omits each of the seven
keys has the catalogue default as the attribute. Then class attributes
from `config_schema.BASE`; the seven sites read `cfgs.key`. Test stubs that
relied on `getattr`'s default gain the attribute.

**Must stay identical.** The seven values at run time.

**Docs.** `docs/modules.md` `config.py`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines, 10 files. Two hours.

### IN23. Schema defaults and tables read, not restated

- **Ids:** `IN23` (assessment architecture; from LDR-10)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After AR5a (the path rule moves into `Source.build`) and IN22's order (IN23 before IN22). CLI-1 is merged (#702). Shares files with other items (merge in this order, never two open together): `config.py`: ART-1, IN10, AR5a, AR5b, IN20, IN21, IN23, IN22 (last: it re-cuts `__init__`); `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14; `cli/initialize.py`: CLI-1, IN23.

**Done since** (PR #702, CLI-1): `DIR_KEYS` is read from `config_schema.SETTINGS` in `cli/initialize.py:118` and `cli/testinstall.py:51`. Dropped below.

**Proposal** (kind: move; risk: L; base class: no):

LDR-10.

**Now.** The default map store class path is written in the catalogue
(`config_schema.py:561`), at `config.py:802` and at
`cli/initialize.py:114` (`POSTGRES_IDMAP`); `CONFIG_CACHE_CLASS` restates
`CONFIG["datacacheClass"].default` (`config.py:150`);
`("internal", "external")` is written at six sites;
`web/api/config.py:123-140` re-derives `Config.instantiate`'s path rule.

**Problem.** A default changed in the catalogue does not change the code.

**Proposed.** `config_schema.DEFAULT_MAP_STORE` read by the catalogue,
`instantiate_map` and initialize; `instantiate_config` reads the
catalogue's default; `config_schema.RECORD_SOURCE_TYPES`;
`Config.resolve_path(cfg, key)` extracted from `instantiate`
(`Source.build` after AR5a) and called by the web.

**Benefit.** About 20 lines; one writer per default.

**Risk: L.** Every default class built must be the same: `lux config
check` on pipeline-configs.

**Decision.** None. After IN22's neighbours (AR5a).

**Task** (Schema defaults and tables read, not restated (move)):

**After.** AR5a merged.

**Files and symbols.** `config_schema.py` (new `DEFAULT_MAP_STORE`,
`RECORD_SOURCE_TYPES`). `config.py`: `instantiate_map`,
`instantiate_config`, `CONFIG_CACHE_CLASS`, the path resolution in
`Source.build`. `cli/initialize.py` (`POSTGRES_IDMAP`).
`web/api/config.py`: `resolve_path`.

**Confirm first.**
`grep -rn "storage.idmap.postgres.IdMap\|CONFIG_CACHE_CLASS\|(\"internal\", \"external\")" lux_pipeline`.

**Steps.** Test first: the default map and config-cache classes built with
no class key are the catalogue's; `Config.resolve_path(cfg, key)` equals
what `build()` writes for a relative and an absolute path. Then the
constants and the extraction; the web calls `Config.resolve_path`.

**Must stay identical.** Every default class and resolved path.
`LUX_BASEPATH=../pipeline-configs/system lux config check`: no change.

**Docs.** `docs/modules.md` config sections.

**Not verifiable locally.** Nothing beyond the config check.

**Size.** About 20 lines, 5 files. Two hours.

### IN24. `TEMPLATES` built from `required`

- **Ids:** `IN24` (assessment architecture; from LDR-11)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After AR9. Shares files with other items (merge in this order, never two open together): `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14.

**Proposal** (kind: move; risk: L; base class: no):

LDR-11.

**Now.** `config_schema.py:838-854`: `TEMPLATES` lists, per record type,
the keys a new record starts with, restating each type's `required` keys.

**Problem.** A key made required must be added in two places.

**Proposed.** `template(type)` builds the required keys from
`keys_for(type)`; `TEMPLATES` keeps only the extras.

**Benefit.** One list.

**Risk: L.** `lux config new` and the web's new-record form must produce
the same record (`tests/test_cli_config.py`, `test_web_config.py`).

**Decision.** None.

**Task** (`TEMPLATES` built from `required` (move)):

**After.** AR9 merged.

**Files and symbols.** `config_schema.py`: `TEMPLATES`, `template`,
`keys_for`.

**Confirm first.** For each type, list `TEMPLATES[type]`'s keys and the
type's required keys: every required key is in the template today.

**Steps.** Test first: `template(type)` for every type equals today's
(saved from main). Then build the required part from `keys_for(type)`;
`TEMPLATES` keeps extras only.

**Must stay identical.** `lux config new`'s record and the web's
new-record form (`tests/test_cli_config.py`, `test_web_config.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes.

### IN25. `config_checks`: one `filed(kind)`; generator attributes

- **Ids:** `IN25` (assessment architecture; from LDR-12)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). **BASE CLASS** (two attributes on `ArtifactGenerator`). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN13. BASE CLASS. Shares files with other items (merge in this order, never two open together): `config_schema.py`, `config_checks.py`: AR9, IN21, IN23, IN24, IN25, IN14; `artifacts/base.py` (`ArtifactGenerator`): IN13, IN25.

**Proposal** (kind: move; risk: L; base class: **yes**):

LDR-12.

**Now.** `config_checks.py` writes "`cfgs` may be None" nine ways
(`getattr(self.cfgs, kind, None) or {}`), and reads
`ArtifactGenerator` class attributes with `getattr` at `:355, :453, :478`
(the sites left on main) because `compiles` and `extra_keys` are not declared on the base.

**Problem.** Sixteen sites of defensive reading in a module whose
framework (`RecordCheck`) is otherwise consistent.

**Proposed.** `RecordCheck.filed(kind)`; `ArtifactGenerator.compiles =
None`, `extra_keys = None`; `downloads()` uses
`self.record.generator_class`.

**Benefit.** About 20 lines.

**Risk: L.** `lux config check` output unchanged.

**Decision.** **BASE CLASS** (two attributes on `ArtifactGenerator`).

**Task** (`config_checks`: one `filed(kind)`; generator attributes (move) **BASE CLASS**):

**After.** IN13 merged (same base class). Not beside AR9, IN14.

**Files and symbols.** `config_checks.py`: `RecordCheck`, the nine
`getattr(self.cfgs, kind, None) or {}`, the reads of `compiles` and
`extra_keys`, `downloads`. `artifacts/base.py`: `ArtifactGenerator`.

**Confirm first.** `grep -n "getattr(self.cfgs\|getattr(cls, \"compiles\"\|\"extra_keys\"" lux_pipeline/config_checks.py`.

**Steps.** Test first: `lux config check` output on the fixture
installation and with `cfgs=None` (`SourceCheck(None, rec)`) saved from
main. Then `RecordCheck.filed(kind)`; `ArtifactGenerator.compiles = None`,
`extra_keys = None`; plain reads.

**Must stay identical.** Every problem `lux config check` reports
(`tests/test_cli_config.py`, `test_artifacts.py`, `test_pairs.py`,
`test_rules.py`, `test_index_artifacts.py`).

**Docs.** `docs/artifacts.md` where it lists a generator's class
attributes.

**Not verifiable locally.** `lux config check` on pipeline-configs.

**Size.** About 20 lines. One hour.

### IN26. `ConfigCache.get` reads each file once

- **Ids:** `IN26` (assessment architecture; from LDR-13)
- **Status:** Awaiting Rob's decision: `FsCache.get` raises for a non-JSON file. Recommended: yes, after confirming no configured filesystem data cache holds a non-JSON file. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** That check first. Shares files with other items (merge in this order, never two open together): `config_store.py`: IN26, IN37.

**Proposal** (kind: fix; risk: L; base class: no):

LDR-13.

**Now.** `config_store.py:133-143`: `ConfigCache.get` reads a record's
file twice, because `FsCache._read_file`
(`storage/cache/filesystem.py:345-357`) swallows a non-JSON file and the
override has to find out why it got nothing.

**Problem.** Every configuration record is read twice at start; an error
is hidden then rediscovered.

**Proposed.** `FsCache.get` raises `RecordError` for a non-JSON file, as
`read` does; the `ConfigCache.get` override goes.

**Benefit.** One read; the error has one source.

**Risk: L.** A fix: a filesystem *data* cache holding a non-JSON file
would raise where it answered None. SUSPECTED none exists.

**Decision.** Yes, after confirming no configured filesystem data cache
holds a non-JSON file.

**Task** (`ConfigCache.get` reads each file once (fix)):

**After.** None. Waits on its check.

**Files and symbols.** `config_store.py`: `ConfigCache.get`.
`storage/cache/filesystem.py`: `FsCache.get`, `_read_file`, `read`.

**Confirm first.** `grep -rn "filesystem.DataCache\|FsCache" ../pipeline-configs`:
list any directory a configured filesystem data cache reads and check it
for non-JSON files. If one exists, stop and report.

**Steps.** Tests first: `FsCache.get` on a non-JSON file raises
`RecordError` with the path; `ConfigCache.get` on a bad record gives the
message it gives today, with one read (count `open` calls). Then the
change; the override goes.

**Must stay identical.** `lux config check`'s message for a malformed
record file. **What changes:** a filesystem data cache raises on a
non-JSON file where it answered None.

**Docs.** `docs/modules.md` `config_store.py` section.

**Not verifiable locally.** Nothing.

**Size.** One hour.

### IN27. `runtime.use_env` through `EnvFile.use`

- **Ids:** `IN27` (assessment architecture; from LDR-14)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `runtime.py`, `environment.py`: IN27.

**Proposal** (kind: move; risk: L; base class: no):

LDR-14.

**Now.** `runtime.py:30-70`: `use_env` repeats half of `EnvFile.use`
(`environment.py`), with `machine_variables()` as a helper.

**Problem.** Two implementations of "put the `.env`'s settings into the
environment", in the security-relevant part of start-up.

**Proposed.** `EnvFile.use(everything=False)`; `runtime.use_env` calls it;
`machine_variables()` goes. The pop-then-set order and the file's ownership
and mode checks do not move.

**Benefit.** One implementation.

**Risk: L.** `tests/test_runtime.py` and `test_env_settings.py` pin the
precedence and the refusals.

**Decision.** None.

**Task** (`runtime.use_env` through `EnvFile.use` (move)):

**After.** None.

**Files and symbols.** `runtime.py`: `use_env`, `machine_variables`.
`environment.py`: `EnvFile.use`.

**Confirm first.** Read the two side by side; write down, in the PR, each
step of both in order (pop, read, check owner and mode, set).

**Steps.** Tests first: `tests/test_runtime.py` and `test_env_settings.py`
unchanged; one new case per difference found between the two
implementations. Then `EnvFile.use(everything=False)`; `use_env` calls it;
`machine_variables` deleted.

**Must stay identical.** The order pop-then-set; the ownership and mode
refusals; `.env` precedence.

**Docs.** `docs/modules.md` `runtime.py`, `environment.py`.

**Not verifiable locally.** Nothing.

**Size.** Thirty minutes to an hour.

### IN43. `_remember` and `_forget` for the idmap's memory cache

- **Ids:** `IN43` (assessment architecture; from STO-9)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). May share a PR with IN42 if Rob prefers. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN42. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8.

**Proposal** (kind: move; risk: L; base class: no):

STO-9.

**Now.** `storage/idmap/postgres.py`: `if self.memory_cache_enabled:` at
twelve write sites.

**Problem.** The same guard and two-line body twelve times; a new write
path can forget it and leave a stale entry.

**Proposed.** `IdMap._remember(ikey, value)` and `_forget(*ikeys)`, each
holding the guard; the twelve sites call them. Read-side hits stay inline
(the hot loop).

**Benefit.** One place that knows the memory cache is optional.

**Risk: L.** Writes only; lookups unchanged.

**Decision.** None. May share a PR with IN42 if Rob prefers.

**Task** (`_remember` and `_forget` for the idmap's memory cache (move)):

**After.** IN42 merged.

**Files and symbols.** `storage/idmap/postgres.py`: the twelve
`if self.memory_cache_enabled:` blocks on writes.

**Confirm first.** `grep -n "memory_cache_enabled" lux_pipeline/storage/idmap/postgres.py`:
classify each as a write-side update or a read-side hit.

**Steps.** Test first: after `set`, `delete`, `mint`, `assign_bulk` with
the memory cache enabled, a `get` answers the new value without a query
(fake cursor counts queries); with it disabled, nothing is remembered.
Then `_remember(ikey, value)` and `_forget(*ikeys)`; the write sites call
them. Read-side hits are not touched.

**Must stay identical.** Lookups; the number of queries per operation.

**Docs.** None.

**Not verifiable locally.** `day8.sh` on databox_dev.

**Size.** About 30 lines. One hour.

### IN45. `PooledCache._cursor()` and `_stream()`

- **Ids:** `IN45` (assessment architecture; from STO-5)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After DUP-3.12's iterators and IN44. Shares files with other items (merge in this order, never two open together): `storage/cache/postgres.py`: INF-1, DUP-3.12's iterators, IN44, IN45, IN46, IN8.

**Proposal** (kind: move; risk: L; base class: no):

STO-5.

**Now.** `storage/cache/postgres.py:313-340`: `_cursor(internal=True,
iter=False, size=0)`; about 30 calls, none in the default mode.

**Problem.** Two different things (a plain cursor on the write connection;
a named cursor on the iterating connection) behind one signature whose
default nobody uses.

**Proposed.** `_cursor()` (plain, write connection) and `_stream(size=0)`
(named, iterating connection); the unused mode goes.

**Benefit.** A call site says which connection it uses.

**Risk: L.** Each call maps to exactly one of the two.

**Decision.** None. After DUP-3.12's iterators and IN44.

**Task** (`PooledCache._cursor()` and `_stream()` (move)):

**After.** IN44 merged.

**Files and symbols.** `storage/cache/postgres.py`: `_cursor` and its
callers.

**Confirm first.** `grep -n "_cursor(" lux_pipeline/storage/cache/postgres.py`:
list each call's arguments; none uses the default mode.

**Steps.** Test first: over a fake pool, `_cursor()` takes the write
connection and `_stream(size)` a named cursor on the iterating connection;
a closed connection is taken again from the pool in both. Then split the
method; each call site becomes one of the two.

**Must stay identical.** Which connection every statement runs on
(`tests/test_cache_conn_reopen.py`, `test_write_autocommit.py`,
`test_deferred_commits.py`).

**Docs.** None.

**Not verifiable locally.** One source's reconcile on databox_dev (`lux
reconcile --source ycba --no-finish`), within main's spread.

**Size.** About 30 call sites. One hour.

### IN47. `storage/lmdb`: the header, `merge_index`, `build_store`

- **Ids:** `IN47` (assessment architecture; from STO-11), lands in `STRUCT-G1` (outstanding)
- **Status:** No separate PR: it lands in STRUCT-G1 (`KeyFormat`, same files), which is not started and awaits Rob's approval. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** STRUCT-G1.

**Proposal** (kind: move; risk: L; base class: no):

STO-11.

**Now.** `storage/lmdb/base.py:1-38` is a changelog as a module header;
`merge_index` (`index.py:126`) and `build_store` (`distribution.py:218`)
are module functions over an `IndexRuns` / `StoreRuns`.

**Problem.** The header describes history, not the module; two functions
are methods of classes that exist.

**Proposed.** A docstring of what the module holds; `IndexRuns.merge_into`
and `StoreRuns.build` (four call sites). The write half of `Lmdb` stays
(left for `yuid_personname`, Rob).

**Benefit.** Small.

**Risk: L.** The files written are equal.

**Decision.** **Lands in STRUCT-G1** (`KeyFormat`, same files);
no separate PR.

**Task** (`storage/lmdb`: the header, `merge_index`, `build_store`: lands in STRUCT-G1):

No separate task. In STRUCT-G1's PR (`KeyFormat`, same files):
`storage/lmdb/base.py`'s header becomes a docstring of what the module
holds; `merge_index` becomes `IndexRuns.merge_into`, `build_store`
`StoreRuns.build` (four call sites). The write half of `Lmdb` stays. Must
stay identical: the index and store files (`tests/test_index_artifacts.py`,
`test_distribution.py`).

#### The same item in earlier reviews (outstanding.md): STRUCT-G1. `KeyFormat` for the distribution store

- **Ids:** `STRUCT-G1` (outstanding), `IN47` (assessment architecture; lands here, recommended yes)
- **Status:** Awaiting Rob's approval (no decision was asked; the proposal itself waits).
- **Priority:** unset
- **Source says it needs:** Rob's approval.

- **From:** `docs/structure-2026-12-24.md` G1; tasks "G1. `KeyFormat`".
- **Kind:** move
- **Status on 2026-12-25:** not started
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
- **Size:** S; small benefit, removes the switches.

### IN48. `IdMap.index_names` for `pg_tune`

- **Ids:** `IN48` (assessment architecture; from STO-12)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not worth a PR alone: do with IN44. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN44. Shares files with other items (merge in this order, never two open together): `storage/idmap/postgres.py`: STO-2, INF-1, IN2, IN41, IN42, IN43, IN44, IN48, IN8.

**Proposal** (kind: move; risk: L; base class: no):

STO-12.

**Now.** `storage/postgres/pg_tune.py:656-666`:
`Tuning.assumed_idmap_indexes` regex-parses `IdMap.INDEXES`' SQL for the
index names.

**Problem.** One class parsing another's SQL text for names the other
could give.

**Proposed.** `IdMap.index_names(table)` classmethod; `pg_tune` calls it.

**Benefit.** No regex over SQL.

**Risk: L.** `lux pg-tune --no-db` output equal (`tests/test_pg_tune.py`).

**Decision.** None. Not worth a PR alone: do with IN44.

**Task** (`IdMap.index_names` for `pg_tune` (move)):

**After.** IN44 merged (or inside it).

**Files and symbols.** `storage/postgres/pg_tune.py`:
`Tuning.assumed_idmap_indexes`. `storage/idmap/postgres.py`: `IdMap.INDEXES`.

**Confirm first.** Read the regex and `INDEXES`; list the names it yields.

**Steps.** Test first: `IdMap.index_names(table)` returns exactly those
names. Then `pg_tune` calls it; the regex goes.

**Must stay identical.** `lux pg-tune --no-db` output
(`tests/test_pg_tune.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** Fifteen lines. Thirty minutes.

### IN50. `Loader.child_name`

- **Ids:** `IN50` (assessment architecture; from LDR-4)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN49. Not beside STRUCT-D1 (same class). Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: move; risk: L; base class: no):

LDR-4.

**Now.** `process/base/loader.py:635-659, 759-771, 791-808`: "the name of a
child" (a `Pointer`, a path, or a file object) is worked out four times.

**Problem.** Four copies of one switch.

**Proposed.** `Loader.child_name(child)` returning the name or None; the
four sites call it.

**Benefit.** About 20 lines.

**Risk: L.** Identifiers derived from a child's name must be equal.

**Decision.** None. Not beside STRUCT-D1 (same class).

**Task** (`Loader.child_name` (move)):

**After.** IN49 merged. Not beside STRUCT-D1.

**Files and symbols.** `process/base/loader.py`: the four copies of the
Pointer / path / file-object switch.

**Confirm first.** Read the four; note any difference between them (a
difference is a finding: report it, keep it).

**Steps.** Test first: `child_name` for a `Pointer`, a path, a file object
with and without a name. Then the method and four calls.

**Must stay identical.** Identifiers derived from member names. Local:
`tests/test_loader_dsl.py`'s zip and tar cases. databox_dev: `loadcmp2.py`
on one zipped source (geonames).

**Docs.** None.

**Not verifiable locally.** The geonames comparison.

**Size.** About 20 lines. One hour.

### IN52. One hook signature for `post_process_*`

- **Ids:** `IN52` (assessment architecture; from LDR-7)
- **Status:** Awaiting Rob's decision: one hook signature `(data, identifier=None)` (**BASE CLASS**: a hook contract). Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN50. BASE CLASS. Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: move; risk: L; base class: **yes**):

LDR-7.

**Now.** `process/base/loader.py:899-938`: `post_process_json` and
`post_process_other` may be defined with one argument or two; the loader
decides per instance by `inspect.signature` (`:904, :926`) and wraps.

**Problem.** A hook contract discovered by reflection.

**Proposed.** Every override takes `(data, identifier=None)` (four one-line
edits: wikipedia, lc, wikimedia, orcid); the two wrappers go;
`docs/loader-dsl.md:496-497` states one form.

**Benefit.** The contract is the signature.

**Risk: L.** The four loaders' records must be equal.

**Decision.** **BASE CLASS** (a hook contract): one signature
(recommended: yes).

**Task** (One hook signature for `post_process_*` (move) **BASE CLASS**):

**After.** IN50 merged.

**Files and symbols.** `process/base/loader.py`: the two
`inspect.signature` wrappers. The overrides in the wikipedia, lc,
wikimedia and orcid loaders.

**Confirm first.** `grep -rn "def post_process_json\|def post_process_other" lux_pipeline`
and each signature; `grep -n "inspect.signature" lux_pipeline/process/base/loader.py`
(two). `grep -rn "post_process_" ../pipeline-configs`: no class outside
the package.

**Steps.** Test first: `tests/test_loader_dsl_hooks.py` with both hooks in
the one form. Then the four overrides take `(data, identifier=None)`; the
wrappers go; the base definitions' signatures say so.

**Must stay identical.** The four sources' loaded records. databox_dev:
`loadcmp2.py` on wikipedia, lcnaf, wikimedia, orcid.

**Docs.** `docs/loader-dsl.md:496-497`.

**Not verifiable locally.** The four comparisons.

**Size.** About 40 lines removed. One hour.

### IN53. One registry of containers and formats

- **Ids:** `IN53` (assessment architecture; from LDR-8)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). **BASE CLASS** (`Loader`'s registry). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After IN52. BASE CLASS. Shares files with other items (merge in this order, never two open together): `process/base/loader.py`: IN1, IN5, IN49, IN50, IN52, IN53, IN51, IN54; all before or after STRUCT-D1, never beside it.

**Proposal** (kind: move; risk: L; base class: **yes**):

LDR-8.

**Now.** `process/base/loader.py:217-220, 277-296`: a container is
registered twice (`step_functions` and `extra_containers`);
`:1069-1091`: `remaining` is passed to 13 iterators as a "count here"
flag. `progress.py:886-888` (`Sliced`'s docstring, "nothing here divides")
contradicts `Loader._per_slice`.

**Problem.** A subclass adding a container edits two tables; a parameter
named for one thing is used as a boolean.

**Proposed.** `step_functions` as two dicts (`containers`, `formats`), so
`extra_containers` goes and a subclass registers once (five source loaders
edit one line each); `process_step` passes `count=len(steps) == 2`; the
`Sliced` docstring sentence corrected.

**Benefit.** About 30 lines; one registration.

**Risk: L.** Progress totals and the records loaded must be equal.

**Decision.** **BASE CLASS** (`Loader`'s registry).

**Task** (One registry of containers and formats (move) **BASE CLASS**):

**After.** IN52 merged.

**Files and symbols.** `process/base/loader.py`: `step_functions`,
`extra_containers`, `process_step`, the 13 iterators taking `remaining`.
The five source loaders that register a container. `progress.py`:
`Sliced`'s docstring.

**Confirm first.** `grep -rn "extra_containers\|step_functions" lux_pipeline tests`;
`grep -n "remaining" lux_pipeline/process/base/loader.py`: how each
iterator uses it (as a flag only?). If any uses its value, stop and report.

**Steps.** Test first: a subclass that registers one container once is
found for both dispatch and "is a container" tests; progress totals for
`tests/test_loader_dsl.py`'s nested cases equal. Then two dicts;
`count=len(steps) == 2`; the five loaders' one line each; the `Sliced`
sentence.

**Must stay identical.** Records loaded and progress totals. databox_dev:
`loadcmp2.py` on one source per registering loader.

**Docs.** `docs/loader-dsl.md` (registering a container).

**Not verifiable locally.** The load comparisons.

**Size.** About 30 lines, 6 files. Two hours.

### IN55. `sniff.py` after D2

- **Ids:** `IN55` (assessment architecture; from LDR-15)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Nothing (D2 of the structure review is #695, merged). Shares files with other items (merge in this order, never two open together): `process/utils/sniff.py`: IN55.

**Proposal** (kind: move; risk: L; base class: no):

LDR-15.

**Now.** `process/utils/sniff.py:195-218`: `sniff_container`'s file half
serves only tests; `:621-636`: an `except` block written twice; `:81`:
`Sniffed.evidence` is a dict of four fixed keys.

**Problem.** Left-overs of D2's move (the structure review's D2, #695).

**Proposed.** `DirectorySniffer.kind(path)` classmethod replaces
`sniff_container`'s directory half; the file half goes (tests assert
`sniff_spec(...).spec`); one `MembersSniffer.run` carries the except
block; `Sniffed.evidence` becomes four optional fields
(`cli/guess_dump_type.py` prints them).

**Benefit.** About 30 lines.

**Risk: L.** `sniff_spec` and `discover_input_files` results unchanged.

**Decision.** None.

**Task** (`sniff.py` after D2 (move)):

**After.** None.

**Files and symbols.** `process/utils/sniff.py`: `sniff_container`,
`DirectorySniffer`, `MembersSniffer`, `Sniffed.evidence`.
`cli/guess_dump_type.py`.

**Confirm first.** `grep -rn "sniff_container\|\.evidence" lux_pipeline tests`.

**Steps.** Tests first: the tests that call `sniff_container` on a file
assert `sniff_spec(...).spec` instead; `lux guess-dump-type` output for
the sniffer tests' files saved and compared. Then
`DirectorySniffer.kind(path)`; the file half deleted; one
`MembersSniffer.run` with the except block; `evidence` as four optional
fields.

**Must stay identical.** `sniff_spec` and `discover_input_files` results
for every case in the sniffer tests; `lux guess-dump-type` text.

**Docs.** `docs/modules.md` if it names `sniff_container`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines, 3 files. Two hours.

### IN56. The main configuration directory as a store record

- **Ids:** `IN56` (assessment architecture; from CFG-2)
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started unless Rob overrides the recommendation.

**Proposal** (kind: **don't**; risk: L; base class: no):

CFG-2's optional second step.

**Now.** `config.py:223-242` builds the bootstrap `ConfigCache` by hand,
for a store not in `subconfig_stores`, so `ConfigRecords.cache(None)`,
`stores()` and `store_label` special-case the main directory
(`config_store.py:297-300`).

**Problem.** One store is not a store record; three methods carry a `None`
case.

**Proposed.** The main directory as a store record built by
`instantiate_config`.

**Benefit.** The `None` case goes.

**Risk: L.** It changes `record_origins[...]["store"]` from None to a key
for every main-directory record, which `lux config list` and the web page
print.

**Decision.** Recommended: **don't**. A visible change to every record's
listing to remove three small special cases.

**Task** (The main configuration directory as a store record: not to be done):

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `config.py` (`__init__`'s bootstrap,
`instantiate_config`), `config_store.py` (`ConfigRecords.stores`, `cache`,
`store_label`). Confirm first: every reader of
`record_origins[...]["store"]` (`grep -rn '"store"' lux_pipeline/config_store.py lux_pipeline/cli/config.py lux_pipeline/web`).
Steps: tests first for `lux config list`'s new column value; the main
directory filed as a store record; the three `None` cases removed. What
changes: the store shown for every main-directory record. Size: half a
day.

### IN57. `IdMap.set` returns `(old, moved)`

- **Ids:** `IN57` (assessment architecture; from STO-3(d))
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Revisit when the subsidiary runs in a build. **BASE CLASS** if done. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started.

**Proposal** (kind: **don't**; risk: M; base class: **yes**):

STO-3(d).

**Now.** The subsidiary's `set` re-runs the SELECT that `_set_once` already
does and discards (`subsidiary.py:775-780` against `postgres.py:696-697`),
to log what moved.

**Problem.** One extra query per subsidiary `set`.

**Proposed.** `_set_once` returns `(old, moved)` and `set` returns it; the
subsidiary logs from it and drops its SELECT.

**Benefit.** One query fewer on a path no build runs (`idmap_sam` is a
plain map today).

**Risk: M.** A public method's return value changes on the map every
phase writes through.

**Decision.** Recommended: **don't**. Revisit when the subsidiary runs in
a build. **BASE CLASS** if done.

**Task** (`IdMap.set` returns `(old, moved)`: not to be done **BASE CLASS**):

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `storage/idmap/postgres.py` (`set`,
`_set_once`), `subsidiary.py` (`set`), `abstract.py` (the contract),
`memory.py`, `filesystem.py`. Confirm first:
`grep -rn "= .*idmap\.set(\|idmap\[.*\] = " lux_pipeline`: no caller reads
the return. Steps: tests first; the return value on every map; the
subsidiary's SELECT removed. Must stay identical: the plain map's SQL
(`day8.sh`). Size: two hours.

### IN58. One row estimate for caches and maps

- **Ids:** `IN58` (assessment architecture; from STO-4)
- **Status:** Awaiting Rob's decision; the recommendation is **don't change the formula**, and confirming it is the approval of no change. Do the safe half inside IN44 (the table name as a parameter, the `except` narrowed). Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** The safe half with IN44.

**Proposal** (kind: **don't**; risk: L; base class: no):

STO-4, the part not in IN44.

**Now.** A row estimate is computed two ways:
`storage/idmap/postgres.py:606-615` (parameterised, with a fallback) and
`storage/cache/postgres.py:501-509` (the table name interpolated into the
SQL, a bare `except:`).

**Problem.** Two formulas; one builds SQL by interpolation.

**Proposed.** `PostgresStorage.row_estimate(tables)` in the idmap's form,
used by `IdMap.__len__` and `PooledCache.len_estimate`.

**Benefit.** One formula.

**Risk: L.** The cache's estimate changes, and `lux counts` and progress
totals print it.

**Decision.** Recommended: **don't** change the formula. Do the safe half
inside IN44: pass the table name as a parameter and narrow the `except`,
keeping the cache's formula. (The interpolated name is a configured
`StoreName`, checked at load; cross-reference the security items if they
list it.)

**Task** (One row estimate for caches and maps: not to be done):

**After.** Not started ("don't"). Its safe half (the table name as a
parameter, a narrowed `except`, the formula kept) is a step of IN44.

**If Rob decides otherwise.** Files: `storage/postgres/base.py`
(`row_estimate(tables)`), `storage/cache/postgres.py` (`len_estimate`),
`storage/idmap/postgres.py` (`__len__`). What changes: the numbers `lux
counts` and progress totals show for caches; compare both formulas on
databox_dev's caches first and put the table in the PR. Size: one hour.

### IN59. One byte formatter for the CLI and the web

- **Ids:** `IN59` (assessment architecture; from CLI-4)
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Unless Rob wants the units aligned; then the web's output changes, to 1024. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started.

**Proposal** (kind: **don't**; risk: L; base class: no):

CLI-4, the part not in IN32.

**Now.** `cli/pg_maintain.py:416` `_fmt` (1024-based) and
`web/api/maintenance.py`'s use of `io.size_text` (10⁹-based) print
different units for one bloat report.

**Problem.** The same number reads differently in two places.

**Proposed.** One formatter in `process/utils/io.py` with the finer units,
read by both.

**Benefit.** One unit.

**Risk: L.** A visible change to one of the two outputs.

**Decision.** Recommended: **don't**, unless Rob wants the units aligned;
if so, say which output changes (recommended then: the web's, to 1024).

**Task** (One byte formatter for the CLI and the web: not to be done):

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `process/utils/io.py` (`size_text`),
`cli/pg_maintain.py` (`_fmt`), `web/api/maintenance.py`. Steps: tests
pinning the chosen units; both read one function. What changes: the units
in one of the two outputs (say which in the PR). Size: one hour.

### IN60. `lux update --step` as a command of its own

- **Ids:** `IN60` (assessment architecture; from CLI-6)
- **Status:** Awaiting Rob's decision; the recommendation is **don't**, and confirming it is the approval of no change. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** Not to be started.

**Proposal** (kind: **don't**; risk: L; base class: no):

CLI-6's note.

**Now.** `cli/update.py`: `--step` turns `lux update` into a different
command (`process` → `process_step`) that runs one of the update's own
steps in its own process. Documented and tested (#633).

**Problem.** A second command hidden behind a mode flag.

**Proposed.** A separate `lux update-step` command, or one handler per
step.

**Benefit.** One command, one behaviour.

**Risk: L.** It changes what an update's run records name, and the argv
`lux update` builds.

**Decision.** Recommended: **don't**. Leave as is.

**Task** (`lux update --step` as a command of its own: not to be done):

**After.** Not started ("don't").

**If Rob decides otherwise.** Files: `cli/update.py` (`process`,
`process_step`, `steps`), a new `cli/update_step.py`, `docs/cli.md`,
`docs/update.md`, `tests/test_cli_update.py`, `tests/command_specs.json`.
What changes: the argv `lux update` builds for its own steps and the
command each step's run record names. Size: half a day, plus the update
test on databox_dev.

### DUP-3.11. The task managers, an update's label, live members, the portal's pool

- **Ids:** `DUP-3.11` (outstanding)
- **Status:** Bullets 1-4 not yet proposed to Rob (the duplication list was a work list). Bullet 5 awaits Rob's decision: should the portal step be a reference-graph query, and should the portal's workers be visible (a multi-pass `PortalManager`, **BASE CLASS**). Bullet 2 goes after the assessment's AR7 (update-mode managers as subclasses; awaiting Rob, recommended before this).
- **Priority:** unset
- **Source says it needs:** Rob's answer for bullet 5 (then **Fable writes** it). Bullet 2: **Opus writes, Fable reviews**, with a databox_dev reconcile and merge of a small source set compared. Bullets 1, 3: Opus, tests. Bullet 4: Opus, Fable reviews.

- **From:** `docs/duplication-2026-12-23.md` 3.11 (five bullets).
  Assessment: AR7 "before dup 3.11's `RecordPhaseManager`"; AR6a and AR5a
  touch `_task_manager.py` before "dup 3.11's helpers".
- **Kind:** move; the portal bullet is a decision
- **Status on 2026-12-25:** partly done. Done: `UpdateWork` exists as
  `process/update/work.py` `WorkDir(WorkFiles)` (#633, #690): the file-name
  constants (`:26-37`), `read(name, missing=)` / `write`, `merge_list`,
  `deleted_clusters`, `time_label` / `label`; `CHANGES_FILE` is gone from
  `tasks/reconcile_task.py` (`:113` reads `WorkDir.CHANGES`); the strict
  chunked lookup is `UpdateStep.yuids_of` / `members_of`
  (`process/update/base.py:88-108`). `snapshot_held` is gone (#694:
  `PortalTagger.run` asks `IdmapSnapshot.usable_path`).
  `AbstractIdmap.is_token` exists (`storage/idmap/abstract.py:222`).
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
     (`refetch_task.py:65`, `validate_task.py:82`, `load_task.py:76`,
     `export_task.py:231`, `reconcile_task.py:189`, `merge_task.py:141`,
     `harvest_task.py:104`; the base `maybe_add`, `_task_manager.py:254`,
     does not de-duplicate); `self.sources[n::self.max_workers]` in four
     (`upload_task.py:74`, `download_task.py:57`, `harvest_task.py:171`,
     `export_task.py:296`); capping workers to `len(self.sources)` in four
     (`download_task.py:72-75`, `export_task.py:255-256`,
     `harvest_task.py:133`, `upload_task.py:88-89`); `summary()` summing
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
     status or run files; `process/tasks/index_task.py:163` has another.
     Three walkers find "the ids a record references"
     (`process/reference_manager.py:492` and `:578`, with `SKIP_PROPS`
     `:17`; `process/phases/portal.py:91-104`, with `SKIP_KEYS` `:52`, the
     same three names). Portal's hop walk is the reachability the reference
     graph already answers: **an architect's question before any code**
     (should the portal step be a reference-graph query). The structure
     review's C1 option (b), a `PortalManager(TaskManager)` whose workers
     get logs (a multi-pass manager: **BASE CLASS**), is the follow-up if
     Rob wants the portal's workers visible.
- **Size:** M; one PR per bullet.

### DUP-3.9. Namespace and class tables

- **Ids:** `DUP-3.9` (outstanding)
- **Status:** Not yet proposed to Rob. The two set-up lines of `phases/reconcile.py` in it need Rob's yes (the same question as CP-38).
- **Priority:** unset
- **Source says it needs:** **Opus writes, Fable reviews** (the reidentifier and merger must get the same tuples in the same order). No configuration change.

- **From:** `docs/duplication-2026-12-23.md` 3.9, fourth bullet.
- **Kind:** move
- **Status on 2026-12-25:** partly done. Done: the component table (#643,
  `config_schema.COMPONENTS` `:140`), the settings table (`31009692`,
  `config_schema.SETTINGS` `:314`, `Config.settle_settings`), the record
  kinds (`24dbfd3e`, `config_schema.RECORDS` `:57`), all on main through
  #657; and of this bullet, the "is this key typed" rule: one
  `AbstractIdmap._typed_key` (`storage/idmap/abstract.py:287`, #704's
  commit `135314f0`), called by the Postgres, filesystem and subsidiary
  maps.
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
  - "3… is AAT, Q… is Wikidata, http is a URI": `config.py:773-778`,
    `process/reidentifier.py:46-52`, `process/phases/reconcile.py:52, 57`
    (the last is set-up in a phase file: not edited without Rob's yes);
  - `RecordMerger.should_merge` (`process/merger.py:1344-1361`) hand-rolls
    `Config.source_config`;
  - `RELATIONS` is at `artifacts/ai_links.py:33` and
    `artifacts/stores/pairs.py:26`.
- **To do:** `Config.internal_namespaces` (a tuple, in configuration
  order), read by the five; one table of the record classes with their
  prefix and schema file, read by the four; one "what kind of identifier is
  this global" helper on `Config`; `should_merge` calls
  `self.configs.source_config`; one `RELATIONS`. Tests first: the tuples
  the reidentifier and the merger get today, element for element, in order.
- **Size:** S to M.

### DUP-4.2. Reconcilers: the vote reconciler and `should_reconcile`

- **Ids:** `DUP-4.2` (outstanding)
- **Status:** Not yet proposed to Rob. The VIAF half waits on Rob's VIAF decision (DEV-20); needs a databox_dev reconcile compared.
- **Priority:** unset
- **Source says it needs:** databox_dev. **Opus writes, Fable reviews.** The VIAF half waits with Rob's VIAF decision (see DUP-1.3). Class paths (`sources.wikidata.reconciler.WdReconciler`, `sources.oclc.reconciler.ViafReconciler`, the LC and Getty ones) do not change.

- **From:** `docs/duplication-2026-12-23.md` 4.2 ("[checked]").
- **Kind:** move (of reconcile logic)
- **Status on 2026-12-25:** not started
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
- **Size:** M.

### STRUCT-C3. Index checks as methods of `LazyIndexes` **BASE CLASS**

- **Ids:** `STRUCT-C3` (outstanding)
- **Status:** Awaiting Rob's decision: two new methods on `LazyIndexes`, a **BASE CLASS** change (recommended yes).
- **Priority:** unset
- **Source says it needs:** Rob's approval (base class).

- **From:** `docs/structure-2026-12-24.md` C3; tasks "C3. Index checks on
  `LazyIndexes`".
- **Kind:** move
- **Status on 2026-12-25:** not started
- **Now:** `process/base/reconciler.py` has `INDEX_KINDS` (`:356`) and four
  module functions: `index_unusable(cache, name)` (`:359`),
  `reconciler_indexes(cfgs)` (`:372`), `unusable_indexes(cfgs)` (`:391`),
  `skip_unusable_indexes(reconcilers, cfgs)` (`:407-428`). The last reaches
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
- **Size:** S. Reconcile set-up, not reconcile logic.

### DUP-3.12. Storage: cache iterators, VACUUM and `clear`, the subsidiary idmap, the distribution store, the sort

- **Ids:** `DUP-3.12` (outstanding)
- **Status:** Not yet proposed to Rob (the duplication list was a work list). SEC34, which was to go first, is merged (#711). Bullet 5 needs a databox_dev identify compared.
- **Priority:** unset
- **Source says it needs:** bullets 1 and 2: **Opus writes, Fable reviews** (every phase reads through the first; the second truncates tables). Bullets 4 and 5: Opus, tests. Bullet 5 touches identify's sort: a databox_dev identify compared.

- **From:** `docs/duplication-2026-12-23.md` 3.12 (five bullets).
  Assessment: IN44 and IN45 go after "dup 3.12's iterators" (IN45 is
  `PooledCache._cursor()` and `_stream()`); IN42 sends the subsidiary's
  `clear` / `optimize` through this entry's `_tables()` if it exists; AR8
  names part of its plan as "already planned as dup 3.12"; SEC34 is not
  done while this has a PR open on `storage/cache/postgres.py`.
- **Kind:** move
- **Status on 2026-12-25:** not started. (`_slice_predicate`, `storage/cache/postgres.py:644`,
  already holds the slice arithmetic once.)
- **Now / To do:**
  1. **Postgres cache iterators.** One loop written nine times
     (`storage/cache/postgres.py:679-796`: `iter_records_slice`,
     `iter_keys_with_type`, `iter_keys_slice`, `iter_keys_since`,
     `iter_records`, `iter_keys`, `iter_records_type`,
     `iter_keys_type_slice`, `iter_keys_type`), differing in column list,
     WHERE, ORDER BY, cursor size and whether `_read_barrier()` is called
     (`iter_keys_since` and the three type ones do not; no comment says
     why). The type filter is built three times (`:747-751`, `:768-772`,
     `:788-792`) with the concept list as a literal, repeating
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
     (`clear`), `:1111-1122` (`optimize`); `storage/cache/postgres.py:1018`
     (`clear`), `:1129-1154` (`optimize`). `ReferenceMap`
     (`idmap/postgres.py:1627`) and `NetworkOperationMap` (`:2234`) also
     repeat `__init__`, `clear`, `backup_tables`, `iter_keys`,
     `_export_state`, `delete`, `has_item`. Owner: on `PostgresStorage`
     (`storage/postgres/base.py:246`), `_tables()` (default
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
     `process/base/loader.py:447-483` (`_lmdb_env` `:451` calls `lmdb.open`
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
- **Size:** M; one PR per bullet.

- **Since 2026-12-25:** SEC34 (#711) changed `storage/cache/postgres.py` (the key column allow-listed); line numbers in the entry are today's.

### DUP-1.9. The four named caches exist in both back ends and disagree

- **Ids:** `DUP-1.9` (outstanding)
- **Status:** Awaiting Rob's decision: yes or no (Rob left this one on 2026-12-23).
- **Priority:** unset
- **Source says it needs:** Rob's yes. **Opus writes, Fable reviews** (backups name the class paths).

- **From:** `docs/duplication-2026-12-23.md` 1.9.
- **Kind:** fix
- **Status on 2026-12-25:** not started
- **Now:** `storage/cache/filesystem.py:447-470`: `DataCache`,
  `InternalRecordCache`, `ExternalRecordCache`, `MergedRecordCache`, each
  only setting a default `tabletype` (`data_cache`, `record_cache`,
  `ext_record_cache`, **`record2_cache`**). `storage/cache/postgres.py:1322-1370`:
  the same four names, setting `pk_defn`, `key` and `tabletype`; merged is
  **`merged_record_cache`** there. pipeline-configs names only
  `storage.cache.filesystem.FsCache` (5 records) and
  `storage.cache.postgres.MergedRecordCache` (1); the other Postgres three
  are the defaults in `config_schema.py:141-154` (`COMPONENTS`). In the
  package and tests the filesystem four are used only by
  `tests/test_cache_abstract.py:16` (`MergedRecordCache`).
- **To do:** drop the four filesystem subclasses (move the test to
  `FsCache` with a `tabletype`); the Postgres ones keep their class paths
  (backups name them: `process/backup.py:130`, `tests/test_backup.py:389`),
  with `pk_defn`, `key` and the default `tabletype` as class attributes read
  in one base `__init__`. Table names must not change (`<source>_<tabletype>`).
- **Size:** S.

### DUP-1.3. VIAF's code tables are in three places

- **Ids:** `DUP-1.3` (outstanding)
- **Status:** Awaiting Rob: the NDL entry (ask the reconciler for NDL identifiers, a reconcile behaviour change, or stop indexing them) and the VIAF decision (DEV-20).
- **Priority:** unset
- **Source says it needs:** Rob's answer on NDL, and Rob's VIAF decision (the assessment's BUG38 and others "wait with VIAF"; the structure review left `sources/oclc` out as asked). VIAF is configured (`pipeline-configs subs/sources_cache/viaf.json` names the five `sources.oclc` classes; no class is renamed). **Opus writes, Fable reviews** (reconcile lookups). The NDL change needs a reconcile comparison on databox_dev.

- **From:** `docs/duplication-2026-12-23.md` 1.3 ("[checked: three tables]").
- **Kind:** fix
- **Status on 2026-12-25:** not started
- **Now:** `sources/oclc/loader.py:8-18` `INDEX_PREFIXES` (VIAF source code
  to the prefix the identifier index keys with: `"NDL": "japan"`);
  `sources/oclc/mapper.py:33-43` `self.viaf_prefixes` (source code to
  namespace: `"NDL": "http://id.ndl.go.jp/auth/entity/"`, and `"ULAN"`
  beside `"JPG"`); `sources/oclc/reconciler.py:11-21` `self.viaf_prefixes`,
  a copy of the loader's table that **nothing reads** (`grep -rn
  viaf_prefixes lux_pipeline`: the only readers are `oclc/loader.py:135` and
  `oclc/mapper.py:191, 200`, both of the mapper's). The reconciler's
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
- **Size:** S without NDL; M with it.

### STRUCT-D1. `InputEntry` and `IdentifierRule` out of `Loader` **BASE CLASS**

- **Ids:** `STRUCT-D1` (outstanding)
- **Status:** Approved by Rob (2026-12-24, including the change to `Loader`, a **BASE CLASS**), not implemented. Condition: after the databox_dev load comparisons (DUP-4.1) are read, "so two changes to the loader are not checked by one run".
- **Priority:** unset
- **Source says it needs:** the ORCID and Wikidata comparisons read (DUP-4.1); databox_dev for the check.

- **From:** `docs/structure-2026-12-24.md` D1; tasks "D1. `InputEntry` and
  `IdentifierRule`".
- **Kind:** move
- **Status on 2026-12-25:** not started. Waiting on the databox_dev load comparisons (see
  DUP-4.1): GeoNames old loader against the DSL was identical on 13.5M
  records; the ORCID and Wikidata sample-load comparisons have run
  (`~/lux/restore-test/day9.sh`, log `day9.log`) and **have not been read**.
- **Now:** `process/base/loader.py` (1,361 lines) `Loader` (`:216`) does two
  jobs: walking a dump, and working out what one `input_files` entry means.
  The second:
  - constants `IDENTIFIER_SOURCES` (`:148`), `IDENTIFIER_STEPS` (`:149`),
    `DEFAULT_IDENTIFIER_FORM` (`:150`), `_OUTSIDE` (`:170`);
  - `entry_identifier(entry, spec)` (`:841`), `entry_include(entry)`
    (`:1109`), `entry_slice(entry)` (`:1134`): check and expand one key of an
    entry dict;
  - `configured_identifier(load_type, spec)` (`:892`),
    `configured_entries(load_type)` (`:1093`), `configured_type` (`:1097`),
    `configured_include` (`:1122`), `configured_slice` (`:1128`): the same
    "for the config's one entry";
  - the result travels as a dict, `info = {"path", "fmt", "slice",
    "include", "identifier"}`, built in two places (`override_file`
    `:1178-1188`; `prepare` `:1250-1263`) and read in the walk
    (`_load_files` `:1304-1315`);
  - the identifier rule is a second dict (`{"from", "fields", "form"}`),
    read through `self._identifier_rule` (`:272`) by `tab_prefix` (`:677`),
    `extract_identifier` (`:778`), `name_identifier` (`:796`),
    `shape_identifier` (`:810`) and `_skip_outside` (`:835`).
  Nothing outside `loader.py` calls the `entry_*` / `configured_*` methods
  (checked at HEAD). Readers of `my_files` as dicts outside it:
  `sources/geonames/loader.py:100-107, 125-126` (reads and **rewrites**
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
- **Size:** M; about 240 lines leave `Loader`; every source loads through it.

- **Since 2026-12-25:** BUG47 is merged (#750), so "BUG47's three lines may be folded in" no longer applies. IS11b (#755) made the component bases' `__init__`s cooperative (`Component`): read `Loader.__init__` again before moving code.

### STRUCT-E3. A source index's rows and loader as one class (`IndexOf`)

- **Ids:** `STRUCT-E3` (outstanding)
- **Status:** Awaiting Rob's approval, and Rob's answer: `write_slice` as a method of `IndexLoader` (a **BASE CLASS** addition; recommended) or left a function.
- **Priority:** unset
- **Source says it needs:** Rob's approval and the `write_slice` answer.

- **From:** `docs/structure-2026-12-24.md` E3; tasks "E3. `IndexOf`".
- **Kind:** move
- **Status on 2026-12-25:** not started
- **Now:** `artifacts/indexes.py` has eight module functions around the
  classes `SourceIndex` (`:188`) and `IndexFile` (`:270`): `load_rows(cfgs,
  source, index)` (`:59`), `source_loader_class(cfg)` (`:65`),
  `load_fed(cfg, index)` (`:76`), `latest_load_rows(cfgs, source, index)`
  (`:82`), `loader_class(cfg)` (`:152`), `source_loader(cfgs, source)`
  (`:165`), `runs_dir(tmp)` (`:175`), `write_slice(ldr, dirs, worker,
  workers, progress)` (`:180`). Both classes then define `load_fed` and
  `rows()` as calls to them (`:220-227`, `:291`, `:332`; `:260-262`). Other
  callers: `process/tasks/index_task.py:37-38, 83, 124-126, 145`;
  `config_checks.py:317-320` (`load_fed`); `artifacts/artifact.py:525-527`
  (`latest_load_rows`, for the status row; it was in `artifacts/cache.py`
  when the review was written); tests `test_index_rows.py` (about 15 calls),
  `test_wikidata_loader.py:83`, `test_viaf_loader.py:88`,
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
- **Size:** S.

- **Since 2026-12-25:** `source_loader_class`, `load_fed` and `loader_class` take a `roots=()` argument since #724 (SEC16, extension roots); the line numbers in the entry are today's.

### DUP-3.10. Artifacts: compiled stores, generators, datacache reads, sheets

- **Ids:** `DUP-3.10` (outstanding)
- **Status:** Bullets 1 and 3 not yet proposed to Rob (Opus, tests only). Bullet 2 awaits Rob's approval of the **BASE CLASS** `generate` wrapper on `ArtifactGenerator`; bullet 4 awaits Rob's decision (the stores as the only checker of sheet rows, which changes what lands in `left_out`).
- **Priority:** unset
- **Source says it needs:** Rob's answer for bullet 4; Rob's approval of the base class change in bullet 2. Opus, tests only, for 1 to 3 (`tests/test_artifact_stores.py`, `test_pairs.py`, `test_copied.py`, `test_member_mixins.py`, `test_artifact_sheets.py`).

- **From:** `docs/duplication-2026-12-23.md` 3.10 (four bullets).
  Assessment: IN17 leaves "which checker wins" to this entry's sheets
  bullet; SEC10 and SEC31 mention it.
- **Kind:** move; the sheets bullet is a decision
- **Status on 2026-12-25:** not started. (E1's mixins, #696, were approved to go before
  this list's generator bullet, and did.)
- **Now / To do:**
  1. **Compiled stores.** `compile` / `generate` and the "leave out a bad
     row" protocol are written once per store:
     `artifacts/stores/pairs.py:97-176`, `record_fixes.py:188-277`,
     `rule_tables.py:49-119`, `entity_judgments.py:117-182` (60 to 90 lines
     each; each builds `self.left_out = []` and appends `{"origin",
     "problem"}`). Differences to keep: `EntityJudgments` raises on a bad
     judgment; `Pairs` logs only the first `LOGGED_BAD`. Owner:
     `CompiledStore` (`artifacts/stores/base.py`) owns `generate` as a
     template (a subclass gives `compile()`: entries, extra dbs, counts,
     summary) plus `leave_out(member, origin, problem)` and
     `finish_bad(good)`; `artifacts/ai.py:451` (`_leave_out`) can share it.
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
     (`canonical_pairs` `:147-166`, the judgments `:182-226`) and again by
     `Pairs.compile` and `EntityJudgments.compile`; `FIX_FIELDS` is at
     `process/sheets.py:68` (seven names) and
     `artifacts/stores/record_fixes.py:33` (the seven and more). Making the
     stores the only checker changes which rows land in `left_out` and the
     CSV content: **ask Rob first**.
  Store formats do not change; no risk to a build.
- **Size:** M; one PR per bullet.

### DUP-3.6. Store-target commands (`Target`, `TargetsHandler`)

- **Ids:** `DUP-3.6` (outstanding)
- **Status:** Not yet proposed to Rob. **Opus writes, Fable reviews** (`clear` and `restore` are destructive).
- **Priority:** unset
- **Source says it needs:** **Opus writes, Fable reviews** (`clear` and `restore` are destructive).

- **From:** `docs/duplication-2026-12-23.md` 3.6. Assessment items that
  land in or wait on it: IN29 (the counts and maintenance half), IN34 (with
  3.8), IN7 (`counts.py`'s "empty?" rule until `Target` takes it).
- **Kind:** move
- **Status on 2026-12-25:** not started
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
  `pg_maintain.py:96-100`, `completion.py:49` (`CACHE_TYPES`), `show.py:36`
  (`SAMPLE_CACHES`); `clear.py:40` has its own default.
- **To do:** backup's `Target` (`backup.py:41`: kind, name, labels, `open`)
  moves to `cli/_targets.py` with a `TargetsHandler(BaseHandler)`:
  `add_target_args`, `resolve_targets`, per-command defaults. One tuple of
  cache types. **Differences to keep:** defaults (clear: recordcache only;
  restore selects from a manifest) and the idmap `--force` rule
  (`_targets.idmap_names`; `clear.py:78-87`, `restore.py`). Manifest names
  do not change. Tests first: each command's resolution of "nothing named",
  a group, a list, an unknown name, and the `--force` refusals.
- **Size:** M; about 100 lines.

### DUP-3.4. Which sources does a name select

- **Ids:** `DUP-3.4` (outstanding)
- **Status:** Not yet proposed to Rob. **Opus writes, Fable reviews** (the copies disagree on "all").
- **Priority:** unset
- **Source says it needs:** **Opus writes, Fable reviews** (the copies disagree on "all"). Assessment IN35 removes `records.group_of` in favour of `Config.source_group` "if dup 3.4 left it".

- **From:** `docs/duplication-2026-12-23.md` 3.4.
- **Kind:** move
- **Status on 2026-12-25:** not started
- **Now:** about eight copies, which disagree on what "all" means:
  - internal + external: `cli/_handler.py:172-191`
    (`BaseHandler.resolve_sources`), `process/tasks/_task_manager.py:254-271`
    (`prepare_single`, `prepare_all`);
  - all three groups: `cli/_targets.py:20-40` (`lookup`, `all_sources`,
    `sources`), `cli/list.py:84-103, 127-133` (reports unknown names, does
    not raise or strip);
  - overrides of `resolve_sources` in `cli/merge.py:51`, `upload.py:226`,
    `clear.py:65`, `refetch.py:47`, `reconcile.py:63`, `counts.py:49`;
  - `records.py:72` `group_of`, which is `Config.source_group`
    (`config.py:884`; `source_config` `:889`);
    `artifacts/stores/record_fixes.py:154` `known_source`;
    `cli/build.py:366, 496`; `cli/artifact.py:195-210`;
  - not to edit: `process/phases/reconcile.py:34` and `merge.py:42`
    (`select_sources`; see DUP-3.11).
- **To do:** `Config.select_sources(which, all_groups=...)` returning
  `(group, cfg)` pairs, beside `source_group` / `source_config`. Tests
  first: pin what "all" means for each command (it differs, and each
  command keeps its own meaning), and the `ValueError("Unknown source: x")`
  text. Then the copies call it.
- **Size:** S; about 70 lines.

### DUP-3.3. One SPARQL client

- **Ids:** `DUP-3.3` (outstanding)
- **Status:** As DUP-3.2: approved in substance; awaiting Rob's answer on how to land `origin/network-clients`. SEC8, which goes before it, is merged (#739). **Fable writes.**
- **Priority:** unset
- **Source says it needs:** as DUP-3.2. **Fable writes.**

- **From:** `docs/duplication-2026-12-23.md` 3.3.
- **Kind:** move
- **Status on 2026-12-25:** not on main; written on `origin/network-clients` with 3.2
  (commit `f2234244`: `process/network/sparql.py`, 206 lines: `SparqlError`,
  `class SparqlClient(HttpClient)` with `select`, `tsv`, `rows`, `send`,
  `update`; `tsv_literal`, `tsv_iri`). See DUP-3.2 for its state.
- **Now:** `artifacts/base.py:192-267`: `_sparql_once`, `sparql_json`
  (`:208`), `_sparql_tsv_once`, `sparql_tsv` (`:249`), the same retry loop
  twice; `sparql_rows`, `tsv_iri`, `tsv_literal` beside them.
  `storage/qlever/base.py:67-111` `SparqlClient` (POST, `QleverError`, no
  retry). The artifact functions are imported outside `artifacts/`:
  `sources/wikidata/harvester.py:24` and `sources/wikidata/uploader.py:21`
  (`sparql_rows`, `tsv_iri`, `tsv_literal`), so they are not artifact code.
  Other users: `artifacts/getty.py:71, 159, 226`,
  `artifacts/languages.py:156`, `artifacts/pairs.py` and
  `artifacts/wikidata.py` (TSV). The Getty endpoint constant is at
  `artifacts/getty.py:48` and `artifacts/languages.py:48`; Wikidata's at
  `sources/wikidata/base.py:12` and `artifacts/languages.py:47`.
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
- **Size:** S to M; about 40 lines saved.
