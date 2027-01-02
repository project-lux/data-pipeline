# To do: docs

Documentation still to write or correct in `docs/`.

5 entries, most urgent first: Rob's "high priority", then the source's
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

### AR14. What a build's artifact check covers

- **Ids:** `AR14` (assessment architecture; from arch G)
- **Status:** Awaiting Rob's decision; the recommendation is **don't do (a); do (b), the docs sentence**, and confirming it is the approval of no change. ART-1 is merged (#703), so (b) can be written now. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** After ART-1 (merged, #703).

**Proposal** (kind: docs; risk: L; base class: no):

arch proposal G.

**Now.** `build.check_artifacts` reads `cache.status()` for every
configured artifact (`cli/build.py:145`) and refuses on any at the error
level (`:157-164`), whether or not a phase of this build reads it. Which
phase reads which artifact is in code, per reader
(`reconcile_task.RECONCILE_STORES`, `build.MAPPING_STORES`,
`reconciler_indexes`, `PairsStore`, `FixesStore`, `AiStore`).

**Problem.** None today: every enabled artifact feeds a store a build
reads (`wikidata_lux_id_edits` is disabled). It becomes one the day an
artifact exists for an upload only.

**Proposed.** Either (a) a `reads` class attribute on the handlers that
read artifacts, and `check_artifacts` over the union of this build's
phases' `reads`; or (b) one sentence in `docs/artifacts.md`: "a build
checks every enabled artifact, whether or not its phases read it".

**Benefit.** (a) a build is not refused for an artifact it does not use;
(b) the behaviour is written down.

**Risk: L.** (a) changes a refusal.

**Decision.** Recommended: **don't do (a)**; do (b), a docs line, after
ART-1. Revisit (a) when an upload-only artifact exists; on `Artifact` it is
about ten lines.

**Task** (What a build's artifact check covers (docs)):

**After.** ART-1 merged.

**Files and symbols.** `docs/artifacts.md` (where `lux build`'s check is
described). `cli/build.py`: `check_artifacts` (read only).

**Confirm first.** `check_artifacts` reads `status()` for every configured
artifact and raises on any error level.

**Steps.** One sentence in `docs/artifacts.md`: a build checks every
enabled artifact, whether or not its phases read it; a disabled artifact is
not checked. No code.

If Rob chooses option (a) instead: a `reads` class attribute (tuple of
artifact names or kinds) on the handlers that read artifacts;
`build_problems` takes the union for the selected phases; tests for an
upload-only artifact at the error level not refusing a build.

**Must stay identical.** Everything.

**Docs.** As above.

**Not verifiable locally.** Nothing.

**Size.** One sentence. Ten minutes.

### SUB-2. subsidiary-idmap.md still describes a Redis master and a deleted script

- **Ids:** `SUB-2` (outstanding), `CP-40` (outstanding), `CP-41` (outstanding), `IN4` (assessment architecture; its Docs part)
- **Status:** Needs no decision alone; or in the assessment's IN4, which awaits Rob.
- **Priority:** unset
- **Source says it needs:** nothing.

- **From:** `docs/code-problems-2026-12-09.md` line 85,
  `docs/comment-audit-2026-12-08.md` line 85, and the assessment
  (the assessment's architecture: "`docs/subsidiary-idmap.md:37, 39, 97, 103` describe a
  Redis master"); found again while sorting.
- **Same work as:** CP-40 and CP-41 (two of its lines). All three are the Docs part of the assessment's IN4.
- **Kind:** docs
- **Status on 2026-12-25:** not started.
- **Now:** the `masterMap` row ("The sample `map_idmap.json` is redis"),
  the `copyUpdateToken` row ("free against a redis one"), "redis kept
  update tokens as pseudo-members ... the same test `migrate-idmap.py`
  uses" (`migrate-idmap.py` was deleted in `dd5678ed`).
- **To do:** the assessment's IN4 (the assessment's architecture, "The
  subsidiary's Redis-era probes and fallbacks") lists this file under
  Docs: correct it in that PR.
- **Size:** small.

**As recorded under `CP-40` (`docs/subsidiary-idmap.md` names `migrate-idmap.py`, which was deleted):**

- **From:** `docs/code-problems-2026-12-09.md`, "Docs outside the comment pass", bullet 1 (`docs/subsidiary-idmap.md:105`).
- **Now:** `docs/subsidiary-idmap.md:101-103`: "Tokens are filtered out of incoming member sets, the same test `migrate-idmap.py` uses." No `migrate-idmap.py` in the repository (deleted in 0f5d4b22).
- **To do:** covered by **IN4** in the assessment's architecture, which rewrites `docs/subsidiary-idmap.md:37, 39, 97, 103` for Postgres and memory masters. Alone: end the sentence at "member sets." (the whole bullet describes a Redis master and goes if IN4 is done).

**As recorded under `CP-41` (`docs/subsidiary-idmap.md`'s `masterMap` row says the sample `map_idmap.json` is Redis):**

- **From:** `docs/code-problems-2026-12-09.md`, "Docs outside the comment pass", bullet 2.
- **Now:** `docs/subsidiary-idmap.md:37`: "| `masterMap` | **Required.** The `name` of another map store config ... The sample `map_idmap.json` is redis; ...". A map with no `storeClass` is Postgres (`config.py:801`), and the live map is.
- **To do:** covered by **IN4** in the assessment's architecture (the four doc lines). Alone: the row says "the live `idmap` is `storage.idmap.postgres.IdMap`" and drops the Redis sentence.

### TODO-4. install.md does not say how to get Python 3.11+ on Ubuntu 22.04

- **Ids:** `TODO-4` (outstanding)
- **Status:** Needs no decision. Rob has uncommitted changes to `docs/install.md` in progress (they do not touch this).
- **Priority:** unset
- **Source says it needs:** nothing

- **From:** `docs/to-do.txt` A.4
- **Kind:** docs
- **Status on 2026-12-25:** partly done: `docs/install.md:3` says "needs Python 3.11 or later"; `pyproject.toml:9` `requires-python = ">=3.11"`.
- **Now:** `docs/install.md:14-16` (Ubuntu): `apt install python3-pip python3-venv git`, then `:39` `python3 -m venv ENV`. On Ubuntu 22.04 that is Python 3.10, and `pip install -e .` refuses.
- **To do:** in section 1 (Ubuntu), one paragraph: on 22.04 install 3.12 from the deadsnakes PPA (`add-apt-repository ppa:deadsnakes/ppa; apt install python3.12 python3.12-venv`) or with `uv`, and make the venv with `python3.12 -m venv ENV`; 24.04's `python3` is 3.12 and needs nothing. (The build server's `~/ENV3` and databox_dev's `~/lux/ENV` are 3.12 made this way.)
- **Size:** 5 lines

### TODO-11. install.md as one straight path, with time and disk per step

- **Ids:** `TODO-11` (outstanding)
- **Status:** Needs databox_dev for the numbers; no decision.
- **Priority:** unset
- **Source says it needs:** databox_dev for the numbers

- **From:** `docs/to-do.txt` D.11
- **Kind:** docs
- **Status on 2026-12-25:** partly done: `docs/install.md` is in order (1 system packages, 2 code, 3 an installation, 4 data, 5 a first build) and says when to run `lux pg-tune` (`:197-208`, "again after the first build").
- **Now:** no expected time or disk for any step and no disk-sizing table (`grep -n -i "GB\|disk\|hours" docs/install.md`: nothing). `:372-374` names a `sheets` build phase that `cli/build.py:110` no longer has. `:176` says "pipeline-configs has eighteen" artifacts; pipeline-configs `subs/artifacts_cache/` has 21 records (the table's rows name 21: count them when editing).
- **To do:** (1) a table at the top of section 4: per source, download size, load time, datacache size, from databox_dev's run records (`<log_dir>/download-*/run.json`, `load-*/run.json`, `lux counts`, `lux pg-maintain` table sizes) and `docs/devbox-install-2026-12-14.md`; a total disk figure for `dumps_dir`, Postgres, `indexes_dir`, exports. (2) Number the commands of sections 4-5 as one list (TODO-5a). (3) Fix the phase list and the artifact count. (4) TODO-3b/3c/4's lines.
- **Size:** half a day

### IMG-1. The architecture diagrams show the 2024 pipeline

- **Ids:** `IMG-1` (outstanding)
- **Status:** Awaiting Rob: redraw one current diagram for the README, or remove the README's Architecture section in favour of `docs/codebase.md`. `README.md` links `docs/architecture2.png`: it cannot simply be deleted.
- **Priority:** unset
- **Source says it needs:** Rob.

- **From:** `docs/architecture.png`, `docs/architecture2.png`, `docs/architecture2-annotated.png`.
- **Kind:** docs / decision
- **Status on 2026-12-25:** not started. All three date from the initial import (13b08f43, 2024-03-04) and have never been changed.
- **Now:** one link in the repository: `README.md:122`, `![architecture diagram](docs/architecture2.png)`. Nothing links `architecture.png` or `architecture2-annotated.png` (`git grep`). None shows the current architecture:
  - `architecture2.png` (the one the README shows): harvest, fixes, reconcile, re-identify, merge, map, export, load into MarkLogic. The phases are still broadly right, but it shows "Ext Reconciled Cache", "Unit Rec Cache2" and "Ext Rec Cache2" (the reconciled caches and recordcache2 were dropped, #526/#527) and a "Merged ML Cache" (dropped, #525), MarkLogic as the only target (no QLever export), a "Scheduler", and no artifacts, compiled stores, reference graph, uploads or `lux update`.
  - `architecture2-annotated.png`: the same with file names that no longer exist (`run-integrated.py`, `run-merge.py`, `run-export-load.py`, `idmap/redis.py`, `collector/collect.py`, `harvester/activitystreams.py`, `config/config.py`, `marklogic/middleware.py`) and a Redis "Refs Queue".
  - `architecture.png`: an older design again (re-identify before merge on each side, "Gather IDs", "Fetch Ext Record", "GeoCoder", "Ext Search Service").
- **To do:** Rob decides: redraw one current diagram for the README (source format kept beside it so it can be edited), or remove the README's Architecture section in favour of `docs/codebase.md`. Either way `git rm` the two unlinked images; `architecture2.png` goes when the README stops linking it. Not deleted here, as instructed.
- **Size:** small (removal) or medium (a new diagram).
