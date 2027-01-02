# Security tasks (2026-12-25): for implementing agents

**No task starts until Rob has approved that item.** The findings, their
reasons and the decisions Rob must make are in `security.md`; the
numbers here are the same. Every finding is its own item with its own task,
approved or refused on its own.

## Rules for every task

- One task is one PR, on a branch from current `main`, opened against `main`.
  **Never stack PRs.** Where a task depends on another, wait until that one is
  merged, then branch from `main`. Where "May share a PR" names another task
  and both are approved, they may be one PR (they touch the same lines);
  otherwise never open two PRs on the same file at once.
- Read `CLAUDE.md` and the task's `docs/modules.md` sections first. Line
  numbers are from `origin/main` at f3e9c633; find the symbols by name. #700
  has since replaced `_introspect.listed_command_spec` / `argv_from_values`
  by `CommandSpec.listed` / `CommandSpec.argv`, and spec dicts by attributes.
- **Confirm the item before changing anything**: run the greps the task
  gives and compare with what it says. If the code has moved on, stop and
  report.
- These are **fixes**: each changes behaviour on purpose, and says what. None
  changes a record a build makes, except SEC10, SEC11 and SEC43b under a
  configured limit. No change to reconcile, identify, merge or export logic
  beyond what SEC43 and SEC46 name. Never edit a `with timer.stage(...)`
  block or a loop in `process/phases/`.
- A refusal raises with a message that names the value and what to do. Library
  code logs through `logging.getLogger("lux_pipeline")` and never prints.
- No shim: a retired option or key is removed, and every caller, test and doc
  changes in the same PR.
- A new config key is optional with a fallback, described in
  `config_schema.py`, with a pipeline-configs companion PR checked by
  `LUX_BASEPATH=../pipeline-configs/system lux config check`. Otherwise the PR
  says "pipeline-configs: no change" and how that was confirmed.
- A base class change is marked **BASE CLASS** and needs Rob's approval of
  that item specifically.
- Tests first: write the tests the task lists, see them fail, then make them
  pass. `python -m pytest tests/ -q` with `/Users/rs2668/Development/ENV/bin/python`.
  Build tests on `tests/webui_fixtures.py`, never on `docs/sample_config` or
  pipeline-configs. No test opens a socket: stub the session or the client.
- Docs: correct each `docs/modules.md` section the change makes wrong, in the
  same PR. `docs/install.md` has an uncommitted local edit in Rob's checkout:
  do not touch that file without asking.
- The PR body says what changed, the test counts, what was not verified, and
  the pipeline-configs note.

## Dependencies at a glance

| Task | After | May share a PR with | Waits on decision |
|---|---|---|---|
| SEC1 | none | SEC21 (same class) | 1 |
| SEC2 | none | SEC25 | 3 (**BASE CLASS**) |
| SEC3 | SEC1, SEC2 merged (same files) | none | 4, 5 (**BASE CLASS**), 6 |
| SEC4 | none | SEC26 | 7 |
| SEC5 | none | none | 8 |
| SEC6 | none; before DUP-3.2 | SEC13 | 9 |
| SEC7 | SEC4 merged | none | 10 |
| SEC8 | none; before DUP-3.3 | SEC9 | 11 |
| SEC9 | the servers' bind address checked | SEC8 | 12 |
| SEC10 | none | none | 13 |
| SEC11 | SEC10 merged (for `maxGrowth`) | none | 14 |
| SEC12 | SEC7 merged; SEC36 merged (for `check_private`) | none | 15 |
| SEC13 | none | SEC6 | 16 |
| SEC14 | none | none | 17 |
| SEC15 | none | none | 18 |
| SEC16 | none | SEC17 | 19 |
| SEC17 | SEC16 decided | SEC16 | 20 |
| SEC18 | inside DUP-3.2 | SEC19, SEC20 (all in DUP-3.2) | 21 |
| SEC19 | inside DUP-3.2 | as SEC18 | 22 |
| SEC20 | inside DUP-3.2 | as SEC18 | 23 |
| SEC21 | SEC1, SEC3 merged | SEC1 | 24 |
| SEC22 | none | SEC23 is a different file; none | 25 |
| SEC23 | none | none | 26 |
| SEC24 | SEC1 merged | none | 27 |
| SEC25 | SEC2 merged | SEC2 | 28 |
| SEC26 | none | SEC4 | 29 |
| SEC27 | none | none | 30 |
| SEC28 | inside DUP-3.8's streaming helper | none | 31 |
| SEC29 | SEC4 merged (same file) | none | 32 |
| SEC30 | not while STRUCT-F2 is open | none | 33 |
| SEC31 | none | none | 34 |
| SEC32 | none | none | 35 |
| SEC33 | none | SEC35 | 36 |
| SEC34 | not while DUP-3.12 is open on the file | none | 37 |
| SEC35 | none | SEC33 | 38 |
| SEC36 | the servers' files checked | none | 39 |
| SEC37 | none | none | 40 |
| SEC38 | none | SEC43a | 41 |
| SEC39 | none | none | 42 |
| SEC40 | none | none | 43 |
| SEC41 | none | none | 44 |
| SEC42 | not open with SEC16/SEC17 (`config_checks.py`) | none | 45 |
| SEC43a | none | SEC38 | 46 |
| SEC43b | SEC43a merged; the measurement | none | 46 |
| SEC44 | SEC6 decided | none | 47 |
| SEC45 | none | none | 48 |
| SEC46 | none | none | 49 |
| SEC47 | not started (recommended "don't") | none | 50 |

Shared with other fragments (see `README.md`, the duplicates register):
SEC4 and SEC26 also do the architecture fragment's IN38; SEC43a's set
change is also in the structure fragment's P3 (SEC43a first); SEC43b's
measurement also records what IS13 and BUG53 need; SEC19's VIAF site is
also in BUG38.

---

## SEC1. The Wikidata sender validates plan rows and the pointer

> Approved by Rob, 2026-12-25 (see `security.md` SEC1 for the decision and any amendment). State: in progress: branch `signed-uploads` (paused under the one-agent rule).

**After.** None. May share a PR with SEC21.

**Files and symbols.** `sources/wikidata/uploader.py`: `QID`,
`LuxIdPlans.PLAN_COLS`, `read_plan`, `check_files`; `LuxIdPlanner` (what a
row's `old`/`new` holds; the directory name
`f"plan-{now:%Y%m%dT%H%M%SZ}"`); `LuxIdUploader.fetch_latest`, `plans_url`,
`latest`. `sources/wikidata/base.py`: `LUX_ID_PROPERTY`; new `LUX_ID`.
`process/network/wikidata.py`: `WikidataTransfer.ACTIONS`.

**Confirm first.**
- `grep -n "setdefault(row\[0\]" lux_pipeline/sources/wikidata/uploader.py`: one hit, in `read_plan`, no check of the row.
- `grep -n 'latest\["plan"\]\|latest\["url"\]' lux_pipeline/sources/wikidata/uploader.py`: used in `fetch_latest` unchecked.
- Read `LuxIdPlanner` for exactly what `old` and `new` hold (a bare YUID, or
  a URI) and which rows leave them empty. Write `LUX_ID` from that, not from
  this document.

**Steps.**
1. Tests (`tests/test_wikidata_ids.py`): a plan made by `LuxIdPlanner` in
   the test passes `read_plan`; a row with four cells, an item `Q0` or
   `P31`, an action `delete`, a `new` of `x y`: each `ValueError` naming the
   line number. A pointer with `plan: "../x"`, and one with `url` under
   another bucket: `fetch_latest` raises before any transfer is built (stub
   `transfer_for`; assert it was not called).
2. `LUX_ID` in `sources/wikidata/base.py`. `read_plan` validates each row.
3. `fetch_latest`: the two pointer checks, `ValueError` naming the pointer's
   URL.

**Must stay identical.** A planner-made plan is read to the same `{item:
[rows]}` (unit test). Every existing test in `tests/test_wikidata_ids.py`
passes unchanged.

**Docs.** `docs/wikidata-ids.md`: what the sender checks; the bucket policy
it still relies on. `docs/modules.md`: the Wikidata uploader.

**Not verifiable locally.** A real fetch from S3. On the VM that sends:
`lux upload --type wikidata_ids --list` reads the latest real plan without
a refusal.

**Size.** ~50 lines, 2 files, 2 h. pipeline-configs: no change.

## SEC2. An S3 key stays below the download directory (BASE CLASS)

> Approved by Rob, 2026-12-25 (see `security.md` SEC2 for the decision and any amendment). State: queued: branch `sec2-s3-paths`.

**After.** None. May share a PR with SEC25.

**Files and symbols.** `process/network/base.py`: `Transfer` (new classmethod
`path_problem`). `process/network/s3.py`: `S3Transfer.listing`, the download
loop (`os.path.join(dest, rel)`).

**Confirm first.**
- `grep -n 'rel = o\["Key"\]' lux_pipeline/process/network/s3.py`: one hit, no check after it.
- `grep -rn "\.listing(" lux_pipeline tests`: every caller, to see who must handle the new error.

**Steps.**
1. Tests (`tests/test_s3_downloader.py`): `Transfer.path_problem` for `a/b`
   (None), `a/../b`, `../x`, `/abs`, `a//b`, `a\\b`, `a\x00b` (each a
   message). A stubbed listing holding `sub/../../x` makes `listing` raise,
   and nothing is written outside `dest`.
2. `Transfer.path_problem(rel)`: a classmethod, pure, no I/O.
3. `S3Transfer.listing` raises `ValueError` naming the key and the prefix.

**Must stay identical.** The listing of a clean prefix (the existing tests
in `tests/test_s3_downloader.py` unchanged).

**Docs.** `docs/modules.md`: `process/network` (the rule and who calls it).

**Not verifiable locally.** On databox_dev: a download of a source with an
`s3` entry lists the same files as before.

**Size.** ~25 lines, 2 files, 1 h. pipeline-configs: no change.

## SEC3. The idmap backup pointer is guarded by host (BASE CLASS)

> Approved by Rob, 2026-12-25 (see `security.md` SEC3 for the decision and any amendment). State: queued after SEC1 (same files).

**After.** SEC1 and SEC2 merged (same files).

**Files and symbols.** `sources/wikidata/uploader.py`:
`LuxIdPlans.check_canonical`. `process/base/uploader.py`: `BaseUploader`,
`IdmapBackupUploader.uploads_from`, `finish`, `latest`, `stale`.
`cli/upload.py`: how `--force` reaches an uploader.

**Confirm first.**
- `grep -n "check_canonical" -r lux_pipeline tests`: defined once, on `LuxIdPlans`.
- `grep -n '"host"\|"machine"' lux_pipeline/process/base/uploader.py`: written in `finish`, never read.
- `grep -n "force" lux_pipeline/cli/upload.py lux_pipeline/process/base/uploader.py`: how `--force` is passed today. If the uploader never sees it, stop and report: the route is a design point for Rob.

**Steps.**
1. Tests (`tests/test_idmap_backup.py`, stubbing `latest()` and
   `socket.gethostname`): a pointer from host A while this is host B:
   `uploads_from` raises, naming both hosts and `--force`; with force it
   proceeds and logs a warning with both; no pointer: proceeds; the same
   host: proceeds.
2. Move `check_canonical` to `BaseUploader`, body unchanged; `LuxIdPlans`
   inherits it. No call added in `IdmapBackupUploader` unless decision 6
   says so.
3. `IdmapBackupUploader.uploads_from`: the host check, before anything is
   copied.

**Must stay identical.** `check_canonical`'s behaviour: the existing
Wikidata tests pass untouched (this part is a **move**). The pointer's
fields and its name (`latest-idmap.json`): backups in S3 name them.

**Docs.** `docs/rebuild.md`: replacing the production machine needs one
`lux upload --type idmap --force`. `docs/modules.md`: uploaders.

**Not verifiable locally.** On databox_dev: `lux upload --type idmap` under
its own alias still works (same host as its own pointer).

**Size.** ~35 lines, 2 files, 1.5 h. pipeline-configs: no change.

## SEC4. The web runner refuses option-shaped values; no abbreviations

**After.** None. May share a PR with SEC26. Step 4 waits on decision 7.

**Files and symbols.** `web/runner.py`: `FORBIDDEN`, `Runner.argv_for`,
`Runner.dry_run`, `Runner.start`. `cli/_introspect.py`:
`CommandSpec.listed`, `CommandSpec.argv`, `Option.flags`, `command_parser`.
`cli/_entry.py`: `build_parser`, the per-command parser.
`cli/_handler.py`: `BaseHandler.parse_args`. `docs/web.md`.

**Confirm first.** Run the reviewer's reproduction with #700's names:

```
PYTHONPATH=$PWD python - <<'EOF'
from lux_pipeline.cli._introspect import CommandSpec
from lux_pipeline.cli import _entry
from lux_pipeline.web.runner import Runner
for values in ({"ref": "--my-w=0"}, {"ref": "--deb"}, {"ref": "--back"}):
    tail = CommandSpec.listed("show").argv(values)[1:]
    full = Runner(None).argv_for("show", tail, "/log/x")
    args, rest = _entry.build_parser().parse_known_args(full[4:])
    print(values, args.my_worker, args.debug, args.background)
EOF
```

Expected today: `0 False False`, `-1 True False`, `-1 False True`. If
`argv_for` already raises, stop and report. `grep -rn "allow_abbrev"
lux_pipeline`: no hit.

**Steps.**
1. Tests (`tests/test_web_runner.py`): `--my-w=0`, `--deb`, `--back`,
   `--pre=/x` as a positional value and as a str option's value are refused
   by `argv_for` and by `dry_run`; every real flag of the spec still passes.
   (`tests/test_cli_entry.py`): `lux --max-w 4 help` exits 2 (step 4).
2. `Runner.check_tail(spec, tail)`: walks `tail` knowing each option's arity
   from the spec, so it tells a flag from a value; a flag must be in the
   spec's flags and not in `FORBIDDEN`; a value must not start with `-`.
   `argv_for` and `dry_run` call it (pass the spec, or look it up with
   `CommandSpec.listed(command)`).
3. `docs/web.md`: the sentence is now true; say how.
4. `allow_abbrev=False` at the four `ArgumentParser(` sites. Before it:
   grep the scripts and cron entries on databox_dev for an abbreviated
   option (`grep -rn "lux " ~/lux --include=*.sh`); list any in the PR.

**Must stay identical.** The argv the runner builds for every form the web
tests post (`tests/test_web_commands.py`, `test_web_runner.py` unchanged
apart from the new cases); `tests/command_specs.json` unchanged.

**Docs.** `docs/web.md`; `docs/cli.md` (no abbreviations); `docs/modules.md`
web runner.

**Not verifiable locally.** A run started from the web on databox_dev (one
`lux counts`) still starts and can be cancelled.

**Size.** ~40 lines, 5 files, 2 h. pipeline-configs: no change.

## SEC5. Completion never expands a configuration name

> Approved by Rob, 2026-12-25 (see `security.md` SEC5 for the decision and any amendment). State: **PR #705**.

**After.** None.

**Files and symbols.** `cli/completion.py`: `names`, `TEMPLATE`
(`_lux_value`, the `set -- $1` line, the `compgen -P ... -W "$words"` line),
`NAME_KINDS`. `config_store.KEY_RE`.

**Confirm first.**
- In a scratch directory: `bash -c 'compgen -W "aat \$(touch cg-marker)x" -- ""'; ls cg-marker`: the file exists (then remove it).
- `grep -n 'compgen' lux_pipeline/cli/completion.py`: which calls take `$words` (configuration names) and which the script's own constants.

**Steps.**
1. Tests (`tests/test_cli_completion.py`): `names()` over a configuration
   with a source key `$(touch x)`, one with a space and one `*` returns none
   of them. A bash test (skipped when bash is absent): source the generated
   script with a `lux` shell function standing in for `lux completion
   --names` that prints `aat $(touch MARKER) *`; call `_lux_value` as `_lux`
   would; assert no `MARKER` file, no glob expansion, and `aat` in
   `COMPREPLY`.
2. `names()` filters by `KEY_RE`.
3. In `TEMPLATE`: `_lux_value` builds `COMPREPLY` with its own loop under
   `set -f` (restored on every return path), applying `$prefix$head`
   itself; `set -- $1` under `set -f`. Leave the `compgen -W` calls over
   `$_lux_commands` and the options.
4. By hand: `lux completion > x.bash; source x.bash`; Tab on `lux harvest
   --source ` offers the sources; comma lists (`--source a,b`) still
   complete.

**Must stay identical.** Every completion the existing tests assert.

**Docs.** `docs/cli.md` (completion: make the script again after upgrading).

**Not verifiable locally.** bash 5 on the servers: run the bash test on
databox_dev as well as on macOS's bash 3.2.

**Size.** ~30 lines, 1 file + tests, 1-2 h. pipeline-configs: no change.

## SEC6. The feed walk stays on the feed's host, with a timeout

> Approved by Rob, 2026-12-25 (see `security.md` SEC6 for the decision and any amendment). State: **PR #706**.

**After.** None; before DUP-3.2 starts. May share a PR with SEC13.

**Files and symbols.** `process/base/harvester.py`: `HarvestProtocol`
(`fetch_json`, where the session is made), `ASProtocol.fetch_collection`,
`fetch_page`, `PmhProtocol.fetch_pmh` and its resumption URL builder.
`sources/japan/harvester.py` (the timeout to copy).

**Confirm first.**
- `grep -n "session.get(" lux_pipeline/process/base/harvester.py`: no `timeout=`.
- `grep -n 'coll\["last"\]\|page.get("prev"' lux_pipeline/process/base/harvester.py`: used with no host check.
- On databox_dev (network): for each source with a harvester, fetch the
  collection, its `last` page and that page's `prev`; print the three
  hosts. Each must equal the collection's host. If one differs, stop and
  report.

**Steps.**
1. Tests (`tests/test_harvester_protocols.py`, a stub session, no store): a
   collection whose `last.id` is on another host: no page fetched, error
   logged. A page whose `prev.id` is `http://169.254.169.254/...`: the walk
   ends, that URL is never requested, nothing is cached under it. An OAI
   resumption URL off-host: the same. Every `get` carries a timeout.
2. `HarvestProtocol.same_origin(url)` against the collection URL kept when
   the walk begins (set where the collection or OAI endpoint is first used;
   `__init__` opens nothing).
3. `fetch_page` and the OAI resumption refuse and end the walk.
   `fetch_json` and `fetch_pmh`: `timeout=HarvestProtocol.TIMEOUT`, a class
   constant `(10, 120)`.

**Must stay identical.** A walk over a same-host feed: pages fetched, their
order, the page cache writes and the phase-1 list (existing tests in
`test_harvester_protocols.py`, `test_harvest_task.py`,
`test_japan_harvest.py` unchanged).

**Docs.** `docs/modules.md`: harvester (the origin rule; the timeout).

**Not verifiable locally.** On databox_dev: `lux harvest --source ycba`
before and after gives the same phase-1 list (`diff` of
`all_ycba_uris.txt`).

**Size.** ~40 lines, 1 file + tests, 2-3 h. pipeline-configs: no change.

## SEC7. `lux serve` always has a token

**After.** SEC4 merged.

**Files and symbols.** `cli/serve.py`: `CommandHandler.settings`, `run`,
`open_browser`, the printed URL. `web/settings.py`: `Settings.check`,
`Settings.token`. `web/security.py`: `require_token`. `web/app.py`: `login`
(`if not settings.token`). `tests/webui_fixtures.py`: `make_client`.

**Confirm first.** `grep -rn "if not token\|not settings.token\|not self.token" lux_pipeline/web lux_pipeline/cli/serve.py`: the tokenless branches. `grep -rln "make_client(" tests | wc -l`: how many tests get a client from the fixture.

**Steps.**
1. Tests (`tests/test_web_security.py`, `tests/test_cli_serve.py`):
   `Settings(token=None).check()` raises; the handler's settings with no
   `--token` and no `LUX_WEB_TOKEN` have a 32-character token; every route
   answers 401 (or redirects to `/login`) without it; with the fixture's
   token every existing test passes.
2. The handler mints (`secrets.token_urlsafe(24)`) when none is given and
   prints the sign-in URL once, to the terminal only, never to a log file.
3. `Settings.check` refuses no token on any host. Remove the tokenless
   branches.
4. `make_client` gives a token and sends it by default; a test that needs a
   signed-out client asks for one.

**Must stay identical.** Every route's behaviour for a signed-in client.

**Docs.** `docs/web.md`: starting, signing in, "Limits".

**Not verifiable locally.** `lux serve` on databox_dev over `ssh -L`.

**Size.** ~30 lines + fixture changes across the web tests, 2-3 h.
pipeline-configs: no change.

## SEC8. The QLever token is not logged or put in a URL

> Approved by Rob, 2026-12-25 (see `security.md` SEC8 for the decision and any amendment). State: approved; not implemented.

**After.** None; before DUP-3.3. May share a PR with SEC9.

**Files and symbols.** `storage/qlever/base.py`: `SparqlClient.update`,
`SparqlClient._post`; the store class's `_run`, `token`.

**Confirm first.** `grep -n '"access-token"' lux_pipeline/storage/qlever/base.py`: one hit, in `params`. `grep -n 'logger.info(f"qlever: ' lux_pipeline/storage/qlever/base.py`: one hit, no redaction.

**Steps.**
1. Tests (`tests/test_refgraph.py`): `_run` over a stub process whose output
   holds the token logs `***` and never the token (`caplog`); `update` posts
   with `Authorization: Bearer <token>` and no `access-token` parameter
   (stub session).
2. `_run`: read the token without creating one (if `token()` mints when the
   file is absent, add a read that does not); redact when one exists.
3. `update`: the header.

**Must stay identical.** The Qleverfile's text (pin it in a test if none
does).

**Docs.** `docs/refgraph.md`: `ps` shows the token to local users.
`docs/modules.md`: `storage/qlever`.

**Not verifiable locally.** On databox_dev: an update with the bearer
header is accepted by the installed `qlever-server` (a one-triple insert
and delete on a scratch index). If refused, keep the parameter, keep the
redaction, and say so in the PR.

**Size.** ~15 lines, 1 file, 1 h + the check. pipeline-configs: no change.

## SEC9. The reference graph's port: loopback check

**After.** The bind address checked on databox_dev (`ss -ltnp | grep
qlever`) and reported: if `qlever-server` binds loopback only, close the
item with a line in `docs/refgraph.md` and no code. May share a PR with
SEC8.

**Files and symbols.** `storage/qlever/base.py`: `port`, `qleverfile_text`.
`storage/qlever/refgraph.py`. `cli/refgraph.py` (`check`).
`web/settings.LOOPBACK` (the same three names).

**Confirm first.** `grep -n "PORT  *=" lux_pipeline/storage/qlever/base.py`: the port and no host. `qlever start --help` and qlever-control's Qleverfile keys on databox_dev: is there a bind or host option?

**Steps.**
1. Tests (`tests/test_refgraph.py`): the check reports a warning for
   `refgraph_url` `http://0.0.0.0:7019` and `http://build.example:7019`,
   none for `127.0.0.1`, `localhost`, `[::1]`.
2. The warning in the refgraph check.
3. If a bind option exists: set it in `qleverfile_text` when the URL's host
   is loopback; pin the text in a test.

**Must stay identical.** The Qleverfile for the default URL, apart from an
added bind line.

**Docs.** `docs/refgraph.md`: the port must not be reachable from other
machines.

**Not verifiable locally.** All of the binary's behaviour.

**Size.** ~15 lines, 2 files, 1 h. pipeline-configs: no change.

## SEC10. `maxGrowth` and a per-tab diff for the Sheet

> Approved by Rob, 2026-12-25 (see `security.md` SEC10 for the decision and any amendment). State: approved; not implemented.

**After.** None.

**Files and symbols.** `artifacts/cache.py`: `ArtifactCache.publish`,
`DEFAULT_MAX_SHRINK`, `ShrinkError`. `config_schema.py`: `ENTRY_KEYS`
(`:189`), the `maxShrink` descriptions (`:608, 719, 733`).
`artifacts/sheets.py`: `SheetArtifact.generate`.

**Confirm first.** `grep -rn "maxGrowth" lux_pipeline ../pipeline-configs`: no hit. `grep -n "maxShrink" lux_pipeline/artifacts/cache.py lux_pipeline/config_schema.py`: the places `maxGrowth` mirrors.

**Steps.**
1. Tests (`tests/test_artifact_sheets.py`, beside
   `test_a_sheet_that_shrank_is_refused_without_force`): with `maxGrowth:
   0.5`, 100 rows to 151 raises `GrowthError` and `--force` publishes; 150
   passes; with no `maxGrowth`, 100 to 10,000 passes; a first publish
   passes. The per-tab log line and the `made_from` counts for a sheet with
   2 rows added and 1 removed.
2. `publish`: the growth rule beside the shrink rule, same shape, same
   `force`. `GrowthError(ArtifactError)`.
3. `config_schema.py`: the key, optional, default none.
4. `SheetArtifact.generate`: the diff against the published rows (set
   difference of normalised rows; one read of the published file).
5. Companion PR in pipeline-configs: `maxGrowth` on the Sheet's artifact
   records with Rob's value; `lux config check`.

**Must stay identical.** With no `maxGrowth` set, every publish as today
(the existing artifact tests unchanged). What a row does once published.

**Docs.** `docs/artifacts.md` (the guard, `--force`); `docs/modules.md`
artifacts.

**Not verifiable locally.** On databox_dev: `lux artifact --read` over the
live Sheet shows the per-tab counts; the row counts of the last published
files, to choose the value.

**Size.** ~55 lines, 3 files, 3 h + the companion PR.

## SEC11. A confidence floor and canonical check for AI links

> Approved by Rob, 2026-12-25 (see `security.md` SEC11: minConfidence 0.75). State: approved; not implemented.

**After.** SEC10 merged (for `maxGrowth` on `ai_links`); the rest is
independent.

**Files and symbols.** `artifacts/ai.py`: `AiResults.problem`,
`at_confidence`, `left_out`. `artifacts/ai_links.py`. pipeline-configs
`subs/artifacts_cache/ai_links.json` (`minConfidence`, `maxGrowth`).

**Confirm first.** `grep -n "minConfidence" ../pipeline-configs/subs/artifacts_cache/ai_links.json`: `null`. `grep -n "left_out\|def problem" lux_pipeline/artifacts/ai.py`: where a row is left out at pull today and what `other` is checked for.

**Steps.**
1. Tests (the AI artifact tests: `grep -rln "ai_links\|AiResults" tests`):
   a `sameAs` row whose `other` is not a canonical URI of a configured
   namespace is in `left_out` at pull with a reason; a canonical one is
   kept; `minConfidence: 0.8` drops a 0.7 row and keeps one with no
   confidence (the existing rule).
2. `AiResults.problem`: the canonical check for a processor that asks for
   it.
3. Companion PR in pipeline-configs: `minConfidence` and `maxGrowth` on
   `ai_links`, with Rob's values.

**Must stay identical.** With `minConfidence` null and every `other`
canonical: the same pairs (unit test over fixed rows).

**Docs.** `docs/ai-artifacts.md`: the floor, what is left out at pull.

**Not verifiable locally.** Against the local `chai` Postgres database (not
the RDS): how many current rows each candidate floor drops, and how many
`other` values are not canonical. Report both in the PR.

**Size.** ~20 lines, 2 files, 1.5 h + the companion PR.

## SEC12. The web token leaves URLs and argv

**After.** SEC7 merged; SEC36 merged if `--token-file` uses `check_private`
(else apply `EnvFile.problem`'s rule).

**Files and symbols.** `web/security.py`: `require_token`. `web/app.py`:
`login`, `remember_token`. `cli/serve.py`: `add_args` (`--token`),
`open_browser`, `run`. Any link built with `?token=` (`grep -rn "token="
lux_pipeline/web`).

**Confirm first.** `grep -rn 'query_params.get("token")' lux_pipeline/web`: `security.py` and `app.py`.

**Steps.**
1. Tests (`tests/test_web_security.py`): `GET /?token=<right>` is not
   signed in and sets no cookie; `GET /login?token=<right>&next=/runs` sets
   the cookie and redirects to `/runs` with no token in `Location`; the
   bearer header still works. (`tests/test_cli_serve.py`): `lux serve
   --token x` exits 2; `--token-file` with a 0644 file is refused.
2. `require_token`: header and cookie only. `remember_token` becomes the
   security-headers middleware, renamed.
3. `--token-file`; remove `--token`. `open_browser` opens the `/login` URL.
4. A `logging.Filter` on `uvicorn.access` replacing `token=[^&\s]+` with
   `token=***`, installed in `run`.

**Must stay identical.** The cookie's name and flags (`HttpOnly;
SameSite=Strict`).

**Docs.** `docs/web.md`, `docs/cli.md` (`lux serve`), `env.template` if it
mentions `--token`.

**Not verifiable locally.** Nothing beyond a manual sign-in over `ssh -L`.

**Size.** ~40 lines, 3 files, 2 h. pipeline-configs: no change.

## SEC13. A feed item's id is checked before it is a line

> Approved by Rob, 2026-12-25 (see `security.md` SEC13, as written). State: approved; not implemented.

**After.** None. May share a PR with SEC6.

**Files and symbols.** `process/base/harvester.py`:
`ASProtocol.process_items`, the phase-1 writer (`_list_path("all")`),
`_my_lines`. `config.CONTROL_CHARS`.

**Confirm first.** `grep -n 'fh.write(f"{r}\\t' lux_pipeline/process/base/harvester.py`: two hits, ids written raw. `grep -n "CONTROL_CHARS" lux_pipeline/process/base/harvester.py`: no hit.

**Steps.**
1. Tests (`tests/test_harvester_protocols.py`): a page with three items,
   one id holding `\n` and one `\t`: both skipped with a warning each, the
   list file has one line. (If decision 16's second part is yes: an id
   outside the namespace is skipped.)
2. `process_items`: the check, `logger.warning`, `continue`.

**Must stay identical.** The phase-1 list for a feed of ordinary ids
(existing tests unchanged).

**Docs.** `docs/modules.md`: harvester.

**Not verifiable locally.** For the namespace rule: on databox_dev, count
ids outside each unit's namespace in the current `all_<name>_uris.txt`
files. Any non-zero count: report, do not add the rule.

**Size.** ~10 lines, 1 file, 45 min. pipeline-configs: no change.

## SEC14. `WmFetcher` says who it is

> Approved by Rob, 2026-12-25: done inside DUP-3.2's PR 2, not as its own PR (see `security.md` SEC14 and `outstanding.md` DUP-3.2 step 7). State: approved; waits on DUP-3.2.

**After.** None.

**Files and symbols.** `sources/wikimedia/fetcher.py`: `WmFetcher.__init__`.
`process/base/downloader.USER_AGENT`. `docs/reviews/outstanding.md` DUP-3.2
(step 6, "Deliberate differences to keep").

**Confirm first.** `grep -rn "Mozilla" lux_pipeline`: one hit.

**Steps.**
1. Tests: `WmFetcher(config).session.headers["User-Agent"] == USER_AGENT`;
   in `tests/test_untrusted_input.py`, no line under `lux_pipeline/` sets a
   User-Agent beginning `Mozilla`.
2. The one line. Remove the note about `WmFetcher` from DUP-3.2's step 6
   (it already says this fetcher is not a difference to keep).

**Must stay identical.** Nothing a build reads (the fetcher is disabled).

**Docs.** `docs/reviews/outstanding.md` DUP-3.2, as above.

**Not verifiable locally.** On databox_dev: `lux refetch --source
wikimedia` for ten identifiers answers 200 and stores the same records as
the old agent did.

**Size.** 3 lines, 30 min. pipeline-configs: no change.

## SEC15. Secrets are not written to records or shown

> Approved by Rob, 2026-12-25 (see `security.md` SEC15, as written). State: approved; not implemented.

**After.** None.

**Files and symbols.** `cli/initialize.py`: `setup_database` (the
`cache_rec["password"] = ...` branch). `config_schema.py`: new
`SECRET_KEYS`. `config_store.py`: where a record is prepared for display.
`cli/config.py`: `show`. `web/api/config.py`: the record page's data and
the save path.

**Confirm first.** `grep -n '"password"\]' lux_pipeline/cli/initialize.py`: the record write. `grep -n '\*\*\*\|redact' lux_pipeline/cli/config.py lux_pipeline/web/api/config.py`: no hit.

**Steps.**
1. Tests (`tests/test_cli_config.py`): `config show` of a record with
   `password: "s3cret"` prints `***` and never `s3cret`, as text and as
   JSON. (`tests/test_web_config.py`): the record page and its JSON do not
   contain it; posting the shown record back (with `***`) leaves the stored
   value; posting a new value stores it. (`tests/test_cli_initialize.py`):
   an install with a password and no `.env` writes it to a new 0600 `.env`,
   and `caches.json` has no `password`.
2. `SECRET_KEYS` and one method on `ConfigStore` that redacts a record.
3. The CLI and the web use it; the save path restores a submitted `***`.
4. `initialize`: always the `.env`.

**Must stay identical.** What `Config` loads (redaction is display only);
`lux config diff` for a record with no secret.

**Docs.** `docs/web.md`, `docs/modules.md` (config store). `docs/install.md`
needs a sentence too: put it in the PR body, do not edit the file.

**Not verifiable locally.** Nothing.

**Size.** ~40 lines, 5 files, 2 h. pipeline-configs: no change.

## SEC16. `*Class` paths resolve inside `lux_pipeline` only

> Approved by Rob, 2026-12-25, with `extension_roots` (see `security.md` SEC16). Done in one PR with SEC17. State: approved; not implemented.

**After.** None. May share a PR with SEC17. Not open with SEC42.

**Files and symbols.** `process/utils/objects.py`: `_resolve`,
`resolve_object`, `importObject` and every other caller.

**Confirm first.**
- `grep -rhoE '"[A-Za-z]+Class": *"[^"]+"' ../pipeline-configs/subs ../pipeline-configs/system | sed -E 's/.*: *"//; s/"$//' | awk -F. '{print $1}' | sort | uniq -c`: only `lux_pipeline`, `process`, `sources`, `storage`, `artifacts` (34, 17, 83, 10 on 2026-12-25). Any other root: stop and report.
- `grep -rn "resolve_object\|_resolve(" lux_pipeline | grep -v "def "`: every caller. Note any that passes something other than a configuration value (a CLI extension command, say) and whether it must reach outside the package. If one must, stop and report.

**Steps.**
1. Tests: `resolve_object("json.JSONDecoder")` fails with "no module
   lux_pipeline.json" and `sys.modules` gains nothing;
   `resolve_object("process.base.fetcher.Fetcher")` and its
   `lux_pipeline.`-prefixed form both resolve to the same class.
2. `_resolve`: one candidate.
3. Tests that used a class outside the package as a stand-in patch
   `_resolve` or use a class inside it.

**Must stay identical.** Every live record resolves to the same class:
`LUX_BASEPATH=../pipeline-configs/system lux config check` clean before and
after.

**Docs.** `docs/modules.md`: `process/utils/objects`; `docs/codebase.md` if
it says a record may name any importable class.

**Not verifiable locally.** Nothing.

**Size.** ~10 lines + tests, 1 h. pipeline-configs: no change.

## SEC17. A configuration check does not import outside the package

> Approved by Rob, 2026-12-25: the `extension_roots` key, not "the test only" (see `security.md` SEC17). One PR with SEC16. State: approved; not implemented.

**After.** SEC16 decided. May share its PR.

**Files and symbols.** `config_checks.py`: `RecordCheck.class_problems`.
`web/api/config.py`: `class_state`, the validate and diff routes.
`config_schema.py` (only if `extension_roots` is chosen).

**Confirm first.** `grep -n "resolve_object" lux_pipeline/config_checks.py lux_pipeline/web/api/config.py`: the calls on request data.

**Steps.**
- If SEC16 is "package only": one test
  (`tests/test_web_config.py`): `POST /api/config/aat/validate` with
  `mapperClass: "antigravity.X"` leaves `sys.modules` unchanged and reports
  the class as not found. No code beyond SEC16's.
- If `extension_roots`: (1) the same test expecting "warning: not checked
  here"; a path under a listed root is imported and checked. (2) The key in
  `config_schema.py`, optional, default empty. (3) `class_problems` and
  `class_state` consult it; `_resolve` allows `lux_pipeline` and the listed
  roots. (4) No pipeline-configs value is needed (the default is empty);
  say so.

**Must stay identical.** The problems reported for every live record
(`lux config check` output before and after).

**Docs.** `docs/modules.md`: config checks; `docs/web.md` (validate has no
side effects).

**Not verifiable locally.** Nothing.

**Size.** 1 test; or ~30 lines, 3 files, 1-2 h with the key.

## SEC18. Fetch redirects stay on the host; a record has a size limit

> Approved by Rob, 2026-12-25, amended (see `security.md` SEC18): same registrable domain via SEC6's `site_of`, not same host; `MAX_RECORD_BYTES` 2 MiB; records only, never downloads. Confirm first also: the largest stored record per fetching source on databox_dev. State: approved; waits on DUP-3.2.

**After.** Inside DUP-3.2's PR: the `request()` and
`read_response()` hooks do not exist before it. Whoever implements DUP-3.2
copies these steps into that PR.

**Files and symbols.** DUP-3.2's `HttpClient`. `process/base/fetcher.py`:
`Fetcher.fetch`, `allow_redirects`. `sources/bnf/fetcher.py`: the
`resp.history[-1].url` block.

**Confirm first.** On databox_dev: for each source with a `fetch` template
in pipeline-configs, `curl -sIL` one identifier and list the hosts in the
redirect chain. A chain that leaves its host: stop and report (that source
needs `allowed_hosts`, decision 21).

**Steps.**
1. Tests (the client's tests, a stub session): a 302 to another host is not
   followed and the fetch fails with a logged reason; one to the same host
   is; a body over `MAX_RECORD_BYTES` (patch it small) is refused; BnF's
   second URL is refused when the redirect left the host.
2. `request()`: `allow_redirects=False` and a loop that follows same-host
   `Location`s up to a small count.
3. `read_response()`: stream and count up to `MAX_RECORD_BYTES`.

**Must stay identical.** What is stored for a record whose fetch stays on
its host (compare ten refetched records per source on databox_dev).

**Docs.** `docs/modules.md`: fetcher.

**Not verifiable locally.** The redirect chains; the refetch comparison.

**Size.** ~30 lines within DUP-3.2.

## SEC19. Every HTTP call has a timeout

> Approved by Rob, 2026-12-25 (see `security.md` SEC19): inside DUP-3.2, default read timeout 60 s. State: approved; waits on DUP-3.2.

**After.** Inside DUP-3.2's PR (or, by decision 22, the four sites
now).

**Files and symbols.** `sources/bnf/fetcher.py` (`requests.get(url)`),
`sources/dnb/fetcher.py` (`requests.get(newurl)`),
`sources/getty/fetcher.py` (`self.session.get(newurl)`),
`sources/oclc/fetcher.py` (`self.session.get(url, allow_redirects=False)`).
Not `process/utils/mapper_utils.get_wikidata_qid`: it has a caller
(`sources/fast/mapper.py`) and waits for the decision on fast.

**Confirm first.** `grep -rn "requests.get(\|session.get(\|session.post(\|requests.post(" lux_pipeline | grep -v "timeout="`: the sites with none. Compare with the list above; report any extra.

**Steps.**
1. Test (`tests/test_untrusted_input.py`): a source scan that fails when a
   `requests.get/post` or `session.get/post` call under `lux_pipeline/`
   (outside `sources/fast`, `old/`) has no `timeout=`; and, for DUP-3.2's
   client, that no call can pass `timeout=None`.
2. In DUP-3.2: the client's default (connect, read) pair. Or now: `timeout=`
   at the four sites, with `Fetcher.timeout`.

**Must stay identical.** What a successful fetch stores.

**Docs.** None beyond DUP-3.2's.

**Not verifiable locally.** Nothing.

**Size.** In DUP-3.2; or 5 lines, 4 files, 30 min.

## SEC20. The base `Fetcher` names itself and retries

> Approved by Rob, 2026-12-25 (see `security.md` SEC20): with SEC14, SEC18 and SEC19 in DUP-3.2's fetcher PR. State: approved; waits on DUP-3.2.

**After.** Inside DUP-3.2's PR.

**Files and symbols.** `process/base/fetcher.py`: `Fetcher.__init__`
(`headers`, `timeout`, `session`), `fetch` (the non-JSON branch).
`process/base/downloader.USER_AGENT`. `process/network/wikidata.py`:
`WikidataApi` (the retry loop to share).

**Confirm first.** `grep -n "User-Agent\|USER_AGENT" lux_pipeline/process/base/fetcher.py`: no hit. On databox_dev, per source: `select count(*) from <datacache> where data ? 'ct' and data ? 'value'` (rows stored from a non-JSON answer). Report the counts before deciding the non-JSON rule (decision 23).

**Steps.**
1. Tests (the client's tests): the session's `User-Agent` is `USER_AGENT`
   unless `fetch_headers` sets one; the timeout is a pair; a 503 then a 200
   returns the 200 after one retry; a `Retry-After` above `MAX_WAIT` waits
   `MAX_WAIT` (stub `time.sleep`). If the non-JSON rule is approved: an
   HTML body is a failed fetch, not a record.
2. The client's defaults and `ask()`.

**Must stay identical.** What a JSON answer stores.

**Docs.** `docs/modules.md`: fetcher.

**Not verifiable locally.** The counts; a refetch of ten records per source.

**Size.** ~25 lines within DUP-3.2.

## SEC21. A `--file` Wikidata send is checked against the latest plan

> Approved by Rob, 2026-12-25 (see `security.md` SEC21). State: approved; not implemented.

**After.** SEC1 and SEC3 merged. May share SEC1's PR if approved together.

**Files and symbols.** `sources/wikidata/uploader.py`:
`LuxIdUploader.uploads_from`, `latest`, `plan_files`, `SUMMARY`; the
summary's `machine` field as `LuxIdPlanner` writes it.

**Confirm first.** `grep -n '"machine"' lux_pipeline/sources/wikidata/uploader.py`: where the planner writes it into `plan.json` and the pointer. If the summary has no `machine`, stop and report. Read what `latest()` returns when no plan has ever been published.

**Steps.**
1. Tests (`tests/test_wikidata_ids.py`): `--file` with a summary whose
   `machine` differs from the latest pointer's is refused, naming both; the
   same machine proceeds; no latest plan: refused with "no plan has been
   published to compare with" (or allowed, if Rob says so in decision 24).
2. The comparison in `uploads_from`.

**Must stay identical.** A send of the fetched latest plan (no `--file`).

**Docs.** `docs/wikidata-ids.md`.

**Not verifiable locally.** A real send.

**Size.** ~15 lines, 1 file, 1 h. pipeline-configs: no change.

## SEC22. `Retry-After` has a ceiling

> Approved by Rob, 2026-12-25 (see `security.md` SEC22). State: approved; not implemented.

**After.** None.

**Files and symbols.** `process/network/wikidata.py`: `WikidataApi` (the
request loop's `wait = max(wait, int(asked))`; the lag wait's `wait =
max(int(asked), 1)`), `LAG_WAIT`.

**Confirm first.** `grep -n "int(asked)" lux_pipeline/process/network/wikidata.py`: two hits, no `min(`.

**Steps.**
1. Tests (`tests/test_wikidata_transfer.py`, `time.sleep` stubbed): a
   response with `Retry-After: 99999999` sleeps `MAX_WAIT`; a lagged answer
   asking for 99999999 the same; ordinary values are unchanged.
2. `MAX_WAIT = 3600`; `min()` at both sites.

**Must stay identical.** Waits below the ceiling.

**Docs.** `docs/wikidata-ids.md` if it gives the waits.

**Not verifiable locally.** Nothing.

**Size.** ~8 lines, 1 file, 30 min. pipeline-configs: no change.

## SEC23. `BotEdits` reads only Wikidata's API

> Approved by Rob, 2026-12-25 (see `security.md` SEC23). State: approved; not implemented.

**After.** None.

**Files and symbols.** `artifacts/wikidata.py`: `BotEdits.optional_keys`,
`BotEdits.record_problems`, `API`.

**Confirm first.** `grep -rn '"api"' ../pipeline-configs/subs/artifacts_cache`: no record sets it.

**Steps.**
1. Tests (`tests/test_wikidata_edits.py`): `api: "http://www.wikidata.org/w/api.php"`
   and `"https://evil.example/w/api.php"` are record problems;
   `https://www.wikidata.org/...` and `https://test.wikidata.org/...` are
   not; no `api`: no problem.
2. The check in `record_problems` (`urlsplit`; scheme `https`; host
   `wikidata.org` or ending `.wikidata.org`).

**Must stay identical.** The artifact made with the default `api`.

**Docs.** `docs/artifacts.md` if it lists the key.

**Not verifiable locally.** Nothing.

**Size.** ~8 lines, 1 file, 30 min. pipeline-configs: no change.

## SEC24. `lux upload --dry-run` for Wikidata edits

> Approved by Rob, 2026-12-25 (see `security.md` SEC24). State: approved; not implemented.

**After.** SEC1 merged. Only if decision 27 is yes.

**Files and symbols.** `cli/upload.py`: `add_args`, `list_lines`, the
handler. `process/network/wikidata.py`: `WikidataTransfer` (`decide`, the
send loop). `process/tasks/upload_task.py`. `progress.py` (the run
directory's paths).

**Confirm first.** `grep -n "dry" lux_pipeline/cli/upload.py lux_pipeline/process/network/wikidata.py`: no dry run. Read how the send loop calls `decide` and where it posts, so the dry run takes the same path up to the post.

**Steps.**
1. Tests (`tests/test_wikidata_transfer.py`, a stub API): with dry run, the
   loop reads each item, calls `decide`, writes `item, action, old, new,
   decision` rows to a file in the run directory, and the stub records no
   edit and no login for writing.
2. `--dry-run` on `lux upload` (refused for upload types that do not
   support it); `WikidataTransfer` takes a flag; the file's path comes from
   `progress.py`.

**Must stay identical.** A real send (existing tests unchanged).

**Docs.** `docs/cli.md` (`lux upload`), `docs/wikidata-ids.md`.

**Not verifiable locally.** A dry run against live Wikidata, on the sending
VM.

**Size.** ~40 lines, 3 files, 2 h. pipeline-configs: no change.

## SEC25. `FileUploader.directory()` checks its path

> Approved by Rob, 2026-12-25 (see `security.md` SEC25). State: approved; waits on SEC2.

**After.** SEC2 merged (it adds `Transfer.path_problem`). May share its PR.

**Files and symbols.** `process/base/uploader.py`:
`FileUploader.record_problems`, `FileUploader.directory`, `DIRECTORIES`.

**Confirm first.** `grep -n '".." in path.split' lux_pipeline/process/base/uploader.py`: one hit, in `record_problems` only.

**Steps.**
1. Tests (`tests/test_uploads.py`): `FileUploader.directory()` raises for
   `path: "../x"` and `"/abs"` on a record that never went through
   `record_problems`; `record_problems` still reports both.
2. `record_problems` uses `path_problem` for its rule (its message may
   change: update the test that pins it); `directory()` calls it and raises
   `ValueError`.

**Must stay identical.** What `FileUploader` sends for every live upload
record (`tests/test_uploads.py`, `test_s3_upload.py`).

**Docs.** `docs/modules.md`: uploaders.

**Not verifiable locally.** Nothing.

**Size.** ~8 lines, 1 file, 30 min. pipeline-configs: no change.

## SEC26. The web token is not handed to runs

**After.** None. May share a PR with SEC4.

**Files and symbols.** `web/runner.py`: `Runner.env`, `Runner.dry_run`.
`cli/_background.py`: `child_env`. `cli/serve.py`: `LUX_WEB_SETTINGS`.

**Confirm first.** `grep -n "dict(os.environ)" lux_pipeline/web/runner.py lux_pipeline/cli/_background.py`: three hits, nothing popped but `PARENT_RUN_ENV`/`RUN_EXTRA_ENV`.

**Steps.**
1. Tests (`tests/test_web_runner.py`, with both variables set by
   `monkeypatch`): the dict `Runner.env` returns, the env `dry_run` passes
   (stub `subprocess.run`), and `child_env` have neither.
2. Pop both in the three places (one small helper in `web/runner.py` is not
   reachable from `cli/_background.py` without an import of `web`: put the
   tuple of names in `progress.py` beside `RUN_EXTRA_ENV`).

**Must stay identical.** Every other variable a run inherits.

**Docs.** `docs/web.md` ("Limits": the token is not passed to runs).

**Not verifiable locally.** Under `--reload`, that the reloader's own child
still gets `LUX_WEB_SETTINGS` (it is uvicorn's child, not a run): start
`lux serve --reload` once.

**Size.** ~8 lines, 3 files, 30 min. pipeline-configs: no change.

## SEC27. A local override's key is checked

> Approved by Rob, 2026-12-25, high priority (see `security.md` SEC27). State: approved; not implemented.

**After.** None.

**Files and symbols.** `config_store.py`: `ConfigStore.change_local`,
`KEY_RE`, `keys_of_type`. `config.py`: `LocalOverrides.write`, `path`,
`TYPE_PATCH_PREFIX`. `config_schema.RECORD_TYPES`.

**Confirm first.** In a `tmp_path` installation from
`tests/webui_fixtures.py`: `change_local("@../../x", {"k": "v"})` returns a
path outside the override directory.

**Steps.**
1. Tests (`tests/test_config_store.py`): `change_local("@../x", ...)`,
   `("@nosuchtype", ...)`, `("../x", ...)` raise `ConfigError`; no file
   appears outside the override directory; a real `@<type>` still works.
   `LocalOverrides.write("a/b", {...})` raises.
2. The two checks.

**Must stay identical.** Every existing `change_local` test.

**Docs.** `docs/modules.md`: config store, if it describes `@type`.

**Not verifiable locally.** Nothing.

**Size.** ~8 lines, 2 files, 30 min. pipeline-configs: no change.

## SEC28. The health stream has a limit and notices a closed client

**After.** Inside DUP-3.8's web streaming helper
(`AppState.stream(name, iterator)`). By decision 31 it may be done for
`health_events` alone, now.

**Files and symbols.** `web/api/health.py`: `health_events`, `get_events`.
`web/api/runs.py`: `STREAM_LIMIT`, `_streams`, the `is_disconnected` check.
`web/api/counts.py`: `count_events`; `web/api/maintenance.py`:
`bloat_events`.

**Confirm first.** `grep -n "is_disconnected\|STREAM_LIMIT" lux_pipeline/web/api/*.py`: only `runs.py`.

**Steps.**
1. Tests (`tests/test_web_security.py` or the health tests): with the limit
   patched to 1, a second health stream is refused (429 or the runs
   stream's answer); a stream whose request reports disconnected ends at
   the next tick while `running` is still true.
2. In DUP-3.8: the helper owns the counter and the check, and the four routes
   use it. Alone: pass `request` into `health_events`, share `_streams`.

**Must stay identical.** The events a connected client receives.

**Docs.** `docs/web.md` (stream limits), `docs/modules.md` web.

**Not verifiable locally.** Nothing.

**Size.** ~10 lines alone; ~30 lines, 5 files within DUP-3.8.

## SEC29. Cancel checks the pid is the run

**After.** SEC4 merged (same file).

**Files and symbols.** `progress.py`: `pid_alive`; new
`Run.pid_is_this_run`. `web/runner.py`: `Runner.cancellable`, `cancel`,
`adopt`, `reap_one`. `cli/_handler.lux_argv` (what a run's command line
holds).

**Confirm first.** `grep -n "pid_alive" lux_pipeline/web/runner.py lux_pipeline/progress.py`: the only liveness check. Start any run with `--prefix` and read `/proc/<pid>/cmdline` (or `ps -o command= -p <pid>`): confirm it holds `lux_pipeline.cli._entry` and the prefix.

**Steps.**
1. Tests (`tests/test_web_runner.py`): a record whose pid is the test
   process's own (alive, not a lux run) is not cancellable and not adopted;
   with the command-line reader stubbed to return `... -m
   lux_pipeline.cli._entry build --prefix <p>` it is; a reader that raises
   gives False.
2. `Run.pid_is_this_run(pid)`: `/proc/<pid>/cmdline` when it exists, else
   `ps -o command= -p <pid>` (a list argv, short timeout); False on any
   error.
3. `cancellable` and `adopt` use it.

**Must stay identical.** Cancel and adopt for a real run (existing tests).

**Docs.** `docs/web.md` (cancel), `docs/modules.md` web runner.

**Not verifiable locally.** On databox_dev (Linux `/proc`): start a run
from the web, restart `lux serve`, cancel the adopted run.

**Size.** ~25 lines, 2 files, 1 h. pipeline-configs: no change.

## SEC30. The build page follows a step through `full_prefix`

**After.** Not while STRUCT-F2 (`RunView`) has a PR open on
`web/api/runs.py`.

**Files and symbols.** `web/api/runs.py`: `run_events`, `full_prefix`,
`link`. `web/security.py`: `under`.

**Confirm first.** `grep -n 'get("prefix")' lux_pipeline/web/api/runs.py`: the step prefix used as written in `run_events`. `grep -n "commonpath\|realpath" lux_pipeline/web/api/runs.py lux_pipeline/web/security.py`: the two different rules.

**Steps.**
1. Tests (`tests/test_web_runs.py`): a build record whose current step's
   prefix is outside `log_dir` streams `phase` with `run.rel` None and no
   lines from it; a step prefix that is a symlink inside `log_dir` pointing
   out is refused by the runs routes as by the timing routes; an ordinary
   nested step still streams.
2. `run_events` resolves the step through `full_prefix`.
3. `full_prefix` uses `security.under`.

**Must stay identical.** The stream for an ordinary build
(`tests/test_web_runs.py` unchanged).

**Docs.** `docs/modules.md` web runs.

**Not verifiable locally.** If `log_dir` itself is a symlink on a build
server (`ls -ld` it), `realpath` must be applied to both sides: check on
databox_dev that the runs page still lists runs.

**Size.** ~8 lines, 1 file, 45 min. pipeline-configs: no change.

## SEC31. `ArtifactCache` closed on two web paths

**After.** None.

**Files and symbols.** `web/api/artifacts.py`: `known`, `artifact_cache`.
`web/routers/artifacts.py`: `make` (and `check`, if it has the same shape).
`artifacts/cache.py`: `ArtifactCache.close`.

**Confirm first.** `grep -n "artifact_cache(" -A6 lux_pipeline/web/api/artifacts.py lux_pipeline/web/routers/artifacts.py`: the sites with no `finally`/`close()`.

**Steps.**
1. Tests (`tests/test_web_artifacts.py`): with `artifact_cache` patched to
   return a spy, `POST /artifacts/<name>/make` and `/check` call `close()`
   once each, also when the name is unknown (404).
2. `try/finally cache.close()` at each site.

**Must stay identical.** The routes' answers.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** ~6 lines, 2 files, 20 min. pipeline-configs: no change.

## SEC32. `CREATE DATABASE` composed with `sql.Identifier`

> Approved by Rob, 2026-12-25, high priority (see `security.md` SEC32). `CREATE DATABASE` is now at `storage/postgres/server.py:120` (CLI-1, #702). State: approved; not implemented.

**After.** None.

**Files and symbols.** `cli/_services.py`: the function holding `CREATE
DATABASE`. `cli/initialize.py`: `setup_database`, the `--dbname` prompt.
`storage/postgres/base.py`: `_drop_indexes`, `_recreate_indexes`.
`config_schema.StoreName.problem`.

**Confirm first.** `grep -rn "CREATE DATABASE" lux_pipeline`: one hit, an f-string. `grep -n "def _drop_indexes\|def _recreate_indexes" -A8 lux_pipeline/storage/postgres/base.py`: how index names are interpolated.

**Steps.**
1. Tests (`tests/test_cli_initialize.py`, a stub connection): the cursor
   receives a `psycopg2.sql.Composed` whose rendered text for `lux_test` is
   `CREATE DATABASE "lux_test"`; `a"b` and `a b` are refused by
   `StoreName.problem` before any connection. (`tests/test_postgres_storage.py`):
   the index statements for a name with a `"` are composed, not spliced.
2. The composition in the three places; the validation in `initialize`.

**Must stay identical.** The SQL text for ordinary names.

**Docs.** None.

**Not verifiable locally.** `lux initialize` against a real Postgres: on
this Mac's Postgres.app with a throwaway database name (never the
instance's).

**Size.** ~10 lines, 3 files, 45 min. pipeline-configs: no change.

## SEC33. `pg-tune --idmap-table` validated

> Approved by Rob, 2026-12-25 (see `security.md` SEC33). State: approved; not implemented.

**After.** None. May share a PR with SEC35.

**Files and symbols.** `cli/pg_tune.py`: `CommandHandler` (where
`args.idmap_table` is passed to `Tuning.measure`).
`config_schema.StoreName.problem`.

**Confirm first.** `grep -n "idmap_table" lux_pipeline/cli/pg_tune.py`: used with no check.

**Steps.**
1. Tests (`tests/test_pg_tune.py`): `--idmap-table 'x; drop table y'` exits
   non-zero with the `StoreName` message and prints no SQL; `--idmap-table
   idmap_sam` works as now.
2. The check, before `Tuning.measure`.

**Must stay identical.** The report for a valid name.

**Docs.** `docs/cli.md` (`lux pg-tune`) if it describes the option.

**Not verifiable locally.** Nothing.

**Size.** 5 lines, 1 file, 20 min. pipeline-configs: no change.

## SEC34. The caches' key column is allow-listed

> Approved by Rob, 2026-12-25, high priority (see `security.md` SEC34): before DUP-3.12; re-find the sites by `_key_type`. State: approved; not implemented.

**After.** Not while DUP-3.12 has a PR open on
`storage/cache/postgres.py`.

**Files and symbols.** `storage/cache/postgres.py`: `PooledCache` and every
method taking `_key_type`.

**Confirm first.** `grep -n "{_key_type}" lux_pipeline/storage/cache/postgres.py | wc -l`: eleven (the report's count). `grep -rn "_key_type=" lux_pipeline | grep -v "'identifier'\|\"identifier\"\|'yuid'\|\"yuid\""`: no caller passes anything else. If one does, stop and report.

**Steps.**
1. Tests (`tests/test_postgres_storage.py`, the stubbed connection): for
   each public method that takes `_key_type`, `"identifier"` and `"yuid"`
   build the same SQL text as before (capture on main first and pin), and
   `"x"` raises `ValueError` before any statement is built.
2. `KEY_COLUMNS` and `_key_column(value)`; call it at each site.

**Must stay identical.** Every statement's text for the two real columns
(the pinned captures).

**Docs.** `docs/modules.md`: `storage/cache`.

**Not verifiable locally.** Nothing: no live Postgres needed.

**Size.** ~20 lines, 1 file, 1 h. pipeline-configs: no change.

## SEC35. `pg-tune`'s printed psql lines quote the database

> Approved by Rob, 2026-12-25 (see `security.md` SEC35); one PR with SEC32 and SEC33. State: approved; not implemented.

**After.** None. May share a PR with SEC33.

**Files and symbols.** `storage/postgres/pg_tune.py`: the inner `run(database,
path)` and `show(database, sql)` that build the printed lines.

**Confirm first.** `grep -n '\-d {database}' lux_pipeline/storage/postgres/pg_tune.py`: four hits, none quoted.

**Steps.**
1. Tests (`tests/test_pg_tune.py`): with a database named `my db`, each
   printed line has `-d 'my db'`; with `lux`, the lines are byte-identical
   to today's.
2. `shlex.quote(database)` in both functions.

**Must stay identical.** The printed lines for an ordinary name.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 4 lines, 1 file, 15 min. pipeline-configs: no change.

## SEC36. Google credential files must be private

> Approved by Rob, 2026-12-25 (see `security.md` SEC36): refuse; drop the `data_dir` fallbacks after checking both build servers. State: approved; not implemented.

**After.** `ls -l ~/.lux/ $LUX_GOOGLE_SERVICE_ACCOUNT` and
`ls <data_dir>/{token.json,credentials.json,google_sheet_id.txt}` on both
build servers, reported to Rob.

**Files and symbols.** `process/utils/io.py`: `write_private`; new
`check_private`. `process/sheets.py`: `oauth_paths`, `service_account`, the
sheet-id lookup (`google_sheet_id.txt`), `lux_home_file`.
`process/network/wikidata.py`: the credentials' mode check.

**Confirm first.** `grep -rn "st_mode" lux_pipeline/process/sheets.py lux_pipeline/process/network/wikidata.py`: a warning in one, a refusal in the other. `grep -n "data_dir\|google_sheet_id" lux_pipeline/process/sheets.py`: the fallbacks.

**Steps.**
1. Tests (the sheets client's tests: `grep -rln "process.sheets\|process import sheets" tests`):
   a 0644 key, client file or token raises with the `chmod 600` to run;
   0600 passes; a `data_dir/token.json` alone gives "no valid Google
   token"; a `data_dir/google_sheet_id.txt` alone gives no sheet id. The
   Wikidata credential tests pass with the shared function.
2. `check_private(path)` (raises `RuntimeError`; group or other bits set);
   both clients call it.
3. Remove the `data_dir` and `google_sheet_id.txt` fallbacks, their
   warnings and their docstring lines.

**Must stay identical.** What is read from the Sheet.

**Docs.** Wherever the Sheet's credentials are described
(`docs/artifacts.md`); `env.template`; `docs/data-files.md` (the files no
longer read).

**Not verifiable locally.** `lux artifact --read` for the Sheet on
databox_dev once its files are in `~/.lux` and 0600.

**Size.** ~35 lines, 3 files, 1-2 h. pipeline-configs: no change.

## SEC37. A readable `.env` holding a secret is reported

> Approved by Rob, 2026-12-25 (see `security.md` SEC37): warn now, refuse after the build-server check. State: approved; not implemented.

**After.** None.

**Files and symbols.** `environment.py`: `EnvFile.problem`, the method that
reads the file's keys, and its callers (where a logger is available; the
`.env` is read before logging is set up in some paths: find where a
warning can be shown once).

**Confirm first.** `grep -n "0o022\|0o044\|0o077" lux_pipeline/environment.py`: only the write test.

**Steps.**
1. Tests (`tests/test_env_settings.py`): a 0644 `.env` with
   `LUX_PG_PASSWORD` gives one warning naming the file and `chmod 600`; the
   same file 0600 gives none; a 0644 file with no key ending `PASSWORD`,
   `TOKEN` or `DSN` gives none; `problem()` still returns None for it (it
   is read).
2. `EnvFile.warning()` beside `problem()`; the caller that reports
   `problem()` logs it once per process.

**Must stay identical.** Which files are read and refused.

**Docs.** `env.template` (a line: keep this file 0600).

**Not verifiable locally.** Nothing.

**Size.** ~12 lines, 1-2 files, 45 min. pipeline-configs: no change.

## SEC38. No bare `except:` around network and record handling

> Approved by Rob, 2026-12-25, high priority (see `security.md` SEC38): collector and harvester now (after #706), fetchers in DUP-3.2. State: approved; not implemented.

**After.** None. May share a PR with SEC43a (`collector.py`). The fetcher
sites change inside DUP-3.2, not here.

**Files and symbols.** `process/collector.py` (six sites),
`process/base/harvester.py` (one, near `:146`). In DUP-3.2:
`process/base/fetcher.py`, `sources/bnf/fetcher.py`,
`sources/dnb/fetcher.py`, `sources/oclc/fetcher.py`.

**Confirm first.** `grep -n "except:" lux_pipeline/process/collector.py lux_pipeline/process/base/harvester.py`: seven hits. Confirm none is inside a `with timer.stage(...)` block or a `process/phases/` loop.

**Steps.**
1. Test (`tests/test_untrusted_input.py`): no line matching `^\s*except:\s*$`
   in `process/collector.py` and `process/base/harvester.py` (extended to
   the fetcher files by DUP-3.2's PR).
2. `except:` to `except Exception:` at the seven sites. Nothing else on
   those lines or in their bodies.

**Must stay identical.** Everything but the handling of
`KeyboardInterrupt`, `SystemExit` and `GeneratorExit`. For the collector:
reconcile assertion files compared as in SEC43a.

**Docs.** None.

**Not verifiable locally.** The reconcile comparison (shared with SEC43a if
in one PR).

**Size.** 7 lines, 2 files, 30 min. pipeline-configs: no change.

## SEC39. A download has a byte limit

> Not approved by Rob, 2026-12-25 (see `security.md` SEC39). Do not implement. State: not approved.

**After.** None. The per-entry key only if decision 42 asks for it.

**Files and symbols.** `process/network/http.py`: `HttpTransfer` (the
streaming loop with `written`, `unpack`, `fh.tell()`; `download_split` and
its `fh.truncate(size)`). `process/base/downloader.py`. `config_schema.py`
(only with the key).

**Confirm first.** `grep -n "MAX_BYTES\|max_bytes" -r lux_pipeline`: no hit. On databox_dev: `du -sh` of the largest file under `dumps_dir` and its decompressed size, to set the default above every real dump (report the figures; the constant comes from them).

**Steps.**
1. Tests (the `HttpTransfer` tests: `grep -rln HttpTransfer tests`, a stub
   response): with `MAX_BYTES` patched to 10, a 20-byte stream raises and
   leaves neither the file nor the `.part`; a `gz` stream that inflates
   past the limit raises on `fh.tell()`; `download_split` refuses a
   `Content-Range` size over the limit before `truncate`.
2. `HttpTransfer.MAX_BYTES`; the checks in the loop and in
   `download_split`.
3. With the key: `max_bytes` on an `input_files`/download entry, in
   `config_schema.py`, overriding the default; no pipeline-configs value
   needed (say so).

**Must stay identical.** A download under the limit: bytes, checksum, the
final name.

**Docs.** `docs/modules.md`: `process/network`.

**Not verifiable locally.** The real sizes.

**Size.** ~20 lines, 1-2 files, 1 h.

## SEC48. A download checks free space before it starts

> Approved by Rob, 2026-12-25 (see `security.md` SEC48), in place of
> SEC39. State: approved; not implemented.

**After.** DUP-3.2 (both change `HttpTransfer.download`).

**Files and symbols.** `process/backup.py`: `BackupDirectory.check_space`.
`process/network/base.py`: `Transfer`. `process/network/http.py`:
`HttpTransfer.download`, `byte_ranges`. `process/network/s3.py` (the fetch
total), `process/network/rsync.py` (the dry-run total).

**Steps.**
1. Tests: each transfer, with `shutil.disk_usage` patched small, raises
   before creating the part file; a resumed part reduces what is needed; a
   download with no size goes ahead; backups still refuse as before.
2. The shared helper (one; `check_space` calls it).
3. The three call sites.

**Must stay identical.** Every download that fits; backups' refusal and
message.

**Docs.** `docs/modules.md`: `process/network/`, `process/backup.py`.

**Size.** ~40 lines plus tests.

## SEC40. rsync: `--` before the source; `options` retired

> Approved by Rob, 2026-12-25 (see `security.md` SEC40): `--`, and `options` retired. State: approved; not implemented.

**After.** None.

**Files and symbols.** `process/network/rsync.py`: `RsyncTransfer.command`.
`config_schema.py`: the rsync entry's keys (`"options, delete, type"`).

**Confirm first.** `grep -rn '"options"' ../pipeline-configs/subs ../pipeline-configs/system`: no hit. `grep -n "options" lux_pipeline/process/network/rsync.py`: the pass-through.

**Steps.**
1. Tests (`tests/test_rsync_downloader.py`): the argv for a spec whose
   source is `-e sh` has `--` immediately before it; a spec with `options`
   is a config problem ("options is not a key of an rsync entry"); the argv
   for the live shape (`source`, `path`, `include`) is today's plus `--`.
2. `--`; remove `options` from the command and the schema.
3. Run the dry-run path once with macOS's openrsync and once with rsync 3
   (databox_dev): both accept `--` there.

**Must stay identical.** The argv for the live `wikimedia` record apart
from the added `--`.

**Docs.** `docs/modules.md` rsync; wherever the rsync keys are listed.

**Not verifiable locally.** rsync 3 on databox_dev; `rsync --version`
against the 2025-01 CVEs on both servers (reported, not coded).

**Size.** ~8 lines, 2 files, 45 min. pipeline-configs: no change.

## SEC41. `git clone --`

> Approved by Rob, 2026-12-25 (see `security.md` SEC41). State: approved; not implemented.

**After.** None.

**Files and symbols.** `cli/initialize.py`: `clone`.

**Confirm first.** `grep -n '"git", "clone"' lux_pipeline/cli/initialize.py`: no `--`.

**Steps.**
1. Tests (`tests/test_cli_initialize.py`, `subprocess.run` stubbed): the
   argv is `["git", "clone", "--", url, target]`, also for a `url` of
   `--upload-pack=x`.
2. The one element.

**Must stay identical.** A clone of the default repository.

**Docs.** None.

**Not verifiable locally.** Nothing (`lux initialize` into a `tmp` root
clones for real, once, by hand).

**Size.** 1 line, 15 min. pipeline-configs: no change.

## SEC42. Fetch templates over https

> Approved by Rob, 2026-12-25 (see `security.md` SEC42). **Confirm first:** each of the five `http://` templates upgrades to https on its host and the https URL serves the same record; report any that does not. State: approved; not implemented.

**After.** Not open together with SEC16/SEC17 (`config_checks.py`).

**Files and symbols.** pipeline-configs `subs/sources_cache/lcsh.json`,
`lcnaf.json`, `lcdgt.json`, `orcid.json`, `wikipedia.json` (`fetch`).
`config_checks.py`: `RecordCheck`. `config_schema.py`: the `url`-kind keys
that are fetched (`fetch`, `remoteDumpFile`, an `input_files` entry's URL),
not `namespace`, `internal_uri` or `matches`.

**Confirm first.** `grep -rn '"fetch": "http://' ../pipeline-configs/subs/sources_cache`: five hits. `grep -rn "http://" ../pipeline-configs/subs --include=*.json | grep -i "url\|remoteDumpFile"`: any download over http, to go in the same pipeline-configs PR.

**Steps.**
1. Tests (where `RecordCheck` is tested: `grep -rln RecordCheck tests`): a
   source with `fetch: "http://x/{identifier}"` gets `warning: fetch is
   plain http`; `https://` none; a `namespace` of `http://` none.
2. The warning.
3. pipeline-configs PR: the five values; `lux config check` clean.
4. Read the five sources' fetchers for a place that compares or rewrites
   the scheme (`grep -rn "http://" lux_pipeline/sources/lc
   lux_pipeline/sources/orcid lux_pipeline/sources/wikimedia`); report it.

**Must stay identical.** Builds (they do not fetch); identifiers and
namespaces.

**Docs.** None here; the pipeline-configs PR body.

**Not verifiable locally.** On databox_dev: `lux refetch` of three records
per changed source returns the same records over https.

**Size.** ~12 lines + 5 config values, 1 h.

## SEC43a. The collector's `done` is a set

> Approved by Rob, 2026-12-25 (see `security.md` SEC43): in one PR with SEC38's collector sites. State: approved; not implemented.

**After.** None. May share a PR with SEC38.

**Files and symbols.** `process/collector.py`: `Collector.collect` (`done`).

**Confirm first.** `grep -n "\bdone\b" lux_pipeline/process/collector.py`: `done` is only appended to and tested with `in` (never indexed, iterated, returned or compared). If it is iterated or returned anywhere, order matters: stop and report. Confirm `collect` is not inside a `with timer.stage(...)` block.

**Steps.**
1. Tests (new `tests/test_collector.py`; none exists): a fixed record with
   a chain of equivalents through stub acquirers; record the sequence of
   acquire calls and the result on main, pin them, and assert the same
   after.
2. `done = set()`, `.add`.

**Must stay identical.** A **move**. Reconcile assertion files: `lux
reconcile --source ycba --no-finish` on databox_dev with and without the
change, compared against the known run-to-run spread (~30 lines in 166k,
PR #699), not byte identity.

**Docs.** None.

**Not verifiable locally.** The reconcile comparison.

**Size.** 3 lines + a test file, 1 h + the comparison. pipeline-configs: no
change.

## SEC43b. The collector's crawl has a limit

> Approved by Rob, 2026-12-25 (see `security.md` SEC43): the databox_dev measurement first; the `MAX_EQUIVALENTS` value goes to Rob before it is set. State: approved; not implemented.

**After.** SEC43a merged; the measurement; decision 46's value.

**Files and symbols.** `process/collector.py`: `Collector.collect`.
`log.py`: `event`.

**Confirm first.** As SEC43a.

**Steps.**
1. Measurement (a throwaway patch on databox_dev, not merged, unless Rob
   wants it kept as an event): per `collect` call, how many URIs enter
   `done`; the depth (hops from the record) at which each was queued, for
   IS13; and the number of `acquire` calls for a URI already refused in
   that call, for BUG53. Report the maximum, the 99.99th percentile and the ten largest
   with their record ids, over one full reconcile.
2. Tests (`tests/test_collector.py`): with the limit patched to 5, a record
   with 20 equivalents stops at 5 and raises one `collect` event with
   `failure="too_many_equivalents"`, the uri and the count; one under the
   limit is unchanged (the SEC43a pin).
3. `Collector.MAX_EQUIVALENTS` with Rob's value; the stop and the event.

**Must stay identical.** A **fix**. Every record under the limit: assertion
files within the known spread, as SEC43a. Records over it: listed by the
event; their count is the measure of the change.

**Docs.** `docs/modules.md`: collector.

**Not verifiable locally.** Everything beyond the unit tests.

**Size.** ~12 lines, 1 file, 1 h + a full reconcile on databox_dev.

## SEC44. The `activitystreams` source's bare template is explained

> Approved by Rob, 2026-12-26 as a bug (see `security.md` SEC44): remove the fetcher requirement, then the bare template and sentinels. State: approved; not implemented.

**After.** Decision 47 (describe, or `fetch: null`).

**Files and symbols.** pipeline-configs
`subs/sources_cache/activitystreams.json`. `config_schema.py`: whether a
source record takes `description`. `cli/refetch.py`: what it says for a
source with no fetcher.

**Confirm first.** `grep -n '"fetch"\|"namespace"\|"description"' ../pipeline-configs/subs/sources_cache/activitystreams.json`. `grep -n '"description"' lux_pipeline/config_schema.py`: a source may carry one (if not, stop and report: a key would be new).

**Steps.**
- Describe: a pipeline-configs PR adding the `description` (why the
  template is bare; the namespace sentinel must stay; only `lux refetch
  --source activitystreams` uses it). `lux config check` clean.
- Null: the same PR sets `"fetch": null`; here, one test that `lux refetch
  --source activitystreams` then says the source has no fetcher and exits
  cleanly (fix the message if it is a traceback).

**Must stay identical.** The harvester's use of the page cache (it does not
go through the source's fetcher: confirm with `grep -n "page_cache"
lux_pipeline/process/base/harvester.py`).

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** A config edit; at most ~8 lines and a test here.

## SEC45. An LMDB input is documented as trusted

**After.** None.

**Files and symbols.** `docs/modules.md`: the loader section (containers).
`process/base/loader.py`: `Loader._lmdb_env` (read only, to describe it).

**Confirm first.** `grep -n "lmdb" docs/modules.md | head`: where LMDB
inputs are described.

**Steps.**
1. One sentence there: an `lmdb` container is opened as it is (LMDB does
   not validate a file, and a damaged one can crash the worker); load only
   stores made by `lux export --format lmdb`.

**Must stay identical.** All code.

**Docs.** As above.

**Not verifiable locally.** Nothing.

**Size.** 2 lines of documentation.

## SEC46. One merger event message is shortened

> Not approved by Rob, 2026-12-26 (see `security.md` SEC46). Do not implement. State: not approved.

**After.** None. Rob has confirmed a message-only edit in `merger.py`
(decision 49).

**Files and symbols.** `process/merger.py`: the `event("merges", f"Can't
merge {rec[vp]} and {merge[vp]} in {rec['id']}", ...)` call; `_short`.

**Confirm first.** `grep -n "Can't merge {rec\[vp\]}" lux_pipeline/process/merger.py`: one hit; its `values=` already uses `_short`. Confirm the line is not inside a `with timer.stage(...)` block. `grep -rn "Can't merge" lux_pipeline tests docs`: nothing matches on the message text.

**Steps.**
1. Test (the merger's event tests: `grep -rln "conflicting_value" tests`):
   two 10,000-character `content` values give an event whose message is
   bounded and whose `values` are as now.
2. `_short()` on both values in the f-string. Nothing else on the line.

**Must stay identical.** The merged record; the event's `failure`,
`property`, `uri` and `values` fields.

**Docs.** None.

**Not verifiable locally.** Nothing.

**Size.** 2 lines, 1 file, 20 min. pipeline-configs: no change.

## SEC47. A limit on an inflated dump member: not to be done

> Noted by Rob, 2026-12-26: no change. State: closed.

**After.** Not started: the recommendation is "don't" (decision 50).

**Files and symbols.** `process/base/loader.py`: the LMDB branch of the
opener (`zlib.decompress`, `gzip.decompress`, `bz2.decompress`),
`iterate_xmls`. `process/utils/io.py`: `open_compressed`.

**Confirm first.** `grep -n "\.decompress(\|fh.read()" lux_pipeline/process/base/loader.py lux_pipeline/process/utils/io.py`.

**Steps.** None. If Rob decides otherwise: first a count on databox_dev of
the largest inflated member per source; then tests (a member that inflates
past a patched limit raises one event and is skipped; one under it loads
as today); `Loader.MAX_MEMBER_BYTES = None` and a streaming inflate at the
three calls.

**Must stay identical.** Every load: `loadcmp2.py` for each source whose
limit is set, zero diff.

**Docs.** `docs/modules.md`: the loader, one sentence, if done.

**Not verifiable locally.** The per-source count; the load comparisons.

**Size.** None now; about 25 lines and a day of comparisons if done.
