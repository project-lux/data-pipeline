# CLAUDE.md

The LUX data pipeline: harvests records from Yale units and external
authorities, reconciles and merges them into one Linked Art record per
entity, and exports them to MarkLogic and QLever. The package is
`lux_pipeline/` (a namespace package: no `__init__.py`), one directory per
source under `sources/`; the entry point is the `lux` script (`lux help`),
and a whole build is `lux build`.

**Before changing a module, read its section of `docs/modules.md`**
(`grep -n '^## ' docs/modules.md`): what it holds and the behaviour that is
not obvious. A change that makes a section wrong corrects it in the same PR.
Module detail goes there, not here: this file is read in every session.

| Doc | |
|---|---|
| `docs/codebase.md` | a tour of the code; "Where new code goes" |
| `docs/modules.md` | reference, a section per module |
| `docs/cli.md` | every command and its options |
| `docs/rebuild.md` | how a build is run |
| `docs/artifacts.md` | artifacts, the stores compiled from them, rules, pairs |
| `docs/update.md` | incremental updates (`lux update`); `refgraph.md` the graph they read |
| `docs/web.md` | the web UI (`lux serve`) |
| `docs/security.md` | what is trusted, what a record can do, where each credential lives |
| `docs/reviews/` | open work by kind (`to-do-2027-01-02/`) and what was done (`done/`), by id |

`old/` is not part of the pipeline: code kept for other users of it (Redis,
the MarkLogic client). Nothing imports or tests it. Docstrings that name an
old script (`run-merge.py`'s body) say where the code came from.

## How a change is made

1. `git checkout main && git pull --ff-only`, then a branch named for the
   change. One change per PR, each straight against `main`.
2. Write tests for it; run `python -m pytest tests/ -q`.
3. Commit with a body saying what changed and why, ending with the
   Co-Authored-By line. Push, and open a PR whose body covers what changed,
   verification (test counts, commands run) and the pipeline-configs note.

`gh` is not installed. Write the PR body to a scratch file, build the JSON
with Python and POST it to
`https://api.github.com/repos/project-lux/data-pipeline/pulls` with the
token from `printf "protocol=https\nhost=github.com\n" | git credential fill`
as a Bearer token; PATCH the same URL plus `/<number>` to update it.

## Rules

- No behaviour change to reconcile, identify, merge or export logic unless
  that is the change. Never edit a `with timer.stage(...)` block; the loops
  in `process/phases/` were moved verbatim and are not edited.
- Every record is processed by exactly one worker.
- New config keys are optional, with fallbacks.
- Library code logs through `logging.getLogger("lux_pipeline")` and never
  `print`s. A frequent problem with one record is an `event` (`log.py`).
- XML from outside is parsed with `process/utils/safe_xml`, never
  `lxml.etree` directly (a test checks).
- Components take `progress=null_progress`; nothing under `process/` or
  `storage/` imports `rich` or knows which engine runs it.
- A component's `__init__` opens no files: `instantiate_all` runs them all.
- A run is a directory, `<log_dir>/<command>-<timestamp>/`; its paths are
  named in `progress.py`, never built by hand.
- Store class paths, backup formats and the file names in a manifest do not
  change: backups in S3 name them.
- YUIDs are the published URIs. Never delete one outside
  `lux pg-maintain --expire-yuids`, and never send a development machine's
  anywhere outside (its idmap is a throwaway).

## Fit the architecture

New code belongs to the project's architecture: it extends the class whose
job it is, and is configured and run the way its siblings are. It is never
a stand-alone module of functions with a command of its own. Before writing
any:

1. **Find the abstraction** in `docs/codebase.md`, "Where new code goes" (an
   artifact, a rule, an uploader, a transfer, a source's mapper, ...). Read
   the base class and its nearest subclass, and follow them. What only one
   kind of store needs lives with that store (`storage/postgres`, `lmdb`,
   `qlever`).
2. **If you are unsure where something fits, ask Rob, the system architect,
   before writing it.** Say what it reads, what it makes and when it runs,
   the closest abstraction and what does not fit, and recommend one. The
   same goes for a new abstraction, or a change to a base class to make
   room.
3. **Reuse before adding.** Look for the constant, setting or helper first:
   on `Config`, on the source, in the module that does the nearest thing.
   One that is nearly right is extended or shared, not copied.
4. **State belongs to a class.** Several dicts with the same keys handed
   from function to function are one class not yet written.

A new web page is a new area (`web/api/<area>.py`, `web/routers/<area>.py`,
one line in `app.AREAS`); anything it changes goes through
`web/actions.record` and is covered by `tests/test_web_security.py`.

## The live configuration: pipeline-configs

The live configuration is the `pipeline-configs` repository, checked out
beside this one: `system/` is `LUX_BASEPATH`; sources, maps, artifacts,
rules and uploads are stores under `subs/`. A PR that adds, renames or
retires a config key or a `*Class` path makes the same edit there in a
companion PR, checks it with `lux config check`, and says so; a new key is
also described in `config_schema.py`. No old path is kept working. A
machine's own settings are `LUX_*` variables in its `.env`
(`env.template`), and its own changes to records are local overrides
(`LUX_LOCAL_CONFIG`), never edits to the checkout.

Leave the local instance, `/Users/rs2668/Development/lux/instance`, alone.

## Environment and testing

- Python 3.14 virtualenv at `/Users/rs2668/Development/ENV`; the repo is
  installed editable, so `lux` is on the path. The local `.env` points at
  the old instance, whose records name classes by paths from before the
  package was renamed: a `lux` command that reads the configuration fails
  there ("No module named 'pipeline'"). Set `LUX_BASEPATH` to
  `../pipeline-configs/system` to run one.
- `python -m pytest tests/ -q` must pass. `test_identity_streaming.py::
  test_stream_partition_matches_reference` (a known failure) and
  `test_web_runs.py::test_a_builds_stream_passes_to_the_next_step` (timing)
  are marked skip. `LUX_TEST_RAY=0` skips the Ray test; a test manager for
  the Ray engine must be defined inside the test function.
- Tests use no Postgres: they stub it (`tests/test_identity.py`,
  `tests/test_merge_batch.py`), or build a real `Config` over filesystem
  stores with `tests/webui_fixtures.py` (`make_configs(tmp_path,
  instantiate=True)`, `seed_records`, `use_installation`). Never build
  tests on `docs/sample_config` (out of date) or pipeline-configs.
- What needs a live instance (`lux counts`, `lux reconcile --recid`, a
  build) runs on a build server; say in the PR what was not verified.
