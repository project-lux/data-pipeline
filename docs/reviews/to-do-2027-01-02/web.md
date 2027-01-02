# To do: web

The web UI (`lux serve`, `lux_pipeline/web/`), its security items included. On hold: Rob, 2026-12-26, "Don't work on any of the web security issues, we need to rethink the whole web piece of the code."

18 entries, most urgent first: Rob's "high priority", then the source's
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

### SEC7. `lux serve` always has a token

- **Ids:** `SEC7` (assessment security; finding SW-5)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Decision if taken up: always a (minted) token (recommended), or a Unix-domain socket.
- **Priority:** 1
- **Source says it needs:** SEC4 merged (same file).

Finding SW-5 (M). A **fix**.

**Now.** `web/security.py:132`: `if not token or is_open(request.url.path):
return`. `Settings.check` (`web/settings.py:50`) refuses a tokenless bind
only off loopback: `if not self.loopback and not self.token`. The default
is `127.0.0.1` and no token.

**Problem.** A loopback socket answers every account on the machine. With
no token nothing is asked; the Host, Sec-Fetch-Site and CSRF checks stop
browsers, not a local `curl` that fetched the page's CSRF token first.
databox_dev and production are shared hosts, so every user there is the lux
operator: can edit any `*Class`, run `lux clear`, `lux restore <any dir>`.
The 2026-11 accepted list covers the token's transport, not its absence.

**Proposed.** `cli/serve.py`'s `CommandHandler` mints a token when none is
given (`secrets.token_urlsafe(24)`), keeps it in memory, prints the sign-in
URL once (it already opens the browser with it). `Settings.check` refuses
any start with no token. `web/security.require_token` loses its `if not
token` branch. `tests/webui_fixtures.make_client` gives a token by default.

**Benefit.** Reaching the port is no longer enough, on any machine.

**Risk: M.** No build output. Every operator who opens
`http://127.0.0.1:8321/` by hand now takes the printed link once per start
(or sets `LUX_WEB_TOKEN` in `.env`, which already works). Many web tests
build a tokenless client and change through the fixture.

**Decision.** Approve, or choose the alternative: bind a Unix-domain socket
(`uvicorn uds=`), which the filesystem protects, with ssh forwarding to it.
Recommend the minted token: it keeps the browser-on-the-same-machine case
one click, and `ssh -L` to a TCP port keeps working.

**Task.**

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

### SEC4. The web runner refuses option-shaped values; no abbreviations

- **Ids:** `SEC4` (assessment security; finding SW-1, and the argparse-abbreviation item open since the 2026-11 scan); `IN38` (assessment architecture: one refusal for the two `FORBIDDEN` loops; marked a duplicate of SEC4 and SEC26); also `STRUCT-A2b`, `SW-8`, `WEB-5`
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Decisions if it is taken up: (1) the runner check (recommended yes); (2) `allow_abbrev=False` on every parser (recommended yes).
- **Priority:** 1
- **Source says it needs:** none; may share a PR with SEC26. Before SEC7 and SEC29 (same file). Step 4 waits on decision 2.

Finding SW-1 (M), and the argparse-abbreviation item open since 2026-11.
A **fix**.

**Now.** `Runner.argv_for` and `Runner.dry_run` (`web/runner.py:85-95,
157-166`): `if a.split("=", 1)[0] in FORBIDDEN`, an exact-spelling list
(`:47`). The parsers are built with argparse's default `allow_abbrev=True`
(`cli/_entry.py:36, 107`; `cli/_handler.py:196`; `cli/_introspect.py:96`; also `cli/interactive.py:111`).

**Problem.** A positional form value `--my-w=0`, `--deb` or `--back`
reaches the child as `--my-worker 0`, `--debug`, `--background`. The web
reviewer ran it: all three pass `argv_for` and parse. `--my-w=0` runs the
command as one slice with no `run.json` (the run cannot be cancelled or
adopted); `--back` makes the child restart itself detached and untracked.
`docs/web.md:335` says these "never come from a form".
`tests/test_web_runner.py:101` tests exact spellings only.

**Proposed.**
- `Runner.check_tail(spec, tail)`, called by `argv_for` and `dry_run`: a
  token starting with `-` must be a flag of the command's spec
  (`CommandSpec.listed(name)`, an `Option`'s `flags`) and not in `FORBIDDEN`;
  a value that starts with `-` is refused. So no value parses as an option,
  whatever argparse accepts.
- `allow_abbrev=False` on the parsers.
- `docs/web.md` corrected.

**Benefit.** The runner's promise holds by construction, not by a list of
spellings.

**Risk: L.** No build output. `allow_abbrev=False` changes the shell:
`lux merge --max-w 4` exits 2. Scripts on the build servers that abbreviate
would break: the task greps them first.

**Decision.** (1) Approve the runner check (no CLI change). (2)
`allow_abbrev=False`: recommend yes; with (1) alone the next parser quirk
reopens the question. If Rob prefers abbreviations in the shell, (1) alone
closes the web bypass. The architecture fragment's IN38 (one
`refuse_forbidden` for the two `FORBIDDEN` loops) is the same lines:
`check_tail` is that one refusal.

**Task.**

**Files and symbols.** `web/runner.py`: `FORBIDDEN`, `Runner.argv_for`,
`Runner.dry_run`, `Runner.start`. `cli/_introspect.py`:
`CommandSpec.listed`, `CommandSpec.argv`, `Option.flags`, `command_parser`.
`cli/_entry.py`: `build_parser`, the per-command parser.
`cli/_handler.py`: `BaseHandler.parse_args`. `docs/web.md`.

**Confirm first.** Run the reviewer's reproduction:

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
4. `allow_abbrev=False` at the `ArgumentParser(` sites. Before it:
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

#### The same item in assessment 2026-12-25, security: SEC26. The web token is not handed to runs

- **Ids:** `SEC26` (assessment security; finding SW-8); `IN38` (assessment architecture: `dry_run` calls `self.env(None)` instead of rebuilding the environment; marked a duplicate of SEC4 and SEC26)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Recommended: approve.
- **Priority:** 3
- **Source says it needs:** none; may share a PR with SEC4.

Finding SW-8 (L). A **fix**.

**Now.** `Runner.env` (`web/runner.py:97-98`): `env = dict(os.environ)`;
`dry_run` (`:165`) and `cli/_background.child_env` (`:61-62`) the same. Under
`--reload`, `LUX_WEB_SETTINGS` holds the token as JSON (`cli/serve.py:82`).

**Problem.** `LUX_WEB_TOKEN` reaches every run the web starts, and from
there every step, worker and Ray worker. Same user only, but the token has
no business in a merge worker's environment.

**Proposed.** `Runner.env`, `dry_run` and `child_env` pop `LUX_WEB_TOKEN`
and `LUX_WEB_SETTINGS`. As IN38 asks, `dry_run` calls `self.env(None)` instead of rebuilding the environment, so the pop is written once.

**Risk: L.** None. **Benefit.** One fewer place the token lives.

**Task.**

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

#### The same item in assessment 2026-12-25, architecture: IN38. `Runner`: one child environment, one refusal

- **Ids:** `IN38` (assessment architecture; from WEB-5), `SEC4`, `SEC26` (assessment security: IN38 is marked a duplicate of them, not implemented separately), else lands in `STRUCT-A2b` (outstanding)
- **Status:** Not implemented separately: SEC4 (`Runner.check_tail`) and SEC26 (the web token not handed to runs) do it; neither is done (no PR). If neither is approved it lands in STRUCT-A2b (`DetachedRun`). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** SEC4 / SEC26, or STRUCT-A2b. Shares files with other items (merge in this order, never two open together): `web/runner.py`: STRUCT-A2b, the security fragment's `check_tail`, IN38.

**Proposal** (kind: move; risk: L; base class: no):

WEB-5. **Duplicate of SEC4 and SEC26 (security fragment); not implemented
separately.** SEC4's `Runner.check_tail` replaces both `FORBIDDEN` loops
with one check; SEC26 edits `Runner.env`, `dry_run` and `child_env`
together. What is left of this item after those two (that `dry_run` calls
`self.env(None)`) is one line, made in SEC26's PR or in STRUCT-A2b.

**Now.** `web/runner.py:89-105, 161-169`: inside `Runner`, the child
environment is built twice (`dry_run` rebuilds what `env` makes) and the
`FORBIDDEN` loop is written twice (`:89-91`, `:161-163` (at f3e9c633)).

**Problem.** A security-relevant rule (which options the web may not pass;
which variables the child must not inherit) with two copies.

**Proposed.** `Runner.dry_run` calls `self.env(None)`; one
`refuse_forbidden(tail)` for both sites.

**Benefit.** One copy of each rule.

**Risk: L.**

**Decision.** None of its own. Recommended: SEC4 and SEC26 do it (SEC4 is
priority 1 and a fix; this is a tidy of the same lines). If neither is
approved, it lands in STRUCT-A2b (`DetachedRun`), about 15
minutes there.

**Task** (`Runner`: one child environment, one refusal: lands in STRUCT-A2b):

No separate task: a duplicate of SEC4 and SEC26 (see `README.md`, the
duplicates register). In SEC4's `Runner.check_tail` PR and SEC26's PR, or,
if neither is approved, in STRUCT-A2b's `DetachedRun` PR:
`Runner.dry_run` calls `self.env(None)` in place of rebuilding the
environment; one `refuse_forbidden(tail)` serves both sites. Test: the
child environment of a dry run equals that of a run, and holds no
`LUX_WEB_TOKEN`.

#### The same item in earlier reviews (outstanding.md): STRUCT-A2b. `DetachedRun`: one class for a `lux` command started as a process of its own

- **Ids:** `STRUCT-A2b` (outstanding), `IN38` (assessment architecture; lands here unless SEC4 / SEC26 do it, which the README recommends)
- **Status:** Approved by Rob (2026-12-24, with A2's recommended decisions: the run classes stay in `progress.py`), waiting for Rob's go to start. It also changes `web/runner.py`, and Rob has since said the whole web piece of the code is to be rethought: confirm with him first.
- **Priority:** unset
- **Source says it needs:** Rob's go. The duplication list marks it **Opus writes, Fable reviews** (process handling differs subtly between the CLI and the web). `tests/test_cli_background.py::test_a_mistake_is_reported_with_the_childs_status` is flaky on main too: do not read a failure of it as this change's.

- **From:** `docs/structure-2026-12-24.md` A2 (second half), "Recommended
  order" 4; `docs/structure-2026-12-24-tasks.md` "A2b. `DetachedRun`". It is
  also the "detached run" bullet of `docs/duplication-2026-12-23.md` 3.8
  (DUP-3.8 below points here: do it once).
- **Kind:** move
- **Status on 2026-12-25:** not started. Its prerequisite A2a is merged (#692): `Runs.of`,
  `default_prefix`, `free_prefix`, `refuse_while_building`,
  `refuse_while_downloading` (`progress.py:713-855`),
  `Run.finish_unfinished` (`:578`), `RunRecord.for_command`,
  `extra_from_env`, `exit_code`, `finish_from` (`:417-453`),
  `log.send_driver_log_to` (`log.py:193`).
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
     it (the assessment's architecture IN38).
  - Must stay identical: the fields of `run.json`, exit codes, the four
    lines `--background` prints, what the web's cancel and reaper do.
  - Verify by hand: `lux -b list`, and a command started from `lux serve`.
- **Size:** M; about 150 lines moved, 4 modules, 4 test files.

### SEC12. The web token leaves URLs and argv

- **Ids:** `SEC12` (assessment security; open since the 2026-11-25 scan: token in URLs, GET login, `ps`, no TLS)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Decisions if taken up: (1) `?token=` at `/login` only (recommended yes); (2) `--token-file` in place of `--token` (recommended yes); (3) TLS out of scope (recommended yes).
- **Priority:** 2
- **Source says it needs:** SEC7 merged; `check_private` (on main since #737) for `--token-file`.

A **fix**.

**Now.** `require_token` accepts `request.query_params.get("token")` on
every route (`web/security.py:136`); the `remember_token` middleware sets
the cookie from it (`web/app.py:184-196`); `GET /login?token=` does too
(`:170-180`). `lux serve --token SECRET` (`cli/serve.py:47`) is in `ps`.
There is no TLS.

**Problem.** The token sits in browser history, in uvicorn's access log
under `--debug`, in any proxy's log, and in the process list.

**Proposed.**
- The query parameter is honoured at `/login` only: `GET /login?token=`
  sets the cookie and redirects to `next` (it does today), so the token is
  in the address bar for one redirect. `require_token` reads the bearer
  header and the cookie, not the query; `remember_token` keeps only the
  security headers (renamed).
- `lux serve --token-file PATH` (read once; must be a private file)
  replaces `--token VALUE`; `LUX_WEB_TOKEN` in `.env` stays. No shim.
- Under `--debug`, a `logging.Filter` on `uvicorn.access` masks `token=`.
- TLS: not added. `docs/web.md` says: off loopback, use `ssh -L` or a
  reverse proxy that terminates TLS.

**Benefit.** The token is in one redirect, one file and one cookie.

**Risk: M.** No build output. Bookmarks of the form `/page?token=` land on
the sign-in page. Scripts that pass `--token` change.

**Task.**

**Files and symbols.** `web/security.py`: `require_token`. `web/app.py`:
`login`, `remember_token`. `cli/serve.py`: `add_args` (`--token`),
`open_browser`, `run`. Any link built with `?token=` (`grep -rn "token="
lux_pipeline/web`). `process/utils/io.check_private`.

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

### IN11. One artifact row; no second walk in the web

- **Ids:** `IN11` (assessment architecture; from WEB-2)
- **Status:** Awaiting Rob's approval (no question beyond approve or not). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 2
- **Source says it needs:** ART-1 is merged (#703). Closes DUP-3.8's artifact-rows bullet (outstanding). Shares files with other items (merge in this order, never two open together): `artifacts/cache.py`, `artifacts/artifact.py`: ART-1, IN9, IN10, IN11; `cli/artifact.py`, `_artifact_listing.py`, `list.py`: ART-1, IN11, IN12, IN33; `web/api/artifacts.py`: IN11.

**Proposal** (kind: move; risk: L; base class: no):

WEB-2. After ART-1. Closes DUP-3.8's artifact-rows bullet.

**Now.** Three shapes of one status row: `cli/_artifact_listing.Row`
(`:46-111`), `cli/list.artifact_rows` (`:113-125`),
`web/api/artifacts.artifacts_data` (`:70-87`). The web calls
`cache.cannot_make(r["name"])` per stale row (`:81`) and again on the
artifact page (`:152`), although `status()` already fills `row["blocked"]`
from the same `cannot_make_steps` walk, which instantiates the generator
class for the artifact and every member and input. `stores_of` /
`readers_of` (`:33-41`) scan every record per row.

**Problem.** The artifacts page does the expensive walk twice and builds
O(n²) `ArtifactRecord`s.

**Proposed.** `Row` to `artifacts/listing.py` (**already planned as dup
DUP-3.8**) with `state` and `cannot_make` read from `blocked`;
`ArtifactCache.compiled_into(name)` and `readers(name)` from one memoised
pass (with ART-1, properties of `Artifact`); `artifact_data` reads the
members' rows from one `status()` call.

**Benefit.** One row shape; the page walks once.

**Risk: L.** The web's JSON and the `cannot_make` text are identical.

**Decision.** None.

**Task** (One artifact row; no second walk in the web (move)):

**After.** ART-1 merged. Closes DUP-3.8's artifact-rows bullet.

**Files and symbols.** `cli/_artifact_listing.py`: `Row`. `cli/list.py`:
`artifact_rows`. `web/api/artifacts.py`: `stores_of`, `readers_of`,
`artifacts_data`, `artifact_data`. New `artifacts/listing.py`.

**Confirm first.** `grep -n "cannot_make" lux_pipeline/web/api/artifacts.py`;
`grep -rn "blocked" lux_pipeline/artifacts/*.py`. Read ART-1's diff of
`status_row`.

**Steps.** Test first (`tests/test_web_artifacts.py`): the artifacts page
calls `cannot_make_steps` no more than `status()` does (count calls); the
endpoints' JSON saved from main and compared. Then `Row` to
`artifacts/listing.py`; `compiled_into` / `readers` from one pass; the web
reads the row's `blocked`.

**Must stay identical.** The JSON of the web's artifact endpoints; `lux
artifact` and `lux list` text.

**Docs.** `docs/modules.md` artifacts and web sections; remove bullet 4 of
DUP-3.8 from the to-do files.

**Not verifiable locally.** Nothing.

**Size.** About 100 lines. Three hours.

### IN29. No fake `Namespace` in the web

- **Ids:** `IN29` (assessment architecture; from WEB-3)
- **Status:** Awaiting Rob's decision: with DUP-3.6, or the interim functions now. Recommended: with DUP-3.6. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought.
- **Priority:** 2
- **Source says it needs:** After IN28; DUP-3.6 (outstanding, not started). Shares files with other items (merge in this order, never two open together): `cli/counts.py`, `web/api/counts.py`: INF-1, IN7, IN29, IN34 (IN29 and IN34 best inside DUP-3.6); `cli/counts.py`, `web/api/counts.py`: INF-1, IN7, IN29, IN34 (IN29 and IN34 best inside DUP-3.6).

**Proposal** (kind: move; risk: L; base class: no):

WEB-3. **Already planned as DUP-3.6 and DUP-3.8** for the counts and
maintenance resolvers; new here: the current lines and what to call.

**Now.** `web/api/health.py:41` builds `Namespace(skip_workers,
skip_pg_tune, workers=0)` to call `testinstall.CommandHandler(None)
.run_checks`; `web/api/counts.py:33` builds `Namespace(source, cache, map,
index)` for `counts.CommandHandler`'s four resolvers;
`web/api/maintenance.py:62` the same for `pg_maintain.CommandHandler.tables`.

**Problem.** The web depends on three commands' argparse `dest` names,
which nothing checks.

**Proposed.** `api/health.run_health` builds IN28's `InstallationChecks`
with keywords. Counts and maintenance: DUP-3.6's
`TargetsHandler.resolve_targets(values)` on a dict. If DUP-3.6 is not done
first: module functions `counts.sources_for(cfgs, source, map, index)`,
`counts.index_targets(cfgs, which)`, `pg_maintain.cache_tables(cfgs,
source, cache, defaults=None)` that the handlers and the web both call.

**Benefit.** No `argparse` import in `web/api/`.

**Risk: L.** `tests/test_web_security.py`'s 400-before-stream rule must
hold.

**Decision.** With DUP-3.6 (recommended), or the interim functions now.

**Task** (No fake `Namespace` in the web (move)):

**After.** IN28 merged; DUP-3.6 for the counts and maintenance half.

**Files and symbols.** `web/api/health.py` (`run_health`),
`web/api/counts.py`, `web/api/maintenance.py`. `cli/counts.py`,
`cli/pg_maintain.py` (the resolvers).

**Confirm first.** `grep -n "Namespace" lux_pipeline/web/api/*.py`: three.
Whether DUP-3.6 (`TargetsHandler`) has merged.

**Steps.** Tests first: the health stream's rows equal today's; the counts
and maintenance endpoints' JSON saved and compared;
`grep -rn "argparse" lux_pipeline/web/api` is empty afterwards (a test).
`run_health` builds `InstallationChecks` with keywords. Counts and
maintenance call `TargetsHandler.resolve_targets(values)` if DUP-3.6 merged;
otherwise the interim functions `counts.sources_for`, `counts.index_targets`,
`pg_maintain.cache_tables`, which the handlers also call.

**Must stay identical.** The three areas' responses;
`tests/test_web_security.py`'s 400-before-stream rule.

**Docs.** `docs/web.md`; remove bullet 2 of DUP-3.8 (the fake `Namespace`)
from the to-do files, or the half of it this closes.

**Not verifiable locally.** Nothing.

**Size.** About 60 lines. Three hours.

### IN36. The record lookup written once

- **Ids:** `IN36` (assessment architecture; from WEB-1), part of `DUP-3.8` (outstanding: "replay and journey text on `records.Journey`")
- **Status:** Awaiting Rob's decision: which rule text is right where `lux show` and the web differ. Recommended: `lux show`'s. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought.
- **Priority:** 2
- **Source says it needs:** After IN35. Shares files with other items (merge in this order, never two open together): `records.py`: INF-1, AR5a, IN35, IN36; `cli/show.py`, `web/api/records.py`: IN36.

**Proposal** (kind: move; risk: L; base class: no):

WEB-1. **Already planned as DUP-3.8** ("replay and journey text on
`records.Journey`"); new here: the list.

**Now.** `cli/show.py:168-180` `prepare` and `web/api/records.py:43-57`
`_build_for` are the same "which sources a lookup needs" rule; the
stage-row switch (`show.py:216-217`, `api/records.py:125-129`) and the
validation loop (`:224` (at f3e9c633), `:138-139` (at f3e9c633)) are written twice; the web imports
`show.subsidiary_text`, `show.change_text`, `SAMPLE_CACHES`
(`api/records.py:19-20, 106-107, 152`); the fixes / pairs / judgments /
rules text is built in `show.py:83-110` and again in `api/records.py:97-103`
(the rule text differs). `api/records.stage_row` re-runs the whole journey
to get one stage.

**Problem.** Two copies that have begun to differ; the web imports a
command.

**Proposed.** On `records.Journey`: `needed_sources()`, `rows_of(stage)`,
`validate(stage)`, `subsidiary_text`, `change_text`, the per-store text
lines; `SAMPLE_CACHES` beside `sample`.

**Benefit.** `lux show` and the web page cannot disagree.

**Risk: L.** Reads; `lux show`'s text moves verbatim. The web's rule text
changes to `lux show`'s where they differ today: a visible fix, listed in
the PR.

**Decision.** Which rule text is right where they differ (recommended:
`lux show`'s). After IN35.

**Task** (The record lookup written once (move, one fix)):

**After.** IN35 merged. Closes DUP-3.8's "replay and journey text" bullet.

**Files and symbols.** `records.py`: `Journey`. `cli/show.py`: `prepare`,
`subsidiary_text`, `change_text`, `summary_lines`, `SAMPLE_CACHES`, the
stage-row switch, the validation loop. `web/api/records.py`: `_build_for`,
`stage_row`, the text at `:97-103` (at f3e9c633).

**Confirm first.** `grep -n "from lux_pipeline.cli\|show\." lux_pipeline/web/api/records.py`.
Diff the rule text built in `cli/show.py:83-110` against
`web/api/records.py:97-103`: write both in the PR.

**Steps.** Tests first: `lux show` text for the fixture's seeded records
captured from main and compared; the web record page's JSON captured, with
the one expected difference (the rule text). Then `Journey.needed_sources()`,
`rows_of(stage)`, `validate(stage)`, `subsidiary_text`, `change_text`, the
per-store text lines; `SAMPLE_CACHES` beside `sample`. `web/api/records.py`
imports nothing from `cli.show`; `stage_row` asks the journey for one
stage.

**Must stay identical.** `lux show`'s text. **What changes:** the web's
rule text becomes `lux show`'s.

**Docs.** `docs/modules.md` "`records.py`, `cli/show.py`", web section.

**Not verifiable locally.** Nothing.

**Size.** About 120 lines. Three to four hours.

### SEC28. The health stream has a limit and notices a closed client

- **Ids:** `SEC28` (assessment security; finding SW-6)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Recommended: as a requirement of DUP-3.8's streaming helper, not alone now.
- **Priority:** 3
- **Source says it needs:** inside DUP-3.8's web streaming helper (`AppState.stream(name, iterator)`), or (ten lines) in `health_events` alone.

Finding SW-6 (L). A **fix**, inside DUP-3.8's web streaming helper.

**Now.** `health_events` (`web/api/health.py:74-86`): `while True: ... if
not h["running"]: ... return; await asyncio.sleep(tick)`, with no cap and
no `request.is_disconnected()`. The runs stream has both
(`web/api/runs.py:46` `STREAM_LIMIT = 8`, `:399`).

**Problem.** A check run that hangs (a Postgres connect, the spawn check)
keeps every abandoned stream looping at 5 Hz.

**Proposed.** DUP-3.8's `AppState.stream(name, iterator)` carries one limit and
one disconnect check for the runs, health, counts and bloat streams.

**Benefit.** No stream outlives its client. **Risk: L.** None.

**Decision.** Approve as a requirement of DUP-3.8. If DUP-3.8's streaming helper is
not expected soon, the two checks can be added to `health_events` alone in
ten lines; recommend waiting.

**Task.**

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

**Size.** ~10 lines alone; ~30 lines, 5 files within DUP-3.8.

### SEC29. Cancel checks the pid is the run

- **Ids:** `SEC29` (assessment security; finding SW-7)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Recommended: approve.
- **Priority:** 3
- **Source says it needs:** SEC4 merged (same file).

Finding SW-7 (L). A **fix**.

**Now.** `Runner.cancel` (`web/runner.py:198-218`): `pgid =
os.getpgid(pid)` then `os.killpg(pgid, signal.SIGTERM)` (SIGKILL after 10
s) for the pid in `run.json`. `adopt` (`:235-250`) takes
`int(rec.get("pid") or 0)` from any record that says `web` and running. The
only check is `pid_alive`.

**Problem.** After a server restart, or for a record left unfinished, a pid
the system has reused (a shell `lux build`, a `psql`, same user) is killed
with its whole group.

**Proposed.** `Run.pid_is_this_run(pid)` in `progress.py` beside
`pid_alive`: the process's command line (`/proc/<pid>/cmdline`; `ps -o
command=` elsewhere) contains `lux_pipeline.cli._entry` and this run's
`--prefix`. `Runner.cancellable` and `adopt` use it.

**Benefit.** Cancel cannot kill something that is not the run.

**Risk: L.** None to builds.

**Task.**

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

### SEC30. The build page follows a step through `full_prefix`

- **Ids:** `SEC30` (assessment security; finding SW-10)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Recommended: approve.
- **Priority:** 3
- **Source says it needs:** not while STRUCT-F2 (`RunView`) has a PR open on `web/api/runs.py`: do this before STRUCT-F2 starts or after it merges.

Finding SW-10 (L). A **fix**.

**Now.** `run_events` (`web/api/runs.py:377`, the step at `:408-414`): `step_prefix =
((current or {}).get("run") or {}).get("prefix")` then
`LogTailer(step_prefix, 0)`. `link()` (`:136`) goes through
`full_prefix`, which refuses a prefix outside `log_dir`. `full_prefix`
(`:72-79`) uses `normpath` + `commonpath`; `security.under` uses `realpath`.

**Problem.** A `run.json` whose step prefix is outside `log_dir` is tailed
to the page while `link()` refuses to link it; a symlink inside `log_dir`
is followed by the runs routes and refused by the timing routes. Needs
write access to `log_dir`: a consistency bug, not an exposure.

**Proposed.** `run_events` follows `current["run"]["rel"]` through
`full_prefix` and sends `phase` with no log when `rel` is None;
`full_prefix` uses `security.under`.

**Benefit.** One rule for "is this path a run of ours".

**Risk: L.** None.

**Task.**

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

### SEC31. `ArtifactCache` closed on two web paths

- **Ids:** `SEC31` (assessment security; finding SW-11)
- **Status:** Not decided by Rob, and on hold: Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code." Recommended: approve, the two `finally` blocks (a context manager is DUP-3.10's to add if wanted).
- **Priority:** 3
- **Source says it needs:** none.

Finding SW-11 (L). A **fix**.

**Now.** `web/api/artifacts.py:167-171` (`known`): `cache =
artifact_cache(state); if name not in cache.records and name not in
cache.entries(): raise ...`, no `close()`. `web/routers/artifacts.py:64`:
`if name not in artifact_cache(request.app.state.lux).records`. Every other
use closes in `finally`.

**Problem.** Each `/artifacts/<name>/make` and `/check` leaks the handles
the cache opened.

**Proposed.** `try/finally cache.close()` at both, or make `ArtifactCache`
a context manager and use `with` at every site.

**Risk: L.** None. **Benefit.** No leak under repeated requests.

**Task.**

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

**Size.** ~6 lines, 2 files, 20 min. pipeline-configs: no change.

### IN33. The web server does not import Rich

- **Ids:** `IN33` (assessment architecture; from CLI-10), lands in `DUP-3.7` (outstanding: its Rich-tables item)
- **Status:** Not a separate PR unless DUP-3.7 is not scheduled: it lands in DUP-3.7's Rich-tables item (DUP-3.7 partly done by #698; this part not done). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** DUP-3.7's Rich-tables item. Shares files with other items (merge in this order, never two open together): `cli/artifact.py`, `_artifact_listing.py`, `list.py`: ART-1, IN11, IN12, IN33; `web/api/config.py`, `routers/config.py`: IN33, IN37.

**Proposal** (kind: move; risk: L; base class: no):

CLI-10.

**Now.** `cli/list.py:13-16` imports Rich at module level;
`web/api/config.py:24` imports `source_rows` from it.

**Problem.** The web server imports a console library; CLAUDE.md keeps
`rich` out of everything but `cli/`'s views.

**Proposed.** **Lands in DUP-3.7's Rich-tables item**: the four `*_rows`
functions are data and move out of `cli/list.py` (`Row` to
`artifacts/listing.py` with IN11; source rows to `ConfigRecords` or
`Config`, SUSPECTED which). The web imports the data function.

**Benefit.** `web/` imports no `rich`.

**Risk: L.**

**Decision.** With DUP-3.7 (recommended); no separate PR unless DUP-3.7 is not
scheduled.

**Task** (The web server does not import Rich: lands in DUP-3.7):

No separate task. When DUP-3.7's Rich-tables item is written, add:
`cli/list.py`'s four `*_rows` functions are data and leave the module;
`web/api/config.py` imports `source_rows` from its new home; a test that
importing `lux_pipeline.web.app` does not import `rich`
(`sys.modules` after a fresh subprocess import).

**If done alone.** Files: `cli/list.py`, `web/api/config.py`,
`config_store.py` (`ConfigRecords.source_rows`). Confirm first:
`grep -rn "from lux_pipeline.cli.list" lux_pipeline/web`. Must stay
identical: `lux list` text and the web config index. Size: two hours.

#### The same item in earlier reviews (outstanding.md): DUP-3.7. Command metadata: what #698 left

- **Ids:** `DUP-3.7` (outstanding), `IN33` (assessment architecture; lands in this entry's Rich-tables item)
- **Status:** Approved by Rob for 3.7 as a whole (2026-12-24); the four repeats left are not implemented.
- **Priority:** unset
- **Source says it needs:** nothing. Opus, tests only.

- **From:** `docs/duplication-2026-12-23.md` 3.7 (its "Not done" list).
  Assessment IN33 "lands in dup 3.7's Rich-tables item".
- **Kind:** move
- **Status on 2026-12-25:** partly done. Done in #698 (`da87b06f`): `group` + `position`,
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
- **Now:** four repeats remain:
  1. harvest, download and upload end with the same block:
     `cli/harvest.py:72-77`, `cli/download.py:42-49`, `cli/upload.py:282-285`:
     `s = manager.summary()`, a log line, `if s["failed"]: raise
     RuntimeError(f"{s['failed']} ...(s) failed; see the worker logs")`;
  2. `cli/artifact.py` splits and checks `--type` names four times
     (`:196`, `:242`, `:261`, `:320`: `names = [n.strip() for n in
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
  (the assessment's architecture IN33).
  Messages and table layout unchanged (`tests/test_cli_small_commands.py`,
  the list and counts tests).
- **Size:** S.

### IN34. The web's counts do not import `cli/counts.py`

- **Ids:** `IN34` (assessment architecture; from CLI-11), lands in `DUP-3.6` / `DUP-3.8` (outstanding)
- **Status:** Not a separate PR: it lands in DUP-3.6 / DUP-3.8 (counts on DUP-3.6's `Target`; DUP-3.6 not started). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved).
- **Priority:** 3
- **Source says it needs:** DUP-3.6's `Target`. Shares files with other items (merge in this order, never two open together): `cli/counts.py`, `web/api/counts.py`: INF-1, IN7, IN29, IN34 (IN29 and IN34 best inside DUP-3.6); `cli/counts.py`, `web/api/counts.py`: INF-1, IN7, IN29, IN34 (IN29 and IN34 best inside DUP-3.6).

**Proposal** (kind: move; risk: L; base class: no):

CLI-11.

**Now.** `web/api/counts.py:48-61` imports eight functions from
`cli/counts.py`, one private (`_fmt`).

**Problem.** Library logic in a command module, reached by the web.

**Proposed.** **Lands in DUP-3.6 / DUP-3.8** ("counts on DUP-3.6's `Target`"): the
counting moves onto `Target`; `cli/counts.py` and `web/api/counts.py` both
read it. Nothing new but the list of eight.

**Benefit.** Counts have one data shape.

**Risk: L.**

**Decision.** With DUP-3.6 (recommended); no separate PR.

**Task** (The web's counts do not import `cli/counts.py`: lands in DUP-3.6 / DUP-3.8):

No separate task. When DUP-3.6's `Target` is written, add: the eight
functions `web/api/counts.py:48-61` imports from `cli/counts.py` (one
private, `_fmt`) are the list of what `Target` must offer; both modules
then read `Target`.

**If done alone.** Not recommended: it would move the functions twice.

### IN37. The web's config area: one `ConfigRecords` a request

- **Ids:** `IN37` (assessment architecture; from WEB-4)
- **Status:** Awaiting Rob's decision: the two fixes (the web config page shows a derived index key and lists `local_problems()`). Recommended: yes. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought.
- **Priority:** 3
- **Source says it needs:** After IN23. Shares files with other items (merge in this order, never two open together): `config_store.py`: IN26, IN37; `web/api/config.py`, `routers/config.py`: IN33, IN37.

**Proposal** (kind: move, one fix; risk: L; base class: no):

WEB-4.

**Now.** `web/api/config.py` and `routers/config.py` build
`ConfigRecords(cfgs)` 14 times; `config_index` reads every record twice;
`resolve_path` re-derives `Config`'s path rule. The web record page 404s
on a derived index key and omits `local_problems()`, both of which `lux
config` handles (`show_derived`, `do_check`).

**Problem.** Repeated reads, and a behaviour gap between the page and the
command.

**Proposed.** `ConfigRecords.rows()` carries `data`;
`config_store.parse_json(text) -> (data, error)` with line and column, used
by `cli/config.CommandHandler.parse` and the web; `routers/config.py`
builds `ConfigRecords(cfgs)` once per request; `resolve_path` calls IN23's
`Config.resolve_path`. Two fixes: the page shows a derived index key and
lists `local_problems()`.

**Benefit.** About 50 lines; the page shows what the command shows.

**Risk: L.** Every write route still goes through `actions.record`
(`tests/test_web_security.py`).

**Decision.** The two fixes (recommended: yes).

**Task** (The web's config area: one `ConfigRecords` a request (move, two fixes)):

**After.** IN23 merged.

**Files and symbols.** `web/api/config.py`, `web/routers/config.py`.
`config_store.py`: `ConfigRecords.rows`, new `parse_json`.
`cli/config.py`: `CommandHandler.parse`, `show_derived`, `do_check`.

**Confirm first.** `grep -c "ConfigRecords(" lux_pipeline/web/api/config.py lux_pipeline/web/routers/config.py`
(14 in all).

**Steps.** Tests first: a request to the config index builds one
`ConfigRecords` (count constructions); the record page for a derived index
key returns 200 with the derived record; a record with a local-override
problem shows it. Then `rows()` carries `data`; `parse_json(text) ->
(data, error)` used by both; one `ConfigRecords` per request;
`resolve_path` calls `Config.resolve_path`.

**Must stay identical.** Every other config page;
`tests/test_web_security.py` (writes through `actions.record`).

**Docs.** `docs/web.md` config area.

**Not verifiable locally.** Nothing.

**Size.** About 50 lines. Two to three hours.

### IN39. Server state on `AppState`

- **Ids:** `IN39` (assessment architecture; from WEB-6)
- **Status:** Awaiting Rob's decision: optional. Recommended: yes, low value, do when `web/app.py` is next edited. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought.
- **Priority:** 3
- **Source says it needs:** Nothing. Shares files with other items (merge in this order, never two open together): `web/app.py`, `web/state.py`: AR5a (`state.py`), IN39.

**Proposal** (kind: move; risk: L; base class: no):

WEB-6.

**Now.** `web/app.py:123-265`: `create_app` is 143 lines; server state is
split over `app.state.lux` and six other attributes (`csrf`, `version`,
`flashes`, `nav`, `templates`, `runner`).

**Problem.** Two places to look for the server's state.

**Proposed.** `csrf`, `version`, `flashes`, `nav` on `AppState` with
`flash()` / `take_flash()` holding `FLASH_LIMIT`; `templates` and `runner`
stay on `app.state` (five tests patch them). The closures in `create_app`
stay (the FastAPI idiom).

**Benefit.** About 30 lines; flashes have methods.

**Risk: L.** CSRF handling must not change (`tests/test_web_security.py`,
`test_web_app.py:45`).

**Decision.** Optional; recommended: yes, low value, do when `web/app.py`
is next edited.

**Task** (Server state on `AppState` (move)):

**After.** None. Optional.

**Files and symbols.** `web/app.py`: `create_app`, `FLASH_LIMIT`.
`web/state.py`: `AppState`. `tests/test_web_app.py`.

**Confirm first.** `grep -n "app.state\.\(csrf\|version\|flashes\|nav\|templates\|runner\)" lux_pipeline/web -r`;
which tests patch which.

**Steps.** Tests first: `AppState.flash()` / `take_flash()` hold at most
`FLASH_LIMIT`. Then `csrf`, `version`, `flashes`, `nav` on `AppState`;
`templates` and `runner` stay on `app.state`.

**Must stay identical.** CSRF checks (`tests/test_web_security.py`); every
page.

**Docs.** `docs/web.md`.

**Not verifiable locally.** Nothing.

**Size.** About 30 lines. One hour.

### IN40. `lux build --dry-run` from the web is not an action

- **Ids:** `IN40` (assessment architecture; from WEB-7)
- **Status:** Awaiting Rob's decision: record a web dry run as an action, or write the exception down. Recommended: don't record it; the docs sentence only. Not approved as of 2027-01-02 (of this fragment only INF-1, ART-1, CLI-1 and STO-2 were approved). Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code" -- on hold until the web is rethought.
- **Priority:** 3
- **Source says it needs:** Nothing.

**Proposal** (kind: docs; risk: L; base class: no):

WEB-7.

**Now.** Every write or start route records through `actions.record`
except the two that start `lux build --dry-run`
(`web/api/commands.py:164-169`, `web/routers/commands.py:93-98`). Also:
`routers/counts.py:27` and `maintenance.py:30` record before a 409 can
refuse.

**Problem.** CLAUDE.md says anything a page changes goes through
`actions.record`; a dry run changes nothing, but the exception is not
written down.

**Proposed.** Either record the dry run, or say in `docs/web.md`'s Actions
paragraph that a dry run is not an action because it changes nothing.

**Benefit.** The rule and its one exception agree.

**Risk: L.**

**Decision.** Recommended: **don't record it**; the docs sentence only.
The record-before-409 ordering is cosmetic; leave.

**Task** (`lux build --dry-run` from the web is not an action (docs)):

**After.** None.

**Files and symbols.** `docs/web.md` (the Actions paragraph).
`web/api/commands.py`, `web/routers/commands.py` (read only).

**Confirm first.** The two dry-run routes do not call `actions.record`;
every other start or write route does (the table in
`struct-infra-web.md`).

**Steps.** One sentence in `docs/web.md`: a dry run changes nothing and is
not recorded. A test in `tests/test_web_security.py` that pins it (the
dry-run route writes no action) so the exception is deliberate.

**Must stay identical.** Everything.

**Size.** Twenty minutes. If Rob prefers recording: one `actions.record`
call in each route and a test.

### DUP-3.8. Library logic that lives in `cli/`, and the web's copies

- **Ids:** `DUP-3.8` (outstanding)
- **Status:** Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code": wait for that rethink before starting. Not yet proposed otherwise. Bullet 1 is STRUCT-A2b; bullet 2's counts half goes after DUP-3.6.
- **Priority:** unset
- **Source says it needs:** bullet 1 as STRUCT-A2b; bullet 2's counts half after DUP-3.6. Opus, tests only, for 2 to 5.

- **From:** `docs/duplication-2026-12-23.md` 3.8. Assessment items: SEC28
  ("inside duplication 3.8's streaming helper"); IN11 closes the
  artifact-rows bullet, IN29 the fake-`Namespace` bullet, IN36 the "replay
  and journey text" bullet; IN34 lands in 3.6 / 3.8.
- **Kind:** move
- **Status on 2026-12-25:** partly done. Done: the run-lifecycle helpers
  (`refuse_while_building`, `finish_file`, `free_prefix` and the rest) are
  methods in `progress.py` (#692). `cli/_services.py` is gone and
  `PostgresStorage.connection_settings` / `cache_defaults` are read through
  `storage/postgres/server.py` `PostgresServer` by `cli/initialize.py:300`,
  `cli/testinstall.py:169` and `web/api/dashboard.py:23` (#702).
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
     `cli/pg_tune.py:49-50`; the worker log format string and its two
     parsers (STRUCT-F2's `LogLine`); `pipeline_process_status.txt` in
     `cli/build.py:514` and `web/api/dashboard.py:15`; `run_summary` in
     `web/api/dashboard.py:40` and `web/api/runs.py:208` (STRUCT-F2); the
     `--from/--to` index arithmetic in `cli/build.py:337-338` and
     `cli/update.py:155-156` (belongs on `StepsHandler`, `cli/_steps.py`).
  Each numbered bullet is a PR of its own. Tests: `tests/test_web_*.py`
  (`test_web_security.py` covers every route that changes something),
  `test_cli_small_commands.py`.
- **Size:** M in total; about 200 lines; imports move.

### STRUCT-F2. `RunView` for the web's runs area, and `LogLine`

- **Ids:** `STRUCT-F2` (outstanding)
- **Status:** Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code": wait for that rethink before starting. Awaiting Rob's approval and Rob's answer: a class in a web area at all (recommended yes, for `runs` only; alternative: only move `LogLine` to `progress.py`).
- **Priority:** unset
- **Source says it needs:** Rob's approval and the answer.

- **From:** `docs/structure-2026-12-24.md` F2; tasks "F2. `RunView`". The
  log-line half is also the "worker log format" line of
  `docs/duplication-2026-12-23.md` 3.8 ("Smaller").
- **Kind:** move
- **Status on 2026-12-25:** not started
- **Now:** `web/api/runs.py` is about 28 module functions; the run-page
  ones pass `state`, `prefix`, `(run, now)` and `rows` between them:
  `log_dir(state)` (`:53`), `rel_prefix(state, prefix)` (`:60`),
  `full_prefix(state, rel)` (`:72`), `worker_rows(run, now)` (`:93`),
  `all_row(run, rows, now)` (`:118`), `link` (`:136`), `phase_strip`
  (`:145`), `current_link` (`:172`), `run_data(state, prefix, now,
  children)` (`:183`), `run_summary(state, run)` (`:208`), `log_data`
  (`:286`), `stdout_data` (`:333`), `timing_data` (`:340`). A second
  `run_summary(run)` is in `web/api/dashboard.py:40`. The log-line format is
  written twice (`log.py:185-186` `_driver_log_handler`, it was in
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
- **Size:** S.

### TODO-17b. The web UI's configuration page writes the record's own file, not a local override

- **Ids:** `TODO-17b` (outstanding)
- **Status:** Rob: "Don't work on any of the web security issues, we need to rethink the whole web piece of the code": wait for that rethink before starting. Awaiting Rob's yes, and whether local overrides become the web's default.
- **Priority:** unset
- **Source says it needs:** Rob's yes, and whether local becomes the web's default

- **From:** `docs/to-do.txt` E.17, second half ("the web UI config page writing local overrides")
- **Kind:** feature
- **Status on 2026-12-25:** not started
- **Now:** `web/routers/config.py:131` `path, warnings = ConfigRecords(cfgs).find(key).write(key, data)`: the record's file in the pipeline-configs checkout. `docs/web.md:287` "The configuration pages read and write the configuration records' own files". The shell has the other way: `lux config ... --local` (`cli/config.py:40-52`, `config_store.py:430` `change_local(key, patch)`), which CLAUDE.md makes the rule for a machine's own changes ("local overrides (`LUX_LOCAL_CONFIG`), never edits to the checkout").
- **To do:** tests first in `tests/test_web_config*.py` and a case in `tests/test_web_security.py` (every change goes through `web/actions.record`). On the record page, a choice "for this machine only" (the default when `LUX_LOCAL_CONFIG` is set): the save handler computes the merge patch between the stored record and what was typed (the helper `lux config set --local` uses: read `cli/config.py:295-332` and call the same `ConfigRecords` methods, do not copy them) and calls `change_local`; the page shows a record's local override and offers revert (`cli/config.py`'s `revert`). The diff endpoint (`web/api/config.py:319`) shows the record "with the local override". Docs: `docs/web.md` Configuration bullet and `:287`, `docs/modules.md` web sections.
- **Size:** about 120 lines and 6 tests
