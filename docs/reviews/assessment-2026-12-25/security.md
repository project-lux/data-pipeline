# Security (2026-12-25): review fragment

Proposals only. Nothing here is implemented, and nothing starts until Rob has
approved it. The tasks for implementing agents are in
`security-tasks.md`, with the same numbers. The index of the whole
assessment, with the register of items that appear in two fragments, is
`README.md` in this directory.

**Every finding is its own item**, to be approved or refused on its own: 47
items, SEC1 to SEC47 (SEC47 was added at assembly, with the recommendation
"don't"). Each names the reviewers' finding it answers (SW-, SC-,
S3-, WD-, ID-, QL-, SH-, AI-, SQL-, CF-, UP-, EN-, LG-, F-). Where two
approved items touch the same lines the tasks file says which may share a PR;
approval is per item all the same.

Paths are relative to `lux_pipeline/` unless they start with `docs/`,
`tests/` or `pipeline-configs/`. Line numbers are from `origin/main` at
f3e9c633 and will move; #700 (`CommandSpec`/`Option`) has since renamed the
`_introspect` functions SEC4 names (noted there).

## Summary

**What was reviewed.** Two reports: the web UI and CLI entry (`sec-web.md`,
SW-1 to SW-11) and the core (`sec-core.md` with three supporting reports:
SQL, the credential-bearing integrations, the infrastructure edges), plus two
side findings of the Wikipedia review (F1, F3), and the items left open by
the 2026-11-25 scan. Every finding below was re-read at the lines quoted;
QL-2 is the one marked SUSPECTED. Corrections to the reports are listed
below.

**No H.** Nothing found lets someone outside Yale run code, read a
credential, or write to Wikidata, S3 or the idmap. No record content reaches
a shell, an `import`, SQL text, an XML entity or a file name outside its
cache. The M findings are all "someone already trusted for one thing gets
more than that thing": a writer to a Yale bucket, an editor of the Sheet, a
unit's feed, a local account on the build server, a development machine with
production's alias.

**All items are fixes** (behaviour changes on purpose), except SEC47, which
proposes no change. None changes a record
a build makes, except SEC10, SEC11 and SEC43 under a configured limit (said
there). SEC3's and SEC43's first parts contain a **move** (said there).

**Count.** 47 items: 7 at priority 1, 13 at priority 2, 27 at priority 3.
Three touch lines another fragment also has an item for (the register is
in `README.md`): SEC4 and SEC26 are kept and the architecture fragment's
IN38 is their duplicate; SEC43b's measurement is the one run for IS13
(#25) and BUG53; SEC43a's set change is also in the structure fragment's
P3. SEC19's VIAF site is also BUG38's timeout.

| # | Item | Finding | Sev | Pri | Risk | Base class | Config |
|---|---|---|---|---|---|---|---|
| SEC1 | The Wikidata sender validates plan rows and the pointer | WD-1 | M | 1 | L | no | no |
| SEC2 | An S3 key stays below the download directory | S3-1 | M | 1 | L | **yes** (`Transfer`) | no |
| SEC3 | The idmap backup pointer is guarded by host | ID-1 | M | 1 | L | **yes** (`BaseUploader`) | no |
| SEC4 | The web runner refuses option-shaped values; no abbreviations | SW-1 | M | 1 | L | no | no |
| SEC5 | Completion never expands a configuration name | SW-2 | M | 1 | L | no | no |
| SEC6 | The feed walk stays on the feed's host, with a timeout | SC-1 | M | 1 | L | no | no |
| SEC7 | `lux serve` always has a token | SW-5 | M | 1 | M | no | no |
| SEC8 | The QLever token is not logged or put in a URL | QL-1 | M | 2 | L | no | no |
| SEC9 | The reference graph's port: loopback check | QL-2 | M (SUSPECTED) | 2 | L | no | no |
| SEC10 | `maxGrowth` and a per-tab diff for the Sheet | SH-1 | M | 2 | M | no | **yes** (pc) |
| SEC11 | A confidence floor and canonical check for AI links | AI-1 | M | 2 | M | no | **yes** (pc value) |
| SEC12 | The web token leaves URLs and argv | open since 2026-11 | M | 2 | M | no | no |
| SEC13 | A feed item's id is checked before it is a line | SC-2 | L | 2 | L | no | no |
| SEC14 | `WmFetcher` says who it is | F1 | M | 2 | L | no | no |
| SEC15 | Secrets are not written to records or shown | CF-1 | L | 2 | L | no | no |
| SEC16 | `*Class` paths resolve inside `lux_pipeline` only | CF-2 | L | 2 | M | no | no |
| SEC17 | A configuration check does not import outside the package | SW-3 | L | 2 | L | no | optional |
| SEC18 | Fetch redirects stay on the host; a record has a size limit | SC-3 | L | 2 | L | in DUP-3.2 | optional |
| SEC19 | Every HTTP call has a timeout | SC-4 | L | 2 | L | in DUP-3.2 | no |
| SEC20 | The base `Fetcher` names itself and retries | F3 | L | 2 | L | in DUP-3.2 | no |
| SEC21 | A `--file` Wikidata send is checked against the latest plan | WD-3 | L | 3 | L | no | no |
| SEC22 | `Retry-After` has a ceiling | WD-2 | L | 3 | L | no | no |
| SEC23 | `BotEdits` reads only Wikidata's API | WD-4 | L | 3 | L | no | no |
| SEC24 | `lux upload --dry-run` for Wikidata edits | WD-5 | L | 3 | L | no | no |
| SEC25 | `FileUploader.directory()` checks its path | UP-1 | L | 3 | L | uses SEC2's | no |
| SEC26 | The web token is not handed to runs | SW-8 | L | 3 | L | no | no |
| SEC27 | A local override's key is checked | SW-4 | L | 3 | L | no | no |
| SEC28 | The health stream has a limit and notices a closed client | SW-6 | L | 3 | L | in DUP-3.8 | no |
| SEC29 | Cancel checks the pid is the run | SW-7 | L | 3 | L | no | no |
| SEC30 | The build page follows a step through `full_prefix` | SW-10 | L | 3 | L | no | no |
| SEC31 | `ArtifactCache` closed on two web paths | SW-11 | L | 3 | L | no | no |
| SEC32 | `CREATE DATABASE` composed with `sql.Identifier` | SW-9 = SQL-2 | L | 3 | L | no | no |
| SEC33 | `pg-tune --idmap-table` validated | SQL-1 | L | 3 | L | no | no |
| SEC34 | The caches' key column is allow-listed | SQL-3 | L | 3 | L | no | no |
| SEC35 | `pg-tune`'s printed psql lines quote the database | SQL-4 | L | 3 | L | no | no |
| SEC36 | Google credential files must be private | SH-2 | L | 3 | M | no | no |
| SEC37 | A readable `.env` holding a secret is reported | EN-1 | L | 3 | L | no | no |
| SEC38 | No bare `except:` around network and record handling | SC-5 | L | 3 | L | part in DUP-3.2 | no |
| SEC39 | A download has a byte limit | SC-6 | L | 3 | L | no | **yes** (new key) |
| SEC40 | rsync: `--` before the source; `options` retired | SC-7 + open | L | 3 | L | no | **yes** (key retired) |
| SEC41 | `git clone --` | open since 2026-11 | L | 3 | L | no | no |
| SEC42 | Fetch templates over https | open since 2026-11 | L | 3 | L | no | **yes** (pc values) |
| SEC43 | The collector's crawl is bounded | SC-8 | L | 3 | M | no | no |
| SEC44 | The `activitystreams` source's bare template is explained | SC-9 | L | 3 | L | no | pc text only |
| SEC45 | An LMDB input is documented as trusted | SC-10 | L | 3 | L | no | no |
| SEC46 | One merger event message is shortened | LG-1 | L | 3 | L | no | no |
| SEC47 | A compressed member of a dump is inflated whole (**don't**) | core report, "cost" | L | 3 | M | no | no |

### Corrections to the reports

- `sec-core.md` SC-4 calls `process/utils/mapper_utils.get_wikidata_qid`
  dead code with no caller. It has one: `sources/fast/mapper.py:12, 126`.
  The Wikipedia review (F2) is right. fast is unconfigured, so the function
  is dormant, not dead: it stays with the decision on fast and is not
  deleted by any item here.
- SC-2 says `CONTROL_CHARS` is a module constant of
  `process/identity_resolver.py` to be moved. It is already in
  `config.py:28` and imported by the resolver (`identity_resolver.py:63`).
  Nothing moves; SEC13 imports it.
- CF-2 says "all 60 live values are package paths". There are 144 `*Class`
  values in pipeline-configs `subs/` and `system/`: 34 written
  `lux_pipeline.…` and 110 in the short form (`sources.…`, `process.…`,
  `storage.…`). All are package paths, so SEC16's conclusion stands.
- The duplication list's 3.2 listed `WmFetcher`'s browser User-Agent as a
  "deliberate difference to keep". SEC14 asks Rob to reverse that, and
  DUP-3.2 (step 6) is already written that way.
- The brief asked about LLM calls. This repository makes none:
  `artifacts/ai.py` reads rows chai-engine wrote to its own Postgres
  (`LUX_CHAI_DSN`). No API key, model or prompt is here; the prompt-injection
  question is one hop away and is SEC11.
- The 2026-11 note about the oclc index loader's `os.system` sort is
  obsolete: that code is gone (`grep -rn "os.system\|shell=True"
  lux_pipeline` finds nothing). Close it.

### Known and accepted (2026-11-25), not proposed again

| Item | State |
|---|---|
| Backups, logs and run directories have umask-default permissions | accepted by Rob; no new evidence |
| `lux restore` trusts the paths in a manifest | accepted by Rob; no new evidence |
| Redis; `run-all2.sh` | unused; not reviewed |
| The oclc `os.system` sort | gone; close |

Still open from that scan and proposed here with a sharper fix: the web
token in URLs, GET login, `ps`, no TLS (SEC12); `pg-tune --idmap-table`
(SEC33); argparse abbreviations (SEC4: there is now a concrete bypass);
pipeline-configs fetching LC and Wikipedia over http (SEC42); the rsync
`options` pass-through (SEC40); `git clone` without `--` (SEC41).

---

## What a malicious upstream record can do

A record is a dump line, a harvested or fetched document, a Sheet row or a
chai row. Three facts bound it. A build never goes to the network
(`allow_network: false` in the live system record; `Fetcher.__init__`,
`process/base/fetcher.py:17`), so in `lux build` a record's URIs reach the
caches, the indexes and the idmap, never a socket. Download URLs, mirrors,
S3 prefixes and `*Class` paths come from configuration only. What a record
controls is its identifier and its `equivalent` URIs.

| # | What | How far | Item |
|---|---|---|---|
| 1 | **Become identity.** `equivalent: [<another source's URI>]` is an assertion the resolver reads; with no different-from against it, the two are one entity under a published YUID. No bug needed. | By design for an authority or a unit. A Sheet row or a chai `sameAs` row does the same with fewer checks. | SEC10, SEC11 |
| 2 | **Make the bot write on the wrong Wikidata item.** A wrong Q-id in `equivalent` puts LUX's id on that item in the next plan. | Bounded by `maxChange` (0.25) and the review kinds. The value is always an idmap-minted YUID; a record cannot choose value or property. Only the S3 plan directory controls edits freely. | SEC1 |
| 3 | **Reach the network, in a harvest only.** The feed chooses every page URL; the answer is stored in Postgres as a "page". A fetched authority can redirect the fetcher off its host. A stalled host holds a worker for ever. | `lux harvest`, `lux refetch`. On EC2 with IMDSv1, the metadata address answers JSON. | SEC6, SEC18, SEC19 |
| 4 | **Write outside `dumps_dir`.** An S3 key with `..` under a synced prefix. | Needs write on a Yale bucket. | SEC2 |
| 5 | **Forge a harvest line.** A feed item id with a newline is two identifiers in the phase-1 list: a record the feed never named is fetched, stored or deleted. | That feed's own source only. | SEC13 |
| 6 | **Cost.** Tens of thousands of `equivalent`s: that many cache reads and an O(n²) scan. A decompression bomb in a dump: the memory of one worker. A huge `Retry-After`: the sender sleeps. A mirror that never stops sending: a full disk. An open QLever port: a free DoS. | One run. | SEC43, SEC47 (don't), SEC22, SEC39, SEC9 |

What it cannot do, as far as the reports read: execute code (no `eval`,
`pickle`, `yaml.load` or shell on record data), write SQL, write to S3 or
Wikidata directly, read a credential, name a file outside its cache
(`storage/cache/filesystem.py:139` turns `/` into `___`; the Postgres caches
refuse control characters), expand an XML entity (`safe_xml`), or delete a
YUID. Archives are never extracted to disk (`loader.py:423-443`).

## Credentials inventory

| Secret | Read from | Sent to | Protection | In argv, env or logs? | Item |
|---|---|---|---|---|---|
| Postgres password (`LUX_PG_PASSWORD`) | `.env` (`./.env`, then `~/.lux/default.env`) | psycopg2 connection | 0600 by `write_private`; refused if another owner or group/other-writable; a 0644 file is read silently | Not argv. Inherited by every child and Ray worker. Never logged. Written into `caches.json` by an install with no `.env`; printed by `lux config show caches` and the web config page | SEC15, SEC37 |
| chai DSN (`LUX_CHAI_DSN`) | `.env` | chai's Postgres | as `.env` | `made_from` keeps the variable's name only | SEC37 |
| QLever access token | `indexes_dir/refgraph/access_token`, the Qleverfile (both 0600) | local `qlever-server` | 0600 files | `qlever-server -a <token>` in `ps`; echoed into driver.log, the console and the web run view; a URL parameter on every update | SEC8 |
| AWS credentials | boto3 chain or `LUX_AWS_PROFILE` | S3 | `~/.aws` or the instance role; never in config | only the method, at info | - |
| Wikidata bot password | `~/.lux/wikidata-bot.json` | `www.wikidata.org/w/api.php`, POST body | refused unless private (`process/network/wikidata.py:273-277`) | no | - |
| Google OAuth client, user token, service-account key | `~/.lux/google-*.json`; `LUX_GOOGLE_SERVICE_ACCOUNT`; old names in `data_dir` | Google OAuth, Sheets v4 (read-only scope) | token written 0600; client file and an existing token not mode-checked; a readable key is a warning only | the account's email at info | SEC36 |
| Web UI token | `--token`, `LUX_WEB_TOKEN` | the browser | none when absent on loopback | `ps`; `?token=` in URLs and the access log; handed to every run the web starts | SEC7, SEC12, SEC26 |
| Machine alias, idmap update token, hostname | `.env`, the idmap | the S3 pointer `latest-idmap.json` | not secrets; the alias is all that separates machines | in the pointer | SEC3 |

---

## Priority 1

### SEC1. The Wikidata sender validates plan rows and the pointer (priority 1)

> **Approved** (Rob, 2026-12-25), with an addition: the plan is also **signed**. The bucket policy exists but may change, and the code acts on the plan. An HMAC-SHA256 over every plan file's SHA-256, the plan directory's name and the pointer token goes in a new signature file beside `plan.json`. The key is one per upload record at `~/.lux/keys/<upload>.key` (0600), made by the signing side (the build server) and copied to the sender VM. An unsigned plan is refused unless `--allow-unsigned` is given; a wrong signature is always refused. The same signing covers the idmap backup (with its own key, which never goes on the VM). State: in progress: branch `signed-uploads` (paused under the one-agent rule).

Finding WD-1 (M). A **fix**.

**Now.** `LuxIdUploader.fetch_latest` (`sources/wikidata/uploader.py:655-670`)
reads `latest-plan.json` from S3 and uses it unchecked:
`here = os.path.join(fetched, latest["plan"])`, then
`transfer_for(latest["url"], self.configs).download(...)`. `read_plan`
(`:213-223`) checks the header row only:
`items.setdefault(row[0], []).append(tuple(row))`. `check_files` compares
`plan.tsv` with the size and md5 in `plan.json`, a file in the same
directory; the pointer's `token` comes from the same writer. The transfer
checks `action` alone (`process/network/wikidata.py:380`).

**Problem.** Three files one writer controls vouch for each other. Anyone
who can `PutObject` under `wikidata/prod/` makes Yale's bot account add any
string as P13591 to any item or, with `--remove`, strip any P13591. The
pointer's `plan` can name a directory outside `fetched/`, and its `url`
another bucket.

**Proposed.**
- `LuxIdPlans.read_plan` validates every row and raises `ValueError` with
  the line number: five cells; item matches `QID.fullmatch` (the module's
  own pattern, `:37`); action in `WikidataTransfer.ACTIONS`; `old` and `new`
  each empty or a LUX id. The LUX id rule is a new `LUX_ID` pattern beside
  `LUX_ID_PROPERTY` in `sources/wikidata/base.py`, written from what
  `LuxIdPlanner` writes.
- `LuxIdUploader.fetch_latest` refuses a pointer whose `plan` does not match
  `plan-\d{8}T\d{6}Z` (the planner's `f"plan-{now:%Y%m%dT%H%M%SZ}"`, `:509`)
  or whose `url` does not start with `self.plans_url()`.

**Benefit.** A tampered plan directory stops the sender with a message
naming the row, in place of edits under Yale's name.

**Risk: L.** No build output. A plan the planner really writes must still
pass: the test reads one made by `LuxIdPlanner` in the same test.

**Decision.** (1) Approve. (2) Outside the repository, and the real
control: a bucket policy that lets only the production role write
`wikidata/prod/`. `docs/wikidata-ids.md:168-169` assumes one; nothing
records it. Recommend: Rob confirms the policy exists and the doc names it.

### SEC2. An S3 key stays below the download directory (priority 1) **BASE CLASS**

> **Approved** (Rob, 2026-12-25), as written (`Transfer.path_problem` on the base class). State: queued: branch `sec2-s3-paths`.

Finding S3-1 (M). A **fix**.

**Now.** `S3Transfer.listing` (`process/network/s3.py:300`):
`rel = o["Key"][len(base):]`. The download joins it:
`path = os.path.join(dest, rel)` then
`Path(path).parent.mkdir(parents=True, exist_ok=True)` (`:384-386`).

**Problem.** A key `prefix/../../home/lux/x` under a prefix the pipeline
syncs is written outside `dest`. It applies to every `s3` source entry (the
ILS and ArchivesSpace exports in `lux-prod`) and to the Wikidata plan
fetch. Include globs do not help: `matches_any` (`process/utils/io.py:72-76`)
matches the file name alone. Needs write access to a Yale bucket.

**Proposed.** `Transfer.path_problem(rel)`, a classmethod on
`process/network/base.py:Transfer`: a message when `rel` is absolute, has a
`..` or empty segment, a backslash or a NUL; else None. `S3Transfer.listing`
raises on a key that fails it (raise, not skip: a tampered prefix should
stop the download).

**Benefit.** No listing can name a path outside the directory it was given.
SEC25 uses the same rule for uploads.

**Risk: L.** No build output. A bucket holding a key with `//` would now
stop its download: none is known.

**Decision.** Approve the classmethod on `Transfer` (**BASE CLASS**: one
added method, no signature changes). Alternative: a function in
`process/utils/io.py` beside `is_ignored_name`. Recommend the classmethod:
both users (here and SEC25) are transfers' paths.

### SEC3. The idmap backup pointer is guarded by host (priority 1) **BASE CLASS**

> **Approved** (Rob, 2026-12-25), as written: the host check, and `check_canonical` moved to `BaseUploader`. Decision 3: no `LUX_CANONICAL_IDMAP` requirement for the idmap upload (the recommendation). State: queued after SEC1 (same files).

Finding ID-1 (M). A **fix**, with one **move**.

**Now.** `IdmapBackupUploader.finish` (`process/base/uploader.py:600-614`)
writes `latest-idmap.json` with `"machine": machine_alias, "host":
socket.gethostname()`. `stale()` (`:638-652`) reads back only
`change_marker`: `if marker != latest.get("change_marker")`. The
destination's `{machine}` is `LUX_MACHINE_ALIAS`, a free string in each
`.env`. `LuxIdPlans.check_canonical` (`sources/wikidata/uploader.py:166-178`)
requires `LUX_CANONICAL_IDMAP` in the machine's own environment; the idmap
uploader has no such guard.

**Problem.** A development `.env` copied from production, then `lux upload
--type idmap`, replaces the disaster-recovery pointer with a throwaway
idmap. The build's "refuses without `--force`" is the stale check, not a
role guard.

**Proposed.**
- `IdmapBackupUploader.uploads_from` reads `latest()`. When a pointer exists
  and its `host` differs from this machine's, it refuses; `--force` takes
  over, logged at warning with both hosts. No pointer (first backup):
  allowed.
- `check_canonical` moves from `LuxIdPlans` to `BaseUploader`, body
  unchanged (the **move**), so one definition of "the canonical machine"
  exists for both uploaders. Whether the idmap uploader calls it is
  decision 3.

**Benefit.** Overwriting production's pointer takes a deliberate `--force`.

**Risk: L.** No build output. A production machine that is replaced (new
host) needs `--force` once: said in `docs/rebuild.md`.

**Decision.** (1) Approve the host check. (2) **BASE CLASS**: move
`check_canonical` to `BaseUploader`. (3) Should `lux upload --type idmap`
require `LUX_CANONICAL_IDMAP` too? That would stop databox_dev backing up
its own idmap under its own alias, which is harmless and used for restore
tests. Recommend: no; the host check is the guard.

### SEC4. The web runner refuses option-shaped values; no abbreviations (priority 1)

Finding SW-1 (M), and the argparse-abbreviation item open since 2026-11.
A **fix**.

**Now.** `Runner.argv_for` and `Runner.dry_run` (`web/runner.py:85-93,
160-166`): `if a.split("=", 1)[0] in FORBIDDEN`, an exact-spelling list
(`:47`). The parsers are built with argparse's default `allow_abbrev=True`
(`cli/_entry.py:36, 107`; `cli/_handler.py:196`; `cli/_introspect.py:118`).

**Problem.** A positional form value `--my-w=0`, `--deb` or `--back`
reaches the child as `--my-worker 0`, `--debug`, `--background`. The web
reviewer ran it: all three pass `argv_for` and parse. `--my-w=0` runs the
command as one slice with no `run.json` (the run cannot be cancelled or
adopted); `--back` makes the child restart itself detached and untracked.
`docs/web.md:335` says these "never come from a form".
`tests/test_web_runner.py:101` tests exact spellings only.

**Proposed.**
- `Runner.check_tail(spec, tail)`, called by `argv_for` and `dry_run`: a
  token starting with `-` must be a flag of the command's spec (after #700:
  `CommandSpec.listed(name)`, an `Option`'s `flags`) and not in `FORBIDDEN`;
  a value that starts with `-` is refused. So no value parses as an option,
  whatever argparse accepts.
- `allow_abbrev=False` on the four parsers.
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
`check_tail` is that one refusal, and IN38 is marked a duplicate of this
item and SEC26.

### SEC5. Completion never expands a configuration name (priority 1)

> **Approved** (Rob, 2026-12-25), high priority, as written. Decision 2 (refusing such keys at load) is not part of it. State: **PR #705**.

Finding SW-2 (M). A **fix**.

**Now.** `cli/completion.py:461`:
`COMPREPLY=($(compgen -P "$prefix$head" -W "$words" -- "$cur"))`, with
`$words` from `lux completion --names KIND`. `names()` (`:311-327`) returns
record keys, source, map, artifact and upload names as the stores hold them:
file names, which `config_store.KEY_RE` governs on writes through `lux
config` only. `set -- $1` (`:422`) splits and globs unquoted.

**Problem.** `compgen -W` expands each word. A configuration file named
`$(...)` runs in the operator's shell on Tab. The reviewer ran it:
`compgen -W '$(touch marker)'` created the file. The route in is a file in
pipeline-configs (a merged PR, a local override directory).

**Proposed.**
- `completion.names()` returns only names matching `config_store.KEY_RE`.
- In the script, `_lux_value` matches configuration names itself under
  `set -f` (`for w in $words; do [[ $w == "$cur"* ]] && COMPREPLY+=(...)`)
  and no longer hands them to `compgen -W`. The `compgen -W` calls over the
  script's own constants (`$_lux_commands`, options: `:515, 519`) stay: they
  are built with `shlex.quote` from the parsers.
- `set -- $1` under `set -f`, restored after.

**Benefit.** Tab never evaluates anything from a configuration store.

**Risk: L.** No build output. A name with a character outside `KEY_RE`
stops being offered (none exists).

**Decision.** (1) Approve. (2) Separately: should `Config` refuse a record
whose key fails `KEY_RE` at read? It closes the class of problem (SEC27 is
the same class) but a configuration with an odd key stops loading.
Recommend: an error in `lux config check` first, a refusal at load only
after the live configuration checks clean; not in this item.

### SEC6. The feed walk stays on the feed's host, with a timeout (priority 1)

> **Approved** (Rob, 2026-12-25), high priority, **amended**. The walk stays within the collection URL's **registrable domain** (Public Suffix List, the `publicsuffixlist` package), not its exact host: `as.example.co.uk` may page to `data.example.co.uk`, but never to any other `.co.uk`. Timeouts: 10s to connect; 120s with no answer for a collection, page or OAI-PMH list, 30s for a record; a timed-out collection or page is retried twice (after 10 and 30 seconds). State: **PR #706**.

Finding SC-1 (M). A **fix**.

**Now.** `HarvestProtocol.fetch_json` (`process/base/harvester.py:194-200`):
`resp = self.session.get(uri)`, no timeout. `fetch_collection` (`:340`):
`self.page = coll["last"]["id"]`. `fetch_page` (`:353-376`) fetches
`self.page`, writes whatever came back to the page cache
(`self.page_cache[self.page] = page`) and takes the next URL from
`page.get("prev", {"id": ""})["id"]`. `PmhProtocol.fetch_pmh` (`:272`):
`resp = self.session.get(uri)`, no timeout.

**Problem.** A compromised or spoofed unit feed, or a mistyped `lux harvest
--endpoint`, points the harvester at any address the build server can
reach, and the JSON answer lands in Postgres as a "page". On EC2 with
IMDSv1, `http://169.254.169.254/latest/meta-data/iam/security-credentials/<role>`
answers JSON. A stalled host holds the walk for ever.

**Proposed.**
- `HarvestProtocol.same_origin(url)`: scheme and host of `url` equal those
  of the collection URL the walk began with (`urllib.parse.urlsplit`).
  `fetch_page` and the OAI resumption URL check it; an off-host URL is
  logged at error and ends the walk. The origin is the collection URL's
  host, not the namespace's (Getty's feeds are on `data.getty.edu`, its
  records on `vocab.getty.edu`).
- A timeout on both protocols' requests, `(10, 120)`, as
  `sources/japan/harvester.py:46` has.

**Benefit.** The harvester goes only where the configured feed lives, and
gives up on a dead host.

**Risk: L.** Harvest only; no build output. A feed that pages across hosts
would stop at the first page: the task checks every live feed's `last` and
`prev` hosts on databox_dev before merge.

**Decision.** (1) Do this now, ahead of DUP-3.2, or inside it?
`sec-core.md` suggests together. Recommend now: it is the one M among the
HTTP findings, it is about 40 lines in one file, and DUP-3.2 is a large item
with no date; DUP-3.2 then moves the two checks into its `request()` hook.
(2) An optional `harvest_hosts` list on a source, for a feed that
legitimately pages across hosts: recommend not adding it until one exists.
(3) Operational: require IMDSv2 (hop limit 1) on the build servers'
instances; it removes the worst target whatever the code does.

### SEC7. `lux serve` always has a token (priority 1)

Finding SW-5 (M). A **fix**.

**Now.** `web/security.py:131`: `if not token or is_open(request.url.path):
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

---

## Priority 2

### SEC8. The QLever token is not logged or put in a URL (priority 2)

> **Approved** (Rob, 2026-12-25), **amended**: `lux initialize` makes the local reference graph's token (`QleverStorage.token()` already writes `<refgraph_dir>/access_token`, 0600, on first use; initialize asks for it up front). An external QLever instance's token is its operator's; the pipeline only reads it. Proposed to Rob, not yet decided: a fresh token at every `QleverStorage.start()` (not when already running), so a token seen in `ps` or a log stops working at the next restart. State: approved; not implemented.

Finding QL-1 (M). A **fix**.

**Now.** `storage/qlever/base.py:331` writes `ACCESS_TOKEN = {self.token()}`
into the 0600 Qleverfile. `_run` (`:346-361`) logs every output line:
`logger.info(f"qlever: {line}")`; qlever-control 0.6.0 echoes the
`qlever-server ... -a <token>` command line it starts. `SparqlClient.update`
(`:105-106`) sends `params={"access-token": token}`.

**Problem.** The token is in driver.log, the console and the web run view,
and in a URL. It is also in `ps` (qlever-control's argv, not ours).

**Proposed.** `_run` replaces the token with `***` in each line before
logging. `SparqlClient.update` sends `Authorization: Bearer <token>` in
place of the parameter. `docs/refgraph.md` says `ps` shows the token to
local users.

**Benefit.** The token stops appearing in logs the web UI serves.

**Risk: L.** No build output. The bearer header must be verified against
the installed `qlever-server` on databox_dev; if it is refused, keep the
parameter and redact only.

**Decision.** Approve. DUP-3.3 (`SparqlClient` moved onto the HTTP
client) must keep the header: its task gains that line.

### SEC9. The reference graph's port: loopback check (priority 2)

Finding QL-2 (M, **SUSPECTED**: the binary's bind behaviour was not
verified). A **fix**.

**Now.** `storage/qlever/base.py:330`: the Qleverfile's `[server]` has
`PORT = {self.port()}`, taken from `refgraph_url` (`:176-178`), and no bind
address.

**Problem.** If a native `qlever-server` listens on all interfaces (its
default, as far as the reviewer could tell offline), queries need no token,
and one query may run 600 s over a 900M-triple index. A build server
reachable from campus then has an open SPARQL endpoint and a trivial DoS.

**Proposed.** `lux refgraph check` reports a `refgraph_url` whose host is
not loopback as a warning. `docs/refgraph.md` says the port must be
firewalled. If qlever-control has a bind option, the Qleverfile sets
`127.0.0.1`.

**Benefit.** The exposure is either closed or stated where an operator
reads it.

**Risk: L.** No build output.

**Decision.** (1) Someone checks on databox_dev and production which
address `qlever-server` is bound to (`ss -ltnp`) and whether the security
group closes the port: that settles whether this is a finding. (2) A
non-loopback `refgraph_url`: warning or refusal? Recommend warning (a
QLever on another host is a legitimate layout).

### SEC10. `maxGrowth` and a per-tab diff for the Sheet (priority 2)

> **Approved** (Rob, 2026-12-25), as written: `maxGrowth` (optional, catalogued, pipeline-configs companion), 0.25 on the Sheet's artifact records to start, after the row counts are checked; the per-tab diff in `made_from`. State: approved; not implemented.

Finding SH-1 (M, design). A **fix**.

**Now.** `ArtifactCache.publish` (`artifacts/cache.py:773-781`): `if not
force and rows is not None and before and rows < before * (1 - shrink):
raise ShrinkError`. Growth and substitution are unguarded. The Sheet's tabs
become `equivs`, `diffs`, entity judgments and record fixes, including
`WHOLE_RECORD = "/"` deletes (`artifacts/stores/record_fixes.py:35`).

**Problem.** Whoever can edit the Google Sheet merges, splits, retypes or
deletes records in the next build with no review step in the pipeline; the
Sheet's sharing list is the whole access control. Rows cannot reach code or
SQL (cells arrive computed, fix ops are allow-listed, pairs must be two
non-LUX URIs in configured namespaces); the exposure is identity.

**Proposed.**
- `maxGrowth` (a share; default none, so nothing changes until set) beside
  `maxShrink` in `ArtifactCache.publish`, raising a `GrowthError` that
  `--force` overrides; catalogued in `config_schema.py`. pipeline-configs
  sets it on the Sheet's artifact records.
- `SheetArtifact.generate` logs per tab "N added, M removed" against the
  published file and records the counts in `made_from`.

**Benefit.** A bulk change to identity from the Sheet stops and names its
size; a small one is logged as a diff someone can read.

**Risk: M.** With the key set, a large legitimate curation batch refuses
until `--force`. With it unset, no change. What a row does is unchanged.

**Decision.** (1) Approve `maxGrowth` (a new optional key, companion PR).
(2) Its value for the Sheet: recommend 0.25 to start, checked against the
last three months' row counts (to be measured). (3) DUP-3.10's
"sheets question" still waits for Rob; this item touches
`SheetArtifact.generate` and `publish` only and does not prejudge it.

### SEC11. A confidence floor and canonical check for AI links (priority 2)

> **Approved** (Rob, 2026-12-25): `minConfidence` **0.75** to start, to be raised later (the implementer confirms chai's confidence is on a 0-1 scale first); `maxGrowth` 0.5 for `ai_links` (the recommendation); the `left_out` check. State: approved; not implemented.

Finding AI-1 (M). A **fix**.

**Now.** `artifacts/ai.py:818-820` (`at_confidence`): `if floor is None:
return list(values)`. pipeline-configs `ai_links.json` has
`"minConfidence": null`. `artifacts/ai_links.py:31-61` turns every current
`sameAs` row chai stores into an `equivs` pair. Checked today: the subject
is a canonical non-LUX URI in a configured namespace, `other` matches
`^https?://`, `confidence` is a number.

**Problem.** No confidence floor, no cap on pairs added per pull, no check
that `other` is canonical. A prompt-injected reply chai's model follows and
stores as a `links` row, a chai bug, or anyone with write on chai's tables
merges two source records in the next build, unless a curator's
different-from exists (`artifacts/stores/pairs.py:66-70`).

**Proposed.** (1) pipeline-configs sets `minConfidence` on `ai_links` (the
key exists). (2) SEC10's `maxGrowth` set on `ai_links`. (3)
`AiResults.problem` lets a processor leave out a non-canonical `other` at
pull (`left_out`), not at compile.

**Benefit.** A burst of AI pairs stops; a low-confidence one never reaches
reconcile; a malformed one is counted where it arrives.

**Risk: M.** `minConfidence` changes which AI pairs reach reconcile, by
configuration; visible in `lux artifact`'s summary.

**Decision.** (1) The `minConfidence` value: Rob's, with William; chai's
scale needs stating first. (2) `maxGrowth` for `ai_links`: recommend 0.5 to
start. (3) Approve the `left_out` check. Depends on SEC10 for (2) only.

### SEC12. The web token leaves URLs and argv (priority 2)

Open since the 2026-11-25 scan (token in URLs, GET login, `ps`, no TLS).
A **fix**.

**Now.** `require_token` accepts `request.query_params.get("token")` on
every route (`web/security.py:136`); the `remember_token` middleware sets
the cookie from it (`web/app.py:184-194`); `GET /login?token=` does too
(`:170-179`). `lux serve --token SECRET` (`cli/serve.py:47`) is in `ps`.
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

**Decision.** (1) Approve the `/login`-only query. (2) `--token-file` in
place of `--token`: recommend yes; with SEC7 a hand-chosen token is rare.
(3) TLS stays out of scope: recommend yes.

### SEC13. A feed item's id is checked before it is a line (priority 2)

> **Approved** (Rob, 2026-12-25), as written: the id check, and ids outside the source's namespace skipped too, once a databox_dev harvest of each unit shows none exists. State: approved; not implemented.

Finding SC-2 (L). A **fix**.

**Now.** Phase 1 writes ids raw (`process/base/harvester.py:650`):
`fh.write(f"{r}\t{records[r]}\n")`. Phase 2 reads them back
(`:669`): `(ident, dt) = line.strip().split("\t")`, and applies them,
including `self.process_change("delete", ident, {}, dt)` (`:689`). An id
outside the namespace is kept whole (`uri.replace(self.namespace, "")`).

**Problem.** A feed item id with a newline forges a line: a record the feed
never named is fetched, stored or deleted from that source's caches.

**Proposed.** `ASProtocol.process_items` skips (log, `continue`) an item
whose id has a control character, using `config.CONTROL_CHARS` (the rule
the identity resolver already applies).

**Benefit.** One id is one line.

**Risk: L.** Harvest only. No real id has a control character.

**Decision.** (1) Approve. (2) Should an id that does not start with the
source's namespace be skipped too? Recommend yes, after a databox_dev
harvest of each unit shows none exists; a unit whose ids are legitimately
elsewhere would lose them.

### SEC14. `WmFetcher` says who it is (priority 2)

> **Approved** (Rob, 2026-12-25), folded into DUP-3.2: no PR of its own. With `HttpClient` the base fetcher sends `USER_AGENT`, but `origin/network-clients` keeps a browser `user_agent` class attribute on `WmFetcher`; DUP-3.2's PR 2 (fetchers through `HttpClient`) deletes that override and carries this item's tests and the ten-record check. A one-line fix first only if a Wikimedia refetch is planned before then. State: approved; waits on DUP-3.2.

Finding F1 (M). A **fix**.

**Now.** `sources/wikimedia/fetcher.py:9-11`:
`self.session.headers["User-Agent"] = "Mozilla/5.0 (Macintosh; ...)
Chrome/148.0.0.0 Safari/537.36"`. The fetcher is disabled
(`self.enabled = False`); `lux refetch` turns it on.

**Problem.** Wikimedia's User-Agent policy asks for `<client>/<version>
(<contact>)` and names spoofed browser agents as grounds for blocking. An
identified client gets 200 requests a minute, a generic one 10. A block
would fall on Yale's addresses, which the Wikidata bot also uses.

**Proposed.** `WmFetcher` sets `process.base.downloader.USER_AGENT`, as
`WikidataApi` and the Japan harvester do.

**Benefit.** `lux refetch --source wikimedia` is within policy.

**Risk: L.** No build output (the datacache is filled from the dump). If
the API answered differently to a browser agent, refetched records could
differ: ten are compared on databox_dev.

**Decision.** Approve, which reverses the duplication list's "deliberate
difference to keep" for this fetcher; DUP-3.2's step 6 already says so, and
its note goes in the same PR.

### SEC15. Secrets are not written to records or shown (priority 2)

> **Approved** (Rob, 2026-12-25), as written, with `SECRET_KEYS` in `config_schema.py` (the recommendation). State: approved; not implemented.

Finding CF-1 (L). A **fix**.

**Now.** `cli/initialize.py:350-355`: with no `.env`,
`cache_rec["password"] = pg["password"]` then `write_json(cache_fn,
cache_rec)` (umask permissions). `lux config show caches` and the web
config page print a record whole; nothing redacts.

**Problem.** On such an install the Postgres password is in a
world-readable record, on a terminal and on a web page.

**Proposed.** `config_schema.SECRET_KEYS = ("password",)`; `lux config
show` and `web/api/config` render such a value `***`; the web editor writes
back the stored value when `***` is submitted. `initialize` writes the
password to the `.env` always (creating it, 0600), never into a record.

**Benefit.** The password is in one 0600 file and on no screen.

**Risk: L.** No build output. The redaction round-trip in the editor needs
a test (saving a shown record must not store `***`).

**Decision.** Approve. Recommend `SECRET_KEYS` in `config_schema.py` so a
later secret key is one entry.

### SEC16. `*Class` paths resolve inside `lux_pipeline` only (priority 2)

> **Approved** (Rob, 2026-12-25), with `extension_roots` (not package only). `_resolve` tries `lux_pipeline.<path>` first; a path outside the package is imported only when its top-level name is listed in SEC17's `extension_roots`, and is refused otherwise. The list reaches `_resolve` from `Config` (no module global). State: approved; not implemented. Do with SEC17, one PR.

Finding CF-2 (L). A **fix**.

**Now.** `process/utils/objects._resolve` (`:20`):
`candidates = [path] if path.startswith("lux_pipeline.") else [path,
f"lux_pipeline.{path}"]`: the bare dotted path is imported first.

**Problem.** Any importable top-level module of the same name wins over the
package's, and the web config editor writes any record, so the web token is
already a code-execution credential (known in spirit). Records and
downloaded files never reach a `*Class` string.

**Proposed.** `_resolve` tries `lux_pipeline.<path>` only: a short form is
prefixed, as now; a path already starting `lux_pipeline.` is used as is.

**Benefit.** A configuration string cannot name code outside the package.

**Risk: M.** A deployment with its own classes outside `lux_pipeline` stops
loading. None is known. All 144 live values are package paths (34 long, 110
short), so pipeline-configs does not change.

**Decision.** Is there, or will there be, a deployment whose records name
classes outside `lux_pipeline`? If no (recommended): package only. If yes:
SEC17's `extension_roots` key governs which roots are allowed.

### SEC17. A configuration check does not import outside the package (priority 2)

> **Approved** (Rob, 2026-12-25), the `extension_roots` option: a new optional system key (a list of top-level package names, default empty, catalogued in `config_schema.py`); `class_problems` and `class_state` import only under `lux_pipeline` or a listed root and report any other path as "warning: not checked here" without importing. New key, so `docs/` and `config_schema.py` say it; pipeline-configs needs no edit while the list is empty (all 144 live values are package paths). State: approved; not implemented. One PR with SEC16.

Finding SW-3 (L). A **fix**.

**Now.** `RecordCheck.class_problems` (`config_checks.py:46-57`) calls
`resolve_object(value)` for every `*Class` value: `_, error =
resolve_object(value)` (`:55`). `POST /api/config/<key>/validate`
(`web/api/config.py:302-313`), the diff route (`:322-334`) and the record
page (`class_state`) reach it with data from the request.

**Problem.** A "check" imports. A request with `mapperClass: "x.y.Z"` runs
`importlib.import_module("x.y")`, with its import-time side effects, and
the module stays loaded in the server. With the token the caller is the
operator already, hence L; without SEC7 it is any local account.

**Proposed.** If SEC16 is approved as "package only", this is closed by it
and this item is only the test. If Rob wants outside classes: a new
optional system key `extension_roots` (a list of top-level package names,
in `config_schema.py`); `class_problems` and `class_state` resolve only
under `lux_pipeline` or a listed root, and report any other path as
"warning: not checked here" without importing.

**Benefit.** Validating a record has no side effects.

**Risk: L.** With `extension_roots`: a deployment's private classes must
list their root.

**Decision.** Follows SEC16: package only (recommended; then approve the
test), or `extension_roots`.

### SEC18. Fetch redirects stay on the host; a record has a size limit (priority 2)

> **Approved** (Rob, 2026-12-25), amended, as a requirement of DUP-3.2 (no PR of its own). (a) A redirect is followed when it stays on the same **registrable domain** (public suffix list), not only the same host, for the reason given for SEC6: a site's data may be served from a sibling host (`as.example.co.uk` to `data.example.co.uk`), while a bare suffix (`.co.uk`) never matches. Reuse SEC6's `site_of` (#706, `process/base/harvester.py`), moved beside `HttpClient` if DUP-3.2 needs it there; no second copy. BnF's second URL obeys the same rule. `allowed_hosts` only if the databox_dev check finds a live source that needs it. (b) `MAX_RECORD_BYTES` is **2 MiB** (2,097,152), not 32 MiB (Rob first said 1 MiB, then 2 MiB for large Wikidata entities). (c) The limit is on fetched **records** only (the `Fetcher`'s `read_response()`), never on `HttpClient` as a whole: downloads (`BaseDownloader`, `HttpTransfer`, rsync, S3) are not limited. Before merge, measure the largest stored record per fetching source on databox_dev; a live source with records over 2 MiB is reported to Rob before merge. State: approved; waits on DUP-3.2 (and SEC6).

Finding SC-3 (L). A **fix**, inside DUP-3.2.

**Now.** `Fetcher.__init__` sets `self.allow_redirects = True`
(`process/base/fetcher.py:13`) and `fetch` calls
`self.session.get(url, allow_redirects=self.allow_redirects,
timeout=self.timeout)` (`:61`), storing what the final host returns.
`BnfFetcher` builds its second URL from the redirect:
`base = resp.history[-1].url ... url = base + "rdf.jsonld"`
(`sources/bnf/fetcher.py:76-81`). `resp.text` is read whole.

**Problem.** The configured host can send the fetcher, and the record it
stores, anywhere it can reach; nothing limits the size of what is stored.

**Proposed.** In DUP-3.2's `request()` hook: follow a redirect only to the same
host, or to a host in an optional `allowed_hosts` list on the source; read
at most `MAX_RECORD_BYTES` (a class constant, 32 MiB) before giving up.
`BnfFetcher`'s second URL obeys the same rule.

**Benefit.** A fetched record comes from the host the configuration names.

**Risk: L.** `lux harvest`/`lux refetch` only. `id.loc.gov` and
`vocab.getty.edu` redirect within their own host (to be confirmed for each
live fetch host on databox_dev before merge).

**Decision.** (1) Approve as a requirement of DUP-3.2, not a PR of its own
(the hook does not exist until DUP-3.2). (2) `allowed_hosts`: add the key only
if the databox_dev check finds a live source that needs it.

### SEC19. Every HTTP call has a timeout (priority 2)

> **Approved** (Rob, 2026-12-25), as a requirement of DUP-3.2 (no separate five-line PR): a read timeout of **60 s** for every call that had none, i.e. DUP-3.2's default `(10, 60)` (connect 10 s), with no way to pass none. Calls that set their own keep it (the base `Fetcher`'s 5 s; SEC6's harvester timeouts). VIAF overlap with BUG38 and `get_wikidata_qid` (BUG45 / M27) as written. State: approved; waits on DUP-3.2.

Finding SC-4 (L). A **fix**, inside DUP-3.2 (already listed there
as a quality item; the security reason is new).

**Now.** No timeout at `sources/bnf/fetcher.py:73` (`resp =
requests.get(url)`), `sources/dnb/fetcher.py:29` (`resp =
requests.get(newurl)`), `sources/getty/fetcher.py:40` (`resp =
self.session.get(newurl)`), `sources/oclc/fetcher.py:17`
(`self.session.get(url, allow_redirects=False)`), and the two harvester
calls SEC6 covers. `process/utils/mapper_utils.py:98` (`get_wikidata_qid`)
has none either; its one caller is the unconfigured fast mapper.

**Problem.** One stalled host holds a harvest worker for ever; the harvest
task has no watchdog. It is the only way a remote host can stop a harvest
without an error.

**Proposed.** DUP-3.2's client gives every request a (connect, read) timeout
with no way to pass none. `get_wikidata_qid` is left for the decision on
fast (it is not dead code).

**Benefit.** A dead host is an error after a bounded wait.

**Risk: L.** None to build output. A slow but live host could now time out:
the read timeout is generous (60 s or more).

**Decision.** Approve as a requirement of DUP-3.2. If DUP-3.2 is far off, the four
fetcher sites can take `timeout=` in a five-line PR now; recommend that
only if Rob does not expect DUP-3.2 within a month. **Overlap:** the VIAF site
(`oclc/fetcher.py:17`) is also half of BUG38 in the bugs fragment (its
other half is the redirect recursion); whichever is done first passes the
timeout there and the other drops it. `get_wikidata_qid` is BUG45 / M27.

### SEC20. The base `Fetcher` names itself and retries (priority 2)

> **Approved** (Rob, 2026-12-25), as a requirement of DUP-3.2, done **together with SEC14, SEC18 and SEC19** (the network items) in DUP-3.2's fetcher PR. The non-JSON rule as recommended: yes, after the count on databox_dev. State: approved; waits on DUP-3.2.

Finding F3 (L). A **fix**, inside DUP-3.2.

**Now.** `Fetcher.__init__` (`process/base/fetcher.py:12-20`):
`self.headers = config.get('fetch_headers', {'Accept-Encoding':
'gzip,deflate'})`, so the session sends `python-requests/x`;
`self.timeout = 5`; one attempt. A non-JSON body is stored whole:
`data = {"value": resp.text, "ct": ct}` (`:79-81`).

**Problem.** Wikimedia answers 403 to generic agents and other hosts
throttle them; 5 s is short for LC and Getty under load, so a slow answer
is recorded as a failure; there is no retry; an HTML error page is stored
as the record. Every per-record fetcher inherits this.

**Proposed.** In DUP-3.2's client: `USER_AGENT` on the session by default
(`fetch_headers` still overrides); the timeout as a (connect, read) pair;
`ask()` with a small number of retries and a ceiling on any server-given
wait (SEC22's `MAX_WAIT`); a non-JSON, non-RDF body is an error, not a
record.

**Benefit.** `lux refetch` behaves like a polite, identified client.

**Risk: L.** Fetch only. Changing what a non-JSON answer stores alters the
datacache row for such identifiers: the PR lists how many rows today have
the `{"value", "ct"}` shape per source.

**Decision.** Approve as a requirement of DUP-3.2. Say whether the non-JSON
rule is wanted (recommend yes, after the count).

---

## Priority 3

### SEC21. A `--file` Wikidata send is checked against the latest plan (priority 3)

> **Approved** (Rob, 2026-12-25), as written, as an extra guard beside SEC1's signing: signing proves a plan unchanged since a key holder made it, but a non-canonical machine makes its own key and would pass a `--file` send of its own plan; this check refuses a plan whose `machine` is not the latest pointer's. No `--force`. The first send ever (no latest plan) is settled in the task. State: approved; not implemented.

Finding WD-3 (L). A **fix**.

**Now.** `LuxIdPlans.check_canonical`
(`sources/wikidata/uploader.py:166-178`) is one `.env` line: `if
cfgs.canonical_idmap != cfgs.idmap_name: raise`. `LuxIdUploader.uploads_from`
(`:740`) with `--file` sends a local plan.

**Problem.** A machine that sets `LUX_CANONICAL_IDMAP` to its own map name
and has the bot credentials can send its own YUIDs with `lux upload --type
wikidata_ids --file <plan>`. "Never write databox_dev YUIDs to Wikidata" is
enforced by where `~/.lux/wikidata-bot.json` exists and by bucket policy,
not by code.

**Proposed.** `uploads_from` with `--file` also reads `latest()` and
refuses unless the plan summary's `machine` equals `latest()["machine"]`;
`--force` is not offered for this check.

**Benefit.** A plan from the wrong machine is refused even with the
credentials present.

**Risk: L.** No build output. The first send ever (no latest plan) must be
allowed or said: the task settles it by reading how `latest()` answers then.

**Decision.** Approve, or accept that the credentials file's location is
the control. Recommend approve: fifteen lines against a write to Wikidata.

### SEC22. `Retry-After` has a ceiling (priority 3)

> **Approved** (Rob, 2026-12-25), as written: `MAX_WAIT = 3600` (an hour). State: approved; not implemented.

Finding WD-2 (L). A **fix**.

**Now.** `process/network/wikidata.py:99`: `wait = max(wait, int(asked)) if
asked.isdigit() else wait`; `:199`: `wait = max(int(asked), 1) if
asked.isdigit() else 5`, then `time.sleep(wait)` (`:209`).

**Problem.** One `Retry-After: 99999999` sleeps the sender that long;
`LAG_WAIT` is checked before the sleep, not against it.

**Proposed.** `WikidataApi.MAX_WAIT = 3600`; `min(..., self.MAX_WAIT)` at
both sites.

**Benefit.** The sender cannot be parked by one header.

**Risk: L.** None. **Decision.** Approve; say if an hour is the wrong
ceiling.

### SEC23. `BotEdits` reads only Wikidata's API (priority 3)

> **Approved** (Rob, 2026-12-25), the recommended check: `api`, when set, is https on `wikidata.org` or a subdomain (`test.wikidata.org` stays possible); the key is kept. State: approved; not implemented.

Finding WD-4 (L). A **fix**.

**Now.** `artifacts/wikidata.py:133`: `optional_keys = {"api": API,
"userAgent": USER_AGENT, ...}`: the API URL comes from the artifact record.

**Problem.** A local override pointing `api` elsewhere fabricates the bot's
edit history, which decides `replace` and `remove` rows in the next plan.

**Proposed.** `BotEdits.record_problems`: `api`, when set, is https on
`wikidata.org` or a subdomain. Or drop the key (pipeline-configs does not
set it).

**Benefit.** The edit history can only come from Wikidata.

**Risk: L.** None. **Decision.** Check the key, or drop it? Recommend the
check: a test Wikibase (`test.wikidata.org`) stays possible.

### SEC24. `lux upload --dry-run` for Wikidata edits (priority 3)

> **Approved** (Rob, 2026-12-25), wanted: `lux upload --type wikidata_ids --dry-run` is built (WD-5 stays open). State: approved; not implemented.

Finding WD-5 (L). A new option, not a defect.

**Now.** `cli/upload.py:80-93` (`list_lines`): `--list` shows what each
upload would send where (`f"  {u['src']} -> {u['dest']}"`). It never runs
the transfer's `decide` against live items.

**Problem.** There is no way to see which edits a plan would make on
Wikidata as it stands now before making them.

**Proposed.** `lux upload --type wikidata_ids --dry-run`: `WikidataTransfer`
reads each item, runs `decide`, and writes the would-edit rows to the run
directory; nothing is posted.

**Benefit.** A plan can be rehearsed against the live site.

**Risk: L.** Reads only; costs one API read per item at the bot's pace.

**Decision.** Wanted? Recommend: only if Rob would use it before each send;
`maxChange` and SEC1 already bound a bad plan. If not, close WD-5.

### SEC25. `FileUploader.directory()` checks its path (priority 3)

> **Approved** (Rob, 2026-12-25), as written. Needs SEC2 (`Transfer.path_problem`). State: approved; waits on SEC2.

Finding UP-1 (L). A **fix**.

**Now.** `FileUploader.record_problems` (`process/base/uploader.py:348-350`)
refuses a `path` that is absolute or has `..`. `directory()` (`:358-367`)
does not: `return os.path.join(base, self.record.get("path") or "")`.
`DIRECTORIES` includes `indexes_dir` (which holds `refgraph/access_token`)
and `log_dir`.

**Problem.** A record that did not pass through `record_problems` can send
files from outside the directory it names. No live record does.

**Proposed.** Both call SEC2's `Transfer.path_problem`; `directory()`
raises.

**Benefit.** The rule holds where the path is used, not only where the
record is checked.

**Risk: L.** None. **Decision.** Approve (needs SEC2).

### SEC26. The web token is not handed to runs (priority 3)

Finding SW-8 (L). A **fix**.

**Now.** `Runner.env` (`web/runner.py:98`): `env = dict(os.environ)`;
`dry_run` and `cli/_background.child_env` (`:61-66`) the same. Under
`--reload`, `LUX_WEB_SETTINGS` holds the token as JSON (`cli/serve.py:82`).

**Problem.** `LUX_WEB_TOKEN` reaches every run the web starts, and from
there every step, worker and Ray worker. Same user only, but the token has
no business in a merge worker's environment.

**Proposed.** `Runner.env`, `dry_run` and `child_env` pop `LUX_WEB_TOKEN`
and `LUX_WEB_SETTINGS`.

**Risk: L.** None. **Benefit.** One fewer place the token lives.
**Decision.** Approve. The architecture fragment's IN38 asks that `dry_run`
call `self.env(None)` instead of rebuilding the environment: do that here,
so the pop is written once (IN38 is marked a duplicate of this item and
SEC4).

### SEC27. A local override's key is checked (priority 3)

> **Approved** (Rob, 2026-12-25), as written, **high priority** (raised from 3). State: approved; not implemented.

Finding SW-4 (L). A **fix**.

**Now.** `ConfigStore.change_local` (`config_store.py:368`):
`keys = self.keys_of_type(key[len(prefix):]) if key.startswith(prefix) else
[key]`; a `@`-prefixed key skips the `record_origins` test, and an unknown
type gives no keys, so nothing is validated. Then `local.write(key, patch)`
(`:394`), and `LocalOverrides.path` (`config.py:84-85`) is
`os.path.join(self.directory, f"{key}.json")`.

**Problem.** `lux config set '@../../x' k v --local` writes
`<local>/@../../x.json` wherever the user can write. CLI only (the web has
no `change_local`), so it is a correctness bug with a path in it.

**Proposed.** `change_local` raises `ConfigError` for a `@type` not in
`schema.RECORD_TYPES` and for any key failing `KEY_RE`;
`LocalOverrides.write` refuses a key with a path separator.

**Benefit.** An override file is always in the override directory.

**Risk: L.** None. **Decision.** Approve.

### SEC28. The health stream has a limit and notices a closed client (priority 3)

Finding SW-6 (L). A **fix**, inside DUP-3.8's web streaming helper.

**Now.** `health_events` (`web/api/health.py:74-84`): `while True: ... if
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

### SEC29. Cancel checks the pid is the run (priority 3)

Finding SW-7 (L). A **fix**.

**Now.** `Runner.cancel` (`web/runner.py:207-212`): `pgid =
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

**Risk: L.** None to builds. **Decision.** Approve.

### SEC30. The build page follows a step through `full_prefix` (priority 3)

Finding SW-10 (L). A **fix**.

**Now.** `run_events` (`web/api/runs.py:408-414`): `step_prefix =
((current or {}).get("run") or {}).get("prefix")` then
`LogTailer(step_prefix, 0)`. `link()` (`:131-137`) goes through
`full_prefix`, which refuses a prefix outside `log_dir`. `full_prefix`
(`:78`) uses `normpath` + `commonpath`; `security.under` uses `realpath`.

**Problem.** A `run.json` whose step prefix is outside `log_dir` is tailed
to the page while `link()` refuses to link it; a symlink inside `log_dir`
is followed by the runs routes and refused by the timing routes. Needs
write access to `log_dir`: a consistency bug, not an exposure.

**Proposed.** `run_events` follows `current["run"]["rel"]` through
`full_prefix` and sends `phase` with no log when `rel` is None;
`full_prefix` uses `security.under`.

**Benefit.** One rule for "is this path a run of ours".

**Risk: L.** None. **Decision.** Approve. STRUCT-F2 (`RunView`) rewrites
this area: do this before STRUCT-F2 starts or after it merges.

### SEC31. `ArtifactCache` closed on two web paths (priority 3)

Finding SW-11 (L). A **fix**.

**Now.** `web/api/artifacts.py:166-170` (`known`): `cache =
artifact_cache(state); if name not in cache.records and name not in
cache.entries(): raise ...`, no `close()`. `web/routers/artifacts.py:64`:
`if name not in artifact_cache(request.app.state.lux).records`. Every other
use closes in `finally`.

**Problem.** Each `/artifacts/<name>/make` and `/check` leaks the handles
the cache opened.

**Proposed.** `try/finally cache.close()` at both, or make `ArtifactCache`
a context manager and use `with` at every site.

**Risk: L.** None. **Benefit.** No leak under repeated requests.
**Decision.** Approve; recommend the two `finally` blocks (a context
manager is DUP-3.10's to add if wanted).

### SEC32. `CREATE DATABASE` composed with `sql.Identifier` (priority 3)

> **Approved** (Rob, 2026-12-25), as written, **high priority** (raised from 3). The line has moved since the spec: `cli/_services.py` went in CLI-1 (#702); `CREATE DATABASE` is now `PostgresServer` in `storage/postgres/server.py:120`. The index functions are still `storage/postgres/base.py:570, 590`. State: approved; not implemented.

Findings SW-9 and SQL-2 (the same line; L). A **fix**.

**Now.** `cli/_services.py:93`: `cur.execute(f'CREATE DATABASE "{name}"')`.
The name is `--dbname` or typed at the `lux initialize` prompt. SQL-2 adds
`_drop_indexes`/`_recreate_indexes` (`storage/postgres/base.py:584-592`),
whose names come from `pg_class`.

**Problem.** The name is quoted but an inner `"` is not doubled and nothing
validates it. Operator input at install.

**Proposed.** `psycopg2.sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))`,
after `StoreName.problem(name)`; the same composition in the two index
functions.

**Risk: L.** None. **Benefit.** No identifier is spliced by hand.
**Decision.** Approve.

### SEC33. `pg-tune --idmap-table` validated (priority 3)

> **Approved** (Rob, 2026-12-25), as written. State: approved; not implemented.

Finding SQL-1 (L); open since 2026-11. A **fix**.

**Now.** `cli/pg_tune.py:89`: `Tuning.measure(db, args.workers or workers,
args.idmap_table or table, ...)`. The value reaches the SQL the report
prints for a superuser to run (`storage/postgres/pg_tune.py:706-707,
723-724`).

**Problem.** An unvalidated string in a script meant for the `postgres`
superuser. Operator input.

**Proposed.** `StoreName.problem(args.idmap_table, "--idmap-table")` in
`cli/pg_tune.py`'s `CommandHandler`, exiting with its message.

**Risk: L.** None. **Benefit.** Closes the 2026-11 item.
**Decision.** Approve.

### SEC34. The caches' key column is allow-listed (priority 3)

> **Approved** (Rob, 2026-12-25), as written, **high priority** (raised from 3). Done before DUP-3.12 (not started), which then builds on it. The line numbers predate INF-1 (#704): find the sites by `_key_type` in `storage/cache/postgres.py`. State: approved; not implemented.

Finding SQL-3 (L). A **fix**.

**Now.** `storage/cache/postgres.py:377`: `qry = f"SELECT {field} FROM
{self.name} WHERE {_key_type} = %s"`, and ten more sites (`:396, 412, 560,
581, 611, 614, 983, 1004, 1007, 1031`). `field` is allow-listed;
`_key_type`, a column name, is not.

**Problem.** Only the literals `identifier` and `yuid` reach it today, but
it is one new caller (a web parameter, say) away from injection on the
write connection.

**Proposed.** `PooledCache.KEY_COLUMNS = ("identifier", "yuid")` and a
`_key_column(value)` that raises `ValueError`, called at every site.

**Benefit.** The column name can never be data.

**Risk: L.** No output change. A tuple membership test on each cache read.

**Decision.** Approve. DUP-3.12 touches the same file: do one, then
the other.

### SEC35. `pg-tune`'s printed psql lines quote the database (priority 3)

> **Approved** (Rob, 2026-12-25), as written. One PR with SEC32 and SEC33 (Postgres names and pg-tune). State: approved; not implemented.

Finding SQL-4 (L). A **fix**.

**Now.** `storage/postgres/pg_tune.py:1047-1061`: `-h` and `-U` go through
`shlex.quote`, the path too, but `f"sudo -u postgres psql -v
ON_ERROR_STOP=1 -d {database} < {q}"` and the three sibling lines do not
quote `database`.

**Problem.** A database name with a space or shell character gives a
printed command that does something else when pasted.

**Proposed.** `shlex.quote(database)` in `run` and `show`.

**Risk: L.** None. **Benefit.** The printed lines are safe to paste.
**Decision.** Approve.

### SEC36. Google credential files must be private (priority 3)

> **Approved** (Rob, 2026-12-25), as recommended: (1) refuse, not warn; (2) the `data_dir` fallbacks (`token.json`, `credentials.json`, `google_sheet_id.txt`) go, after `ls` on both build servers shows what is still there (moved first if so). State: approved; not implemented.

Finding SH-2 (L). A **fix**.

**Now.** `process/sheets.py:427-429`: `if os.stat(key).st_mode & 0o077:
logger.warning(...)`. The OAuth client file and an existing token are never
mode-checked (`:403-418`). Old `token.json`/`credentials.json` in
`data_dir`, and `data_dir/google_sheet_id.txt` (`:374`), are still read.
The Wikidata credentials refuse in the same case
(`process/network/wikidata.py:273-277`).

**Problem.** Two rules for the same kind of file, and old paths kept
working against the no-legacy-paths rule.

**Proposed.** `check_private(path)` beside `write_private` in
`process/utils/io.py`, raising with the `chmod` to run; used by the Sheets
client for all three files and by the Wikidata credentials (its inline
check becomes the call). The `data_dir` and `google_sheet_id.txt` fallbacks
go.

**Benefit.** One rule; a readable key stops the run, as the bot's does.

**Risk: M.** A machine still on `data_dir` files, or with a 0644 key, stops
at the next `lux artifact --read`, with a message saying what to do.

**Decision.** (1) Refuse, not warn: recommend yes. (2) Drop the `data_dir`
fallbacks now: recommend yes, after `ls` on both build servers.

### SEC37. A readable `.env` holding a secret is reported (priority 3)

> **Approved** (Rob, 2026-12-25), as recommended: warn now; refuse once the build servers' files are checked (`ls -l ~/.lux/*.env`). State: approved; not implemented.

Finding EN-1 (L). A **fix**.

**Now.** `EnvFile.problem` (`environment.py:71-81`) refuses another owner
or `st.st_mode & 0o022`. A 0644 file holding `LUX_PG_PASSWORD` is read with
no word.

**Problem.** A `.env` copied with `cp`, or made by hand, is readable by
every account on a shared build server.

**Proposed.** A warning, logged once, when the file is group/other-readable
and sets a key ending `PASSWORD`, `TOKEN` or `DSN`, with the `chmod 600` to
run.

**Risk: L.** None. **Benefit.** The operator is told.

**Decision.** Warn or refuse? Recommend warn now, refuse once the build
servers' files are checked (`ls -l ~/.lux/*.env`).

### SEC38. No bare `except:` around network and record handling (priority 3)

> **Approved** (Rob, 2026-12-25), as recommended, **high priority** (raised from 3): the collector and harvester sites now; the fetcher sites inside DUP-3.2. The harvester site is in `process/base/harvester.py`, which #706 (SEC6) changes: the PR is opened after #706 merges. With SEC43a in one PR if that is approved. State: approved; not implemented.

Finding SC-5 (L). A **fix**.

**Now.** Bare `except:` at `process/base/fetcher.py:62, 75`;
`sources/bnf/fetcher.py:21, 35, 74, 89, 101`; `sources/dnb/fetcher.py:30`;
`sources/oclc/fetcher.py:18`; `process/collector.py:35, 130, 180, 192, 210,
274`; `process/base/harvester.py:146`.

**Problem.** They swallow `KeyboardInterrupt` and `SystemExit`: Ctrl-C
during a fetch is recorded as a network failure (`self.networkmap[url] =
0`) and the loop goes on. It is what makes a hung harvest hard to stop.

**Proposed.** `except requests.RequestException` at the network sites,
`except Exception` elsewhere. The fetcher sites are rewritten by DUP-3.2 and
change there; the collector and harvester sites are a one-word change each,
now.

**Risk: L.** No output change: only what Ctrl-C and `sys.exit` do.
**Benefit.** An interrupt interrupts.

**Decision.** Approve the collector and harvester sites now, the fetcher
sites as a requirement of DUP-3.2. (SEC43a also edits `collector.py`: one PR if
both are approved.) The same construct in the mappers, the merger and the
reidentifier (58 sites) is the structure fragment's M39, recommended
"don't" as a sweep.

### SEC39. A download has a byte limit (priority 3)

> Replaced by **SEC48** (free space checked before a download), approved the same day.

> **Not approved** (Rob, 2026-12-25): a byte limit is easily worked around with several files, and a full disk already fails loudly. Rob asked instead for a check before a download starts that its size fits the free space; none exists (only `BackupDirectory.check_space` in `process/backup.py`, for backups). That check is proposed to Rob as a separate item; not recorded as approved. State: not approved.

Finding SC-6 (L). A **fix**, with a new optional key.

**Now.** `HttpTransfer` (`process/network/http.py:142-160`):
`content-length` is used for the bar only; `for chunk in
response.iter_content(...): fh.write(unpack.feed(chunk) if unpack else
chunk)` until the server closes. A `decompress: bz2|gz` entry has no ratio
limit. `download_split` trusts the server's `Content-Range` size for
`fh.truncate(size)` (`:236-237`).

**Problem.** A bad or hijacked mirror can fill `dumps_dir`, which is on the
build disk. The host is configured and trusted, so this is reliability.

**Proposed.** `HttpTransfer.MAX_BYTES` (a class default set above the
largest real dump, once measured) and an optional per-entry `max_bytes`, checked
against bytes written and against `fh.tell()` after decompression; over it,
raise and discard the part. The key is described in `config_schema.py`.

**Benefit.** A runaway download stops itself.

**Risk: L.** No build output. A default below a real dump would stop it:
the task lists every live dump's size first.

**Decision.** Wanted? A full disk already fails loudly. Recommend: the
class default only (no new key) unless a source needs its own.

### SEC48. A download checks free space before it starts (priority 3)

> **Approved** (Rob, 2026-12-25), in place of SEC39. Rob's item; written
> after the approval. Done after DUP-3.2 (which also changes
> `HttpTransfer`). State: approved; not implemented.

A **fix** (reliability).

**Now.** `BackupDirectory.check_space` (`process/backup.py:144-156`) is the
only free-space check: it sums the stores' sizes, walks up to an existing
directory, and raises when `shutil.disk_usage(probe).free` is less. The
three download transfers know the size before writing and use it only for
the bar: `HttpTransfer.download` (`process/network/http.py:145`,
`content-length`; `byte_ranges` for a split download),
`S3Transfer` (`s3.py:368`, the listing's sizes), `RsyncTransfer`
(`rsync.py:192`, the dry run's total).

**Problem.** A download larger than the disk runs until the disk is full,
which also stops whatever else shares it (Postgres, the build).

**Proposed.** The check moves out of `BackupDirectory` into one shared
helper (beside `Transfer` in `process/network/base.py`, or
`process/utils/io.py`; backups call it), and each of the three transfers
calls it before writing: the bytes still to fetch (a resumed part's bytes
not counted; a replaced file counted whole, as the old one stays until the
rename) against the destination's free space. Over it: raise, nothing
written. No size known (no `content-length`): go ahead as now. A
`decompress` entry checks the compressed size and says the figure is a
floor. No new key.

**Benefit.** A download that cannot fit fails at once, with the sizes.

**Risk: L.** No build output. A size the server overstates refuses a
download that would have fitted; the message gives both figures.

### SEC40. rsync: `--` before the source; `options` retired (priority 3)

> **Approved** (Rob, 2026-12-25), as recommended: `--` before source and destination; `options` retired (command and `config_schema.py`). pipeline-configs: no change. Operational: `rsync --version` on both build servers against the 2025-01 client CVEs. State: approved; not implemented.

Finding SC-7 (L), and the rsync option pass-through open since 2026-11.
A **fix**.

**Now.** `RsyncTransfer.command` (`process/network/rsync.py:152-153`):
`cmd += list(spec.get("options") or [])` then `cmd += [spec["source"],
dest.rstrip("/") + "/"]`. `rsync://` to a third-party mirror is
unauthenticated.

**Problem.** A source beginning with `-` is an option; `options` passes
anything to rsync. Both come from configuration. No live record sets
`options` (the one rsync record, `wikimedia.json`, has `source`, `path`,
`include`).

**Proposed.** `--` before the source and destination. The `options` key is
retired (removed from the command and from `config_schema.py:729`).
Operational, not code: `rsync --version` on both build servers against the
client CVEs of 2025-01 (CVE-2024-12084 to 12088, 12747).

**Risk: L.** None. **Benefit.** Closes the 2026-11 item.

**Decision.** (1) Approve `--`. (2) Retire `options`, or keep it with an
allow-list? Recommend retire: nothing uses it. pipeline-configs: no change.

### SEC41. `git clone --` (priority 3)

> **Approved** (Rob, 2026-12-25), as written. State: approved; not implemented.

Open since 2026-11. A **fix**.

**Now.** `cli/initialize.py:509`: `subprocess.run(["git", "clone", url,
str(target)], ...)`, `url` from `--clone URL`.

**Problem.** A URL beginning with `-` is an option to git
(`--upload-pack=...` runs a command). Operator input.

**Proposed.** `["git", "clone", "--", url, str(target)]`.

**Risk: L.** None. **Benefit.** Closes the 2026-11 item.
**Decision.** Approve.

### SEC42. Fetch templates over https (priority 3)

> **Approved** (Rob, 2026-12-25), with a check first: before the pipeline-configs PR, the implementer fetches one real identifier from each of the five templates over `http://` (`curl -sIL`, or `requests` with redirects shown) and confirms each host redirects to `https://` on the same host and answers 200 there; and fetches the same identifier over `https://` directly and confirms the same record. A template whose host does not upgrade, or answers differently, is reported to Rob and left as it is. The results go in the PR body. State: approved; not implemented.

Open since 2026-11. A **fix**, mostly in pipeline-configs.

**Now.** pipeline-configs `subs/sources_cache`: `lcsh.json`, `lcnaf.json`,
`lcdgt.json` (`"fetch": "http://id.loc.gov/..."`), `orcid.json`
(`http://orcid.org/{identifier}`), `wikipedia.json`
(`http://en.wikipedia.org/wiki/{identifier}`).

**Problem.** In a harvest or refetch the first hop of each fetch is plain
http (each host then redirects to https). Builds do not fetch.

**Proposed.** A pipeline-configs PR changing the five templates to
`https://`. Here, `RecordCheck` warns on a `fetch`, `remoteDumpFile` or
`input_files` URL whose scheme is `http` (a warning: a namespace is rightly
`http://`), so the next one is seen by `lux config check`.

**Risk: L.** Fetch only. A `networkmap` keyed by URL would miss its old
`http://` entries once.

**Benefit.** No record is fetched in clear. **Decision.** Approve.

### SEC43. The collector's crawl is bounded (priority 3)

> **Approved** (Rob, 2026-12-25), as recommended. SEC43a (`done` a set) now, in one PR with SEC38's collector sites (both edit `process/collector.py`), checked against the assertion files. SEC43b: the measurement on databox_dev first (crawl size, hop depth for IS13, repeat acquires for BUG53); the `MAX_EQUIVALENTS` value then comes back to Rob before it is set. State: approved; not implemented.

Finding SC-8 (L). Two parts: SEC43a a **move**, SEC43b a **fix**.

**Now.** `Collector.collect` (`process/collector.py:136-279`): `done = []`,
`if uri in done` (`:152`), `done.append(uri)` (`:164, 279`), with no limit
on how many equivalents are followed; only the per-prefix rule prunes.

**Problem.** A record with ten thousand `equivalent`s costs ten thousand
cache reads and an O(n²) list scan in reconcile; with the network on
(`lux refetch`), ten thousand fetches.

**Proposed.**
- SEC43a: `done` becomes a set (it is used for membership only: the task
  confirms). No output change.
- SEC43b: a `Collector.MAX_EQUIVALENTS` class constant; past it the crawl
  stops and `event("collect", ...)` names the record. First a measurement:
  one reconcile on databox_dev recording the crawl's size per record, so
  the limit sits above every real one.

**Benefit.** One hostile or broken record cannot stall a reconcile slice.

**Risk: M.** Reconcile logic. SEC43a must give the same assertion files
within the known run-to-run noise; SEC43b changes the output for a record
over the limit (none expected). The loop is the collector's own, not a
`timer.stage` block or a `process/phases/` loop.

**Decision.** (1) SEC43a: approve. (2) SEC43b: approve the measurement
first; the value after it. **Shared with other fragments:** the
measurement is run once and also records the depth each equivalent was
reached at (IS13, #25: a hop bound) and the repeat acquires of a refused
record (BUG53). SEC43a's "`done` becomes a set" is also in the structure
fragment's P3 (which extracts the loop into methods): SEC43a goes first
and P3 finds it done.

### SEC44. The `activitystreams` source's bare template is explained (priority 3)

> **Approved as a bug** (Rob, 2026-12-26): not a description, a fix. Whatever in the code makes a source need a `fetch` template (and the sentinel `namespace`/`matches`) when it has nothing to fetch is the bug: remove that requirement, then drop the bare `"fetch": "{identifier}"` and the sentinel values from pipeline-configs `activitystreams.json` (companion PR). What forces them is found first. State: approved; not implemented.

Finding SC-9 (L; a note, not a defect).

**Now.** pipeline-configs `subs/sources_cache/activitystreams.json`:
`"fetch": "{identifier}"`, `"namespace":
"this-does-not-match-anything-and-needs-to-be-here"`. `Fetcher.make_fetch_uri`
returns `self.fetch_uri.format(identifier=identifier)`
(`process/base/fetcher.py:34`), so this fetcher GETs any string it is
given.

**Problem.** It reads as an open fetcher. It is not reachable from a
record: `split_uri` never matches the sentinel namespace, so only `lux
refetch --source activitystreams` uses it, on the page URLs the harvester
stored. The next reader cannot tell that from the record.

**Proposed.** A `description` in the record saying why the template is bare
and that the namespace sentinel must stay. Or `"fetch": null` if refetching
pages is never wanted.

**Risk: L.** None. **Benefit.** The design is written where it is read.

**Decision.** Describe it, or set `fetch` to null? Recommend null if nobody
refetches pages (with SEC6 in place a refetch would still be unchecked
here); otherwise the description.

### SEC45. An LMDB input is documented as trusted (priority 3)

Finding SC-10 (L; a note).

**Now.** `Loader._lmdb_env` (`process/base/loader.py:445-449`):
`lmdb.open(path, max_dbs=3, readonly=True, lock=False)`; the sniffer opens
one the same way (`process/utils/sniff.py:568-590`).

**Problem.** LMDB does not validate a file: a corrupt or crafted one can
crash the worker with a segfault, not an exception. Only LUX makes these
files (`lux export --format lmdb`), and loading one is deliberate.

**Proposed.** One sentence in `docs/modules.md` (loader, containers): an
LMDB input is trusted; never load one from outside.

**Risk: L.** None. **Benefit.** The assumption is written down.
**Decision.** Approve the sentence, or close SC-10 with no change.

### SEC46. One merger event message is shortened (priority 3)

> **Not approved** (Rob, 2026-12-26): the full messages are wanted, to trace an event back to its record. State: not approved.

Finding LG-1 (L). A **fix** to a log message only.

**Now.** `process/merger.py:746`: `event("merges", f"Can't merge {rec[vp]}
and {merge[vp]} in {rec['id']}", ..., values=[_short(rec[vp]),
_short(merge[vp])])`. The `values` field is shortened; the message embeds
both values whole.

**Problem.** Record text of any length, with its newlines, in an event
message. Event files are JSON per line, so no line is forged; the cost is
size and readability.

**Proposed.** `_short()` on both values in the message.

**Benefit.** Event files stay small and one line of a report stays one
line.

**Risk: L.** The message text of one event changes; anything that groups
events by exact message would see new strings (the `failure` and `property`
fields are what reports group by). No merged record changes.

**Decision.** Approve. It is `merger.py`, so Rob confirms a message-only
edit there is acceptable.

---

### SEC47. A compressed member of a dump is inflated whole (priority 3)

> **Noted** (Rob, 2026-12-26): no change, as recommended. State: closed, no change.

Added at assembly (2026-12-25) from "Looked at and not proposed" (and row 6
of "What a malicious upstream record can do"): it is a finding about the
code, so it is written out. Read at `origin/main` `2dba8fb9`.

**Now.** `process/base/loader.py:487-495`: a member read from an LMDB store
is inflated in one call (`zlib.decompress(raw)`, `gzip.decompress(raw)`,
`bz2.decompress(raw)`). `iterate_xmls` reads a whole archive member
(`fh.read()`, `:558`). `process/utils/io.py:91-103`, `open_compressed`: a
`.z` file is "one zlib stream, inflated whole". There is no limit on the
inflated size. The sniffer is bounded (`MEMBERS_TO_CHECK`, `SAMPLE_BYTES`,
`WHOLE_OBJECT_BELOW`, per the core report).

**Problem.** A dump holding one small member that inflates to many
gigabytes takes the memory of the load worker reading it: the worker is
killed and the load fails. Nothing else follows: no file is written
outside the cache, nothing is executed. The dump would have to come from a
configured download (an authority's own file, or a Yale bucket).

**Proposed.** Nothing. A dump is trusted by configuration: its URL, mirror
or bucket is in a source record, and a publisher who wanted to stop a
build has easier ways (an empty file). A limit would have to sit above the
largest real member (Wikidata's and VIAF's lines are large, and nobody has
measured the largest member of each source), and a wrong limit drops real
records silently or fails a load that works today. SEC39 (a byte limit on
a *download*) and SEC18 (a size limit on a *fetched* record) cover the
inputs that are less trusted than a dump.

**Benefit.** None claimed.

**Risk: M** if a limit were added: load output, for any member over it.

**Decision.** Recommend **don't**. If Rob wants a limit all the same: a
class constant `Loader.MAX_MEMBER_BYTES`, default None (no limit), checked
by a streaming inflate in the three calls above, with an `event` naming the
member; set per source only after a count of each source's largest member
on databox_dev.

---

## Decisions

| # | Item | Decision for Rob | Recommended |
|---|---|---|---|
| 1 | SEC1 | Validate plan rows and the pointer | yes |
| 2 | SEC1 | Confirm and record the bucket policy on `wikidata/prod/` | yes (outside the repo) |
| 3 | SEC2 | `Transfer.path_problem` (**BASE CLASS**) | yes |
| 4 | SEC3 | Host check on the idmap pointer, `--force` to take over | yes |
| 5 | SEC3 | `check_canonical` moves to `BaseUploader` (**BASE CLASS**) | yes |
| 6 | SEC3 | `lux upload --type idmap` requires `LUX_CANONICAL_IDMAP` | no |
| 7 | SEC4 | The runner check; `allow_abbrev=False` on every parser | yes; yes |
| 8 | SEC5 | Completion fix; a key outside `KEY_RE` refused at read | yes; later, `config check` first |
| 9 | SEC6 | Host check and timeout now, ahead of DUP-3.2; `harvest_hosts` key | now; no key |
| 10 | SEC7 | Always a token (minted), or a Unix socket | minted token |
| 11 | SEC8 | Redact; bearer header | yes |
| 12 | SEC9 | Check the servers' bind; warn or refuse off loopback | check; warn |
| 13 | SEC10 | `maxGrowth`; its value for the Sheet | yes; 0.25 to start |
| 14 | SEC11 | `minConfidence` value; `maxGrowth` for `ai_links`; `left_out` | Rob and William; 0.5; yes |
| 15 | SEC12 | `?token=` at `/login` only; `--token-file` replaces `--token`; no TLS | yes; yes; yes |
| 16 | SEC13 | Skip control characters; skip ids outside the namespace | yes; yes after a check |
| 17 | SEC14 | Reverse DUP-3.2's "keep the browser User-Agent" | yes |
| 18 | SEC15 | Redact `password`; `initialize` writes only the `.env` | yes |
| 19 | SEC16 | Classes outside `lux_pipeline`: none, or allowed roots | none |
| 20 | SEC17 | Follows 19: the test only, or `extension_roots` | the test only |
| 21 | SEC18 | Same-host redirects and `MAX_RECORD_BYTES` in DUP-3.2 | yes |
| 22 | SEC19 | Timeouts in DUP-3.2, or four sites now | in DUP-3.2 |
| 23 | SEC20 | User-Agent, retries in DUP-3.2; non-JSON body is an error | yes; yes after a count |
| 24 | SEC21 | `--file` plan's machine must match the latest plan's | yes |
| 25 | SEC22 | `MAX_WAIT` of an hour | yes |
| 26 | SEC23 | Check `api`, or drop the key | check |
| 27 | SEC24 | A Wikidata `--dry-run` | only if it would be used |
| 28 | SEC25 | `directory()` uses `path_problem` | yes |
| 29 | SEC26 | Pop the token from child environments | yes |
| 30 | SEC27 | Check local override keys | yes |
| 31 | SEC28 | Stream limit in DUP-3.8, or health alone now | in DUP-3.8 |
| 32 | SEC29 | `pid_is_this_run` | yes |
| 33 | SEC30 | `run_events` through `full_prefix` | yes |
| 34 | SEC31 | Two `finally` blocks | yes |
| 35 | SEC32 | Compose `CREATE DATABASE` | yes |
| 36 | SEC33 | Validate `--idmap-table` | yes |
| 37 | SEC34 | `KEY_COLUMNS` | yes |
| 38 | SEC35 | Quote the database in printed lines | yes |
| 39 | SEC36 | Refuse non-private Google files; drop `data_dir` fallbacks | yes, after checking the servers |
| 40 | SEC37 | Readable `.env` with a secret: warn or refuse | warn, then refuse |
| 41 | SEC38 | Narrow the bare excepts | yes |
| 42 | SEC39 | A byte limit on downloads; a per-entry key | class default only |
| 43 | SEC40 | `--`; retire rsync `options` | yes; retire |
| 44 | SEC41 | `git clone --` | yes |
| 45 | SEC42 | https templates; the config-check warning | yes |
| 46 | SEC43 | `done` as a set; measure, then limit the crawl | yes; measure first |
| 47 | SEC44 | Describe the bare template, or `fetch: null` | null if pages are never refetched |
| 48 | SEC45 | A sentence in `docs/modules.md` | yes |
| 49 | SEC46 | Shorten one merger message | yes |
| 50 | SEC47 | A limit on an inflated dump member | don't |

## Security tests to add

None of these exists today. Each is in the task that makes it pass.

| Test file | Test | Item |
|---|---|---|
| `tests/test_wikidata_ids.py` | a plan row with a bad item, an unknown action, a non-LUX `new`, four cells: refused with the line number; a planner-made plan passes | SEC1 |
| `tests/test_wikidata_ids.py` | a pointer whose `plan` has `..` or whose `url` is another bucket: refused, nothing fetched | SEC1 |
| `tests/test_s3_downloader.py` | a listing with `a/../../x`, `/abs`, `a//b`, a backslash: raises, nothing written outside `dest` | SEC2 |
| `tests/test_idmap_backup.py` | a pointer from another host: refused; `--force` writes and logs; no pointer: allowed | SEC3 |
| `tests/test_web_runner.py` | `--my-w=0`, `--deb`, `--back`, `--pre=/x` in a positional and in a str value: refused by `argv_for` and `dry_run` | SEC4 |
| `tests/test_cli_entry.py` | `lux --max-w 4 ...` exits 2 | SEC4 |
| `tests/test_cli_completion.py` | `names()` drops a key with `$(`, a space or `*`; bash runs the generated script with such a name and no marker file appears | SEC5 |
| `tests/test_harvester_protocols.py` | a page whose `prev` is off-host ends the walk and is not cached; a collection whose `last` is off-host; requests carry a timeout | SEC6 |
| `tests/test_web_security.py` | a start with no token mints one; no route answers without it | SEC7 |
| `tests/test_refgraph.py` | `_run` output holding the token is logged with `***`; `update` sends the bearer header and no `access-token` parameter | SEC8 |
| `tests/test_refgraph.py` | the check warns for a non-loopback `refgraph_url` | SEC9 |
| `tests/test_artifact_sheets.py` | a file that grew past `maxGrowth` is refused without `--force`; unset, anything passes; the per-tab counts | SEC10 |
| the AI artifact tests | a non-canonical `other` is in `left_out` at pull | SEC11 |
| `tests/test_web_security.py` | `?token=` on a page other than `/login` signs nobody in; `/login?token=` redirects with no token in `Location` | SEC12 |
| `tests/test_harvester_protocols.py` | an item id with `\n` is skipped and the list has one line | SEC13 |
| `tests/test_untrusted_input.py` | no `User-Agent` in the package starts with `Mozilla` | SEC14 |
| `tests/test_cli_config.py`, `tests/test_web_config.py` | `password` is shown as `***`; saving the shown record keeps the stored value | SEC15 |
| a test of `resolve_object` | `json.JSONDecoder` does not resolve; `sys.modules` unchanged | SEC16 |
| `tests/test_web_config.py` | validate with `mapperClass: "antigravity.X"` leaves `sys.modules` unchanged | SEC17 |
| the DUP-3.2 client's tests | a cross-host redirect is not followed; a body over the limit is refused; every request has a timeout and `USER_AGENT` | SEC18-20 |
| `tests/test_wikidata_ids.py` | `--file` with another machine's plan is refused | SEC21 |
| `tests/test_wikidata_transfer.py` | `Retry-After: 99999999` waits at most `MAX_WAIT` | SEC22 |
| `tests/test_wikidata_edits.py` | `api: http://evil.example` is a record problem | SEC23 |
| `tests/test_uploads.py` | `FileUploader.directory()` refuses a `path` with `..` | SEC25 |
| `tests/test_web_runner.py` | the child env has no `LUX_WEB_TOKEN` or `LUX_WEB_SETTINGS` | SEC26 |
| `tests/test_config_store.py` | `change_local("@../x", ...)` and `("../x", ...)` raise, nothing written outside the override directory | SEC27 |
| `tests/test_web_security.py` | the health stream is refused past the limit and ends when the client goes | SEC28 |
| `tests/test_web_runner.py` | cancel refuses a live pid that is not this run | SEC29 |
| `tests/test_web_runs.py` | a step prefix outside `log_dir` streams no lines | SEC30 |
| `tests/test_web_artifacts.py` | the cache is closed on make and check | SEC31 |
| `tests/test_cli_initialize.py` | `a"b` as a database name is refused; the statement is composed | SEC32 |
| `tests/test_pg_tune.py` | `--idmap-table 'x; drop'` is refused; a database name with a space is quoted | SEC33, SEC35 |
| `tests/test_postgres_storage.py` | `_key_column("x")` raises | SEC34 |
| the sheets client's tests | a 0644 key, client file or token is refused | SEC36 |
| `tests/test_env_settings.py` | a 0644 `.env` with a password logs one warning | SEC37 |
| `tests/test_untrusted_input.py` | no bare `except:` in the named files | SEC38 |
| the `HttpTransfer` tests | a stream past `MAX_BYTES` raises and leaves no file | SEC39 |
| `tests/test_rsync_downloader.py`, `tests/test_cli_initialize.py` | the rsync and `git clone` argv have `--` before the first non-option | SEC40, SEC41 |
| where `RecordCheck` is tested | `fetch: "http://…"` is a warning; an `http://` namespace is not | SEC42 |
| new `tests/test_collector.py` | the same acquire calls in the same order with `done` a set; a record over the limit stops and raises the event | SEC43 |

## Operational, outside the repository

Not PRs. Each is a check someone with access makes once.

| What | Why |
|---|---|
| Bucket policy: only the production role writes `wikidata/prod/` and the idmap backup prefix | SEC1, SEC3: the code checks are the second line |
| IMDSv2 required, hop limit 1, on the build servers | SEC6 |
| `ss -ltnp` for `qlever-server`; the security group on its port | SEC9 |
| `rsync --version` on both build servers against CVE-2024-12084..12088, 12747 | SEC40 |
| `pip-audit` in `~/ENV3` on the build servers | the local OSV check found nothing on a used code path; the servers' environment was not checked |
| `ray` extra to `>=2.57` at the next bump | advisories in `ray.data` readers, which the pipeline does not use |
| `ls -l ~/.lux/` on both servers | SEC36, SEC37 before they refuse |

## Looked at and not proposed

Every reviewers' finding is an item above. What follows was examined and is
not a finding.

- **`get_wikidata_qid`** (Wikipedia review F2): dormant with fast; belongs
  to the decision on fast. See Corrections. It is M27 in the structure
  fragment (and BUG45, its duplicate, in the bugs fragment).
- **Decompression bombs inside dumps.** A finding about the code, so now
  SEC47 ("don't"). The other entries here are not findings.
- **Ray's and multiprocessing's pickle transport.** Private cluster since
  the 2026-11 fix.
- **A record steering identity through `equivalent`.** The pipeline's
  purpose; the defences are the differents artifacts and `maxChange`.
- **Checked and sound, so not re-reviewed:** web routes, auth and CSRF on
  every mutating route; XSS (autoescape, `|tojson`, CSP, no `innerHTML`);
  path traversal in runs, timing, config keys and artifact names; SSRF from
  the web (no route fetches a form's URL); `.env` ownership rules; every
  record, idmap, CLI and manifest value in SQL is bound; table names pass
  `StoreName` at load; no `pg_dump`/`psql` is run; archives are never
  extracted; all outside XML through `safe_xml`; every subprocess is a list
  argv; `HttpTransfer` verifies TLS and checksums; boto3 uses the machine's
  credential chain and deletes nothing; Wikidata edits carry `assert=bot`,
  `maxlag`, `baserevid`; the Sheets scope is read-only.
- **Dependencies.** 364 installed packages checked against OSV on
  2026-12-25; advisories for 21, none on a code path the pipeline uses.

## Not verified

- SEC9 (QL-2): the bind address of `qlever-server`. SEC8: whether it
  accepts `Authorization: Bearer`. Both need databox_dev.
- That every live feed pages within its own host (SEC6) and that every live
  fetch host redirects within itself (SEC18): need the network.
- The exact form of a LUX id as `LuxIdPlanner` writes it (SEC1): the task
  reads it. (The plan directory's name was read.)
- How `--force` reaches `IdmapBackupUploader` (SEC3) and what `latest()`
  returns before any plan exists (SEC21): the tasks check first.
- SQL-3's ten further sites (SEC34), SQL-2's two index functions (SEC32),
  `download_split`'s truncate (SEC39) and the sniffer's LMDB open (SEC45)
  were taken from the reports; the first site of each was read.
- The bucket policies, the build servers' rsync, `~/ENV3` packages and file
  modes under `~/.lux`.
- The reports did not read: `web/templates/` beyond three files,
  `cli/pg_maintain.py`, the per-source loaders other than bnf,
  `sources/wikidata/harvester.py`, `process/update/` beyond
  `replace_updates`, chai-engine.
