# Done: the security items of the 2026-12-25 assessment

Completed items from the security items of the 2026-12-25 assessment: 25 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### SEC1. The Wikidata sender validates plan rows and the pointer (part 1: plans)

- **Ids:** `SEC1` (assessment security; finding WD-1)
- **Done:** PR #710 (merged 2027-01-02), with #745 (merged 2027-01-02, the `record_names` follow-up once #724 was in)
- **Remaining:** part 2, the signing of idmap backups (branch `signed-backups`, no PR), and the bucket-policy confirmation: see the SEC1 (remainder) to-do entry.

`LuxIdUploader.fetch_latest` used the S3 pointer `latest-plan.json` unchecked and `read_plan` checked only the header row, so anyone able to write under `wikidata/prod/` could make the bot add or strip any P13591. Now every plan row is validated (`LUX_ID` pattern in `sources/wikidata/base.py`, `QID`, the transfer's actions), the pointer's `plan` and `url` are checked, and, as Rob added, plans are signed: an HMAC over the plan files, the directory name and the pointer token in `signature.json` (`UploadSignature` in `process/base/uploader.py`, key `~/.lux/keys/<upload>.key`); an unsigned plan is refused unless `--allow-unsigned`, a wrong signature always.

### SEC2. An S3 key stays below the download directory

- **Ids:** `SEC2` (assessment security; finding S3-1)
- **Done:** PR #712 (merged 2027-01-02)

`S3Transfer.listing` joined each object key to the destination unchecked, so a key with `..` under a synced prefix was written outside `dumps_dir`. The base class `Transfer` gained the classmethod `path_problem(rel)` (absolute, `..` or empty segment, backslash, NUL), and `S3Transfer.listing` raises on a key that fails it.

### SEC5. Completion never expands a configuration name

- **Ids:** `SEC5` (assessment security; finding SW-2)
- **Done:** PR #705 (merged 2027-01-02)
- **Remaining:** decision 2 (refuse a record key outside `KEY_RE` when the configuration is read) was kept out of the approval: see the SEC5 (decision 2) to-do entry.

The bash completion script handed configuration names to `compgen -W`, which expands them, so a configuration file named `$(...)` ran in the operator's shell on Tab. `completion.names()` now returns only names matching `config_store.KEY_RE`, and the script matches configuration names in its own loop under `set -f` instead of `compgen -W`.

### SEC6. The feed walk stays on the feed's site, with timeouts

- **Ids:** `SEC6` (assessment security; finding SC-1)
- **Done:** PR #706 (merged 2027-01-02)

The harvester followed any `last`/`prev`/resumption URL a feed gave and had no timeouts, so a spoofed feed could point it at any reachable address (the EC2 metadata service) and store the answer as a page. As amended by Rob, the walk stays within the collection URL's registrable domain (`site_of` in `process/base/harvester.py`, Public Suffix List), with 10 s to connect, 120 s for a collection, page or OAI-PMH list, 30 s for a record, and two retries for a timed-out collection or page. (The optional `harvest_hosts` key was not added, as recommended; the IMDSv2 requirement is in the operational to-do entry.)

### SEC8. The QLever token is not logged (part 1)

- **Ids:** `SEC8` (assessment security; finding QL-1)
- **Done:** PR #739 (merged 2027-01-02)
- **Remaining:** the `Authorization: Bearer` header in place of the `access-token` URL parameter, and token rotation at each start: see the SEC8 (remainder) to-do entry.

qlever-control echoes `qlever-server ... -a <token>`, and `_run` logged every line, so the token reached driver.log, the console and the web run view. `_run` now logs the token as `***`; as Rob amended, `lux initialize` makes the local reference graph's token up front (`QleverStorage.is_local`, `read_token`, `Installation.ensure_refgraph_token`), and a graph on another machine keeps its operator's token. `docs/refgraph.md` says `ps` still shows it.

### SEC10. `maxGrowth` and a per-tab diff for the Sheet

- **Ids:** `SEC10` (assessment security; finding SH-1)
- **Done:** PR #723 (merged 2027-01-02)
- **Remaining:** pipeline-configs #87 open (`maxGrowth` 0.25 on the Sheet's artifact records). Two follow-up questions to Rob: see the SEC10 (follow-ups) to-do entry.

`ArtifactCache` refused a file that shrank past `maxShrink` but let growth and substitution through, so any editor of the Google Sheet could change identity in bulk. A new optional key `maxGrowth` (catalogued in `config_schema.py`) refuses a file whose row count grows by more than that share without `--force` (`GrowthError`; a tab that had 0 rows is judged as from 1), and `SheetArtifact.generate` logs "N added, M removed" per tab and records the counts in `made_from`.

### SEC11. A confidence floor and canonical check for AI links

- **Ids:** `SEC11` (assessment security; finding AI-1)
- **Done:** PR #728 (merged 2027-01-02)
- **Remaining:** pipeline-configs #89 open (`minConfidence` 0.75, `maxGrowth` 0.5 on `ai_links`; merge after #87). Open questions on chai's confidence scale: see the SEC11 (follow-ups) to-do entry.

Every current chai `sameAs` row became an `equivs` pair, with no floor, no cap and no check that `other` was canonical. `AiResults` now leaves a `sameAs` row whose `other` is not a canonical record URI out at pull (`left_out`, reason `other_not_canonical`), and the configuration sets the floor and the growth cap.

### SEC15. Secrets are not written to records or shown

- **Ids:** `SEC15` (assessment security; finding CF-1)
- **Done:** PR #719 (merged 2027-01-02)

An install with no `.env` wrote the Postgres password into `caches.json` (umask permissions), and `lux config show` and the web config page printed it. `config_schema.SECRET_KEYS = ("password",)`; `lux config show`/`diff` and the web render such a value `***` and a submitted `***` keeps the stored value; `lux initialize` always writes the password to the 0600 `.env` (a value with a line break or `${` is refused), never into a record.

### SEC16. `*Class` paths resolve inside `lux_pipeline` or a listed root

- **Ids:** `SEC16` (assessment security; finding CF-2)
- **Done:** PR #724 (merged 2027-01-02), #745 (merged 2027-01-02)

`process/utils/objects._resolve` imported a bare dotted path before the `lux_pipeline.`-prefixed one, so any importable top-level module of the same name won. As Rob chose, `_resolve` tries `lux_pipeline.<path>` first and imports a path outside the package only when its top-level name is in the system key `extension_roots` (passed from `Config`, no module global); everywhere a class path is resolved (rules, uploaders, loaders, AI processors, artifact generators) honours the same roots.

### SEC17. A configuration check does not import outside the package

- **Ids:** `SEC17` (assessment security; finding SW-3)
- **Done:** PR #724 (merged 2027-01-02), one PR with SEC16

`RecordCheck.class_problems` and the web validate/diff routes imported any `*Class` value from request data. The new optional system key `extension_roots` (a list of top-level package names, default empty, in `config_schema.py`) bounds what is imported; a path outside `lux_pipeline` and the listed roots is reported without importing. It is an error, not the approved "warning: not checked here" (question 17 to Rob: recommended, as the runtime refuses it anyway). pipeline-configs needed no change.

### SEC21. A `--file` Wikidata send is checked against the latest plan

- **Ids:** `SEC21` (assessment security; finding WD-3)
- **Done:** PR #721 (merged 2027-01-02)

A machine that set `LUX_CANONICAL_IDMAP` to its own map and had the bot credentials could send its own YUIDs with `lux upload --type wikidata_ids --file <plan>`. `LuxIdUploader.uploads_from` now refuses a `--file` plan whose summary's `machine` is not the latest pointer's, with no `--force`, as an extra guard beside SEC1's signing.

### SEC22. `Retry-After` has a ceiling

- **Ids:** `SEC22` (assessment security; finding WD-2)
- **Done:** PR #715 (merged 2027-01-02)

One `Retry-After: 99999999` could park the Wikidata sender that long. `WikidataApi.MAX_WAIT = 3600` caps the wait at both sites in `process/network/wikidata.py`.

### SEC23. `BotEdits` reads only Wikidata's API

- **Ids:** `SEC23` (assessment security; finding WD-4)
- **Done:** PR #718 (merged 2027-01-02)

The artifact record's `api` key could point the bot's edit history, which decides `replace` and `remove` rows in the next plan, anywhere. `BotEdits.record_problems` now requires `api`, when set, to be https on `wikidata.org` or a subdomain; the key is kept so `test.wikidata.org` stays possible.

### SEC27. A local override's key is checked

- **Ids:** `SEC27` (assessment security; finding SW-4)
- **Done:** PR #707 (merged 2027-01-02)

`lux config set '@../../x' k v --local` wrote an override file wherever the user could write. `ConfigStore.change_local` now raises `ConfigError` for a `@type` not in `schema.RECORD_TYPES` and for a key failing `KEY_RE`, and `LocalOverrides.write` refuses a key with a path separator.

### SEC32. `CREATE DATABASE` composed with `sql.Identifier`

- **Ids:** `SEC32` (assessment security; findings SW-9 = SQL-2)
- **Done:** PR #709 (merged 2027-01-02), with SEC33 and SEC35

`CREATE DATABASE "{name}"` was an f-string with the name from `--dbname` or the initialize prompt, and `_drop_indexes`/`_recreate_indexes` spliced index names. `PostgresServer` (`storage/postgres/server.py`) now composes `CREATE DATABASE` with `psycopg2.sql.Identifier` after `StoreName.problem`, and the two index functions in `storage/postgres/base.py` compose their names the same way.

### SEC33. `pg-tune --idmap-table` validated

- **Ids:** `SEC33` (assessment security; finding SQL-1; open since the 2026-11 scan)
- **Done:** PR #709 (merged 2027-01-02)

The `--idmap-table` value reached SQL printed for the `postgres` superuser to run, unvalidated. `cli/pg_tune.py` now checks it with `StoreName.problem(args.idmap_table, "--idmap-table")` before `Tuning.measure`.

### SEC34. The caches' key column is allow-listed

- **Ids:** `SEC34` (assessment security; finding SQL-3)
- **Done:** PR #711 (merged 2027-01-02)

The Postgres caches interpolated `_key_type`, a column name, into eleven SQL statements with no allow-list. `PooledCache.KEY_COLUMNS = ("identifier", "yuid")` and `_key_column(value)`, which raises `ValueError`, are applied at every site in `storage/cache/postgres.py`.

### SEC35. `pg-tune`'s printed psql lines quote the database

- **Ids:** `SEC35` (assessment security; finding SQL-4)
- **Done:** PR #709 (merged 2027-01-02)

Four printed `psql ... -d {database}` lines in `storage/postgres/pg_tune.py` did not quote the database name. It now goes through `shlex.quote` in `run` and `show`.

### SEC36. Google credential files must be private (part 1)

- **Ids:** `SEC36` (assessment security; finding SH-2)
- **Done:** PR #737 (merged 2027-01-02)
- **Remaining:** the `data_dir/google_sheet_id.txt` fallback (held back because #723 edited the same test): see the SEC36 (remainder) to-do entry.

The Sheets client only warned on a readable service-account key and never checked the OAuth client file or the token; old `token.json`/`credentials.json` in `data_dir` were still read. `check_private(path)` beside `write_private` in `process/utils/io.py` now refuses (with the `chmod 600` to run) for all three Google files and the Wikidata bot credentials, and the `data_dir` credential fallbacks are removed.

### SEC37. A readable `.env` holding a secret is reported (part 1: the warning)

- **Ids:** `SEC37` (assessment security; finding EN-1)
- **Done:** PR #730 (merged 2027-01-02)
- **Remaining:** the refusal, once the build servers' files are checked: see the SEC37 (remainder) to-do entry.

A 0644 `.env` holding `LUX_PG_PASSWORD` was read with no word. `EnvFile.warning()` (`environment.py`) names a group/other-readable file that sets a variable ending `PASSWORD`, `TOKEN` or `DSN`, and the `chmod 600` to run; `runtime.warn_readable` logs it once per process and file. `env.template` says to keep the file 0600.

### SEC38. No bare `except:` around network and record handling (part 1: the collector)

- **Ids:** `SEC38` (assessment security; finding SC-5)
- **Done:** PR #744 (merged 2027-01-02), with SEC43a
- **Remaining:** the harvester site and the fetcher sites: see the SEC38 (remainder) to-do entry.

Bare `except:` swallowed `KeyboardInterrupt` and `SystemExit`, so Ctrl-C during a crawl was recorded as a failure and the loop went on. The six sites in `process/collector.py` are now `except Exception:`.

### SEC40. rsync: `--` before the source; `options` retired

- **Ids:** `SEC40` (assessment security; finding SC-7, and the rsync option pass-through open since 2026-11)
- **Done:** PR #732 (merged 2027-01-02)
- **Remaining:** operational only: `rsync --version` on both build servers against the 2025-01 client CVEs (in the operational to-do entry).

`RsyncTransfer.command` passed a record's `options` list to rsync and put the source where a leading `-` made it an option. `--` now ends rsync's options before the source and destination, and the `options` key is removed from the command and `config_schema.py` (a record still setting it fails with "unknown rsync keys"; no live record did). pipeline-configs: no change.

### SEC41. `git clone --`

- **Ids:** `SEC41` (assessment security; open since the 2026-11 scan)
- **Done:** PR #727 (merged 2027-01-02)

`lux initialize --clone URL` ran `git clone url target`, so a URL beginning with `-` was a git option. The argv is now `["git", "clone", "--", url, target]`.

### SEC42. Fetch templates over https (part 1)

- **Ids:** `SEC42` (assessment security; open since the 2026-11 scan)
- **Done:** PR #740 (merged 2027-01-02)
- **Remaining:** pipeline-configs #92 open (lcsh, lcnaf, lcdgt `fetch`, lcdgt `remoteDumpFile`, wikipedia `fetch` to https; each host was checked to 301 to https on the same host and answer the same). ORCID's template stays http: see the SEC42 (remainder) to-do entry.

Five live fetch templates were plain http. `RecordCheck.url_problems` now warns (for every record type) on a `fetch`, `remoteDumpFile` or `input_files` URL over http, not on an `http://` namespace; the shipped samples were switched to https.

### SEC43a. The collector's `done` is a set

- **Ids:** `SEC43` part a (assessment security; finding SC-8). Also the "`done` becomes a set" step of `P3` (assessment structure), which finds it done.; also `SEC43a`
- **Done:** PR #744 (merged 2027-01-02), with SEC38's collector sites

`Collector.collect` kept the URIs it had dealt with in a list tested with `in`, quadratic in the size of the crawl. It is now a set (only ever added to and tested); the new `tests/test_collector.py` pins the acquire calls, in order, and the equivalents written, as main gave them.

#### The same item in assessment 2026-12-25, structure: P3. `Collector.collect`: `done` as a set (part)

- **Ids:** `P3` (assessment structure), `SEC43a` (assessment security)
- **Done:** PR #744 (merged 2027-01-02)
- **Remaining:** the method extraction (`_canonical`, `_keep`, `_follow`, `_rewritten`, `_unique_per_record`) and `base` as a set: P3 in the structure to-do list.

`done` in `Collector.collect` was a list used only for membership; SEC43a made it a set (the register's shared part of P3 and SEC43a, done once, by SEC43a) and added `tests/test_collector.py`.

### SEC1 (part 2). Idmap backups are signed, and restore checks the signature

- **Ids:** `SEC1` (assessment security; finding WD-1), its part 2
- **Done:** the `signed-idmap-backups` PR (2027-01-02)
- **Remaining:** local `lux backup` signing, the key's safe copy, the bucket policy and the switch to signed plans: `SEC1 (remainder)` in `../to-do-2027-01-02/security.md`.

`IdmapBackupUploader` signs each backup (`UploadSignature`): an HMAC-SHA256 over every file's SHA-256, the directory's name and the update token. The key is the machine's own, `~/.lux/keys/idmap_backup.<alias>.key`, so a restore elsewhere reads the key the signature names. `lux restore` checks the signature before it replaces the idmap. A wrong signature is always refused. An unsigned backup, and a signed one whose key is lost, need `--allow-unsigned`; the second still has its files checked against the signature. These are Rob's answers to Q15 and Q16 (2027-01-02).
