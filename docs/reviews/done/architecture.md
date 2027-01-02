# Done: the architecture items of the 2026-12-25 assessment

Completed items from the architecture items of the 2026-12-25 assessment: 13 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### STO-2. A statement that did not prepare runs as plain SQL

- **Ids:** `STO-2` (assessment architecture and README: approved by Rob on 2026-12-25), `BUG8` (assessment bugs: the same bug)
- **Done:** PR #701 (merged 2026-12-25)

After one failed PREPARE, the idmap's `_run` raised `KeyError` for that statement and `_db_get` swallowed it, so `get` answered None for every key. `_prepare` now keeps each statement's plain form and `_run` executes it when the statement is not prepared; the subsidiary's hydration check goes through `_run`.

#### The same item in assessment 2026-12-25, bugs: BUG8. After one failed PREPARE the idmap answers None for every key

- **Ids:** `BUG8` (assessment bugs), `STO-2` (infrastructure review)
- **Done:** PR #701 (merged 2026-12-25)

`storage/idmap/postgres.py`: `_prepare` left `self._stmt[name]` unset on failure while promising a plain-SQL fallback, `_run` raised KeyError and `_db_get` swallowed it as None. `_run` now falls back to plain SQL and `_db_get` no longer swallows the KeyError.

#### The same item in assessment 2026-12-25, issues: STO-2. The idmap's PREPARE fallback

- **Ids:** `STO-2` (assessment README, approved 2026-12-25); `BUG8` (assessment bugs)
- **Done:** PR #701 (merged 2026-12-25)

After one failed PREPARE the idmap answered None for every key. #701 makes `_run` fall back to plain SQL when a PREPARE failed, as `_prepare` promised, so `_db_get` answers again.

### INF-1. The storage interface declared on the abstract bases, not probed

- **Ids:** `INF-1` (assessment architecture and README: an infrastructure-review finding approved by Rob on 2026-12-25); D3's main question (assessment architecture, decided 2026-12-25)
- **Done:** PR #704 (merged 2026-12-25)

What a store could do was found by probing it (`getattr`, `hasattr`, `callable(getattr(...))`, `inspect.signature`) at about 75 sites. The abstract bases now declare it (`iter_items`, `is_empty`, `close`, `portable_registry`, `master_name` on `AbstractMap`; `get_multi(..., strict=False)`, `has_update_token_multi`, `token_date`, no-op `optimize` and memory-cache methods on `AbstractIdmap`; `is_empty`, `close`, `sample` on `AbstractCache`) and about sixty probe sites are plain calls. `pg_maintain` decides "is it Postgres" by one `isinstance`. Identify's optional hooks, `release_claims`, the native backup probes and a queue's `queue_length` stay probes, each with a comment (the option Rob took).

#### The same item in assessment 2026-12-25, issues: INF-1. The storage interface declared on the abstract bases

- **Ids:** `INF-1` (assessment README, approved 2026-12-25)
- **Done:** PR #704 (merged 2026-12-25)

Callers probed stores with `hasattr` for methods the bases did not declare. #704 declares the storage interface on the abstract bases and makes the probe sites plain calls; identify's presence hooks and the backup's probes stay probes, with a comment (the option Rob took). AR7, AR8, IN2 to IN8, IN32, IN35, IN41 (architecture) and P15 (structure) waited on it.

### ART-1. The `Artifact` class

- **Ids:** `ART-1` (assessment architecture and README: approved by Rob on 2026-12-25); D8 (assessment architecture, decided 2026-12-25)
- **Done:** PR #703 (merged 2026-12-25)

`ArtifactCache` had 55 methods, 38 taking an artifact's name and rebuilding its record, `ArtifactRecord` and manifest entry at every step. `Artifact` (`artifacts/artifact.py`), built by `ArtifactCache.artifact(name, ...)`, holds the three, each read once, and takes the per-artifact methods; every caller moved to `cache.artifact(name).<method>()`, with no delegating methods left.

#### The same item in assessment 2026-12-25, issues: ART-1. The `Artifact` class

- **Ids:** `ART-1` (assessment README, approved 2026-12-25)
- **Done:** PR #703 (merged 2026-12-25)

#703 adds `Artifact` in `artifacts/artifact.py`: one artifact's record, manifest entry and state in one class. IN9 to IN16, IN18, AR5a and AR14 (assessment architecture) waited on it.

### CLI-1. `Installation`, `Prompter` and `PostgresServer` for `lux initialize` and `lux testinstall`

- **Ids:** `CLI-1` (assessment architecture and README: approved by Rob on 2026-12-25)
- **Done:** PR #702 (merged 2026-12-25)

`lux initialize` was fourteen module functions whose methods passed root, out, env and base around, and its Postgres probes a module of functions (`cli/_services.py`). `Installation` (`cli/initialize.py`) holds the installation being set up, `Prompter` the questions, and `PostgresServer` (`storage/postgres/server.py`) the server probes and `CREATE DATABASE`; `cli/_services.py` was deleted. Initialize's and testinstall's `DIR_KEYS` come from `config_schema.SETTINGS` (approved behaviour change: initialize also makes the other directory settings).

#### The same item in assessment 2026-12-25, issues: CLI-1. `Installation`, `Prompter` and `PostgresServer` for `lux initialize`

- **Ids:** `CLI-1` (assessment README, approved 2026-12-25)
- **Done:** PR #702 (merged 2026-12-25)

`lux initialize` and `lux testinstall` were functions sharing state; #702 gives them the classes `Installation`, `Prompter` and `PostgresServer`. IN23, IN28 and IN29 (assessment architecture) waited on it.

### IN2. `strict` on `get_multi`; `strict.py` goes

- **Ids:** `IN2` (assessment architecture; report finding STO-6; arch Q4); D3's first sub-decision (assessment architecture)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1

`storage/idmap/strict.py` found whether a map's `get_multi` takes `strict` by `inspect.signature`. `AbstractIdmap.get_multi(keys, chunk=1000, strict=False)` now declares it, `SnapshotIdMap.get_multi` takes it, identify, `lux update` and the subsidiary pass `strict=True`, and `strict.py` is deleted.

### IN3. `portable.py` calls what `AbstractCache` defines

- **Ids:** `IN3` (assessment architecture; report finding STO-7)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1

The portable backup probed each store for methods every store has. `storage/portable.py` now calls them plainly and reads `portable_registry` (True on the memory and Postgres idmaps) in place of `PortableIdMap.supports`' probes; no `hasattr`/`getattr`/`signature` is left in the file.

### IN4. The subsidiary's Redis-era probes and fallbacks (the code part)

- **Ids:** `IN4` (assessment architecture; report finding STO-8)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1
- **Remaining:** Redis mentions in two docstrings of `storage/idmap/subsidiary.py` and three lines of `docs/subsidiary-idmap.md` (to-do IN4, cleanup).

The subsidiary probed its master for `get`, `get_cluster`, `get_multi` and `has_update_token_multi` and re-implemented the abstract defaults as fallbacks. The probes and fallbacks are gone (every master is an `AbstractIdmap`), and the module docstring names Postgres and memory masters.

### IN5. The loader's `hasattr` on its datacache

- **Ids:** `IN5` (assessment architecture; report finding LDR-5)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1

`process/base/loader.py` guarded `checkpoint`, `defer_commits`, `resume_commits` and `flush` on its datacache with `hasattr`, for the tests' plain-dict caches. The guards are gone and the tests use `tests/cache_doubles.py` (`DictCache`, `RowCache`). The one `hasattr` left (`extract_index_data`) is IN1's.

### IN6. Fifteen dead guards in `cli/` (part)

- **Ids:** `IN6` (assessment architecture; report finding CLI-8)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1
- **Remaining:** guards in `cli/testinstall.py`, `upload.py`, `artifact.py`, `_handler.py` and the `BaseHandler` attribute reads in `cli/_entry.py` (to-do IN6, cleanup).

The guards for `len_estimate` (`cli/counts.py`, `cli/testinstall.py`), `clear` (`cli/clear.py`), the restore target's emptiness (`cli/restore.py`) and `keep_missing` (`cli/pg_maintain.py`) are plain calls and reads.

### IN7. "Empty?" and "subsidiary?" asked of the store

- **Ids:** `IN7` (assessment architecture; report finding CLI-9)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1

`lux restore` decided whether a target was empty by probing `env` and `iter_keys`, and `lux counts` decided "subsidiary" by `hasattr(store, "standing")`. They now call `store.is_empty()` and read `store.master_name`. `cli/write_refs.py`'s `queue_length` probe stays, with a comment, by INF-1's decision (a queue's waiting rows are not its rows); `counts.py`'s cheap count keeps its own rule, as the item said (no `count()` on the bases).

### IN23. Schema defaults and tables read, not restated (the `DIR_KEYS` part)

- **Ids:** `IN23` (assessment architecture; report finding LDR-10)
- **Done:** PR #702 (merged 2026-12-25), as part of CLI-1
- **Remaining:** the default map store, `CONFIG_CACHE_CLASS`, `RECORD_SOURCE_TYPES` and `Config.resolve_path` (to-do IN23, structure).

`DIR_KEYS` was listed three ways (initialize 9 keys, testinstall 7, `SETTINGS` 12). Both commands now build it from `config_schema.SETTINGS` (`cli/initialize.py:118`, `cli/testinstall.py:51`).

### IN32. `pg_maintain`: the probes, the token date and `keep_missing`

- **Ids:** `IN32` (assessment architecture; report finding CLI-4)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1
- **Remaining:** `expiry_scope` onto the Postgres `IdMap` and `_elapsed` (to-do IN32, structure).

`cli/pg_maintain.py`'s `_has` and `callable(getattr(idmap, ...))` probes became one `isinstance`; `token_date` moved to `AbstractIdmap.token_date`; `keep_missing` is read plainly once the type is certain.

### IN35. `records.py`: `sample` onto the caches

- **Ids:** `IN35` (assessment architecture; report finding REC-1)
- **Done:** PR #704 (merged 2026-12-25), as part of INF-1
- **Remaining:** `Ref` methods, `identity_graph` without `cli/`, `Reconciler.enable_debug`, `group_of` (to-do IN35, structure).

`records.sample` reached into a Postgres cache's `iterating_conn` to roll it back. It is now `AbstractCache.sample(n, typ=None, since=None)`, with `PooledCache.sample` ending its own iteration.
