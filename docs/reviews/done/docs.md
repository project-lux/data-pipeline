# Done: the plans and reports that were in `docs/`

Completed items from the plans and reports that were in `docs/`: 6 entries, each with the PR that did
it and a line or two of what was wrong and what changed. A "Remaining" line
names what is left, and that remainder is an entry in `../to-do-2027-01-02/`
under the same id.

### IDM-MIG. Identity map and reference queues moved from Redis to Postgres

- **Ids:** `IDM-MIG` (docs/idmap-migration.md)
- **Done:** before 2026-11 (the migration); Redis removed from the pipeline 2026-12-22 (its stores and the migration scripts `migrate-idmap.py`, `compare-idmap.py`, `idmap-survey.py`, `bench-idmap-workload.py`, `migrate-refs.py` are in `old/redis/`; see `old/README.md`)

One Redis process held 97.5M keys in 23.9 GB and persisted by `fork()`, so peak memory approached twice the dataset during a build, and persistence was paid for on four rebuildable maps to protect the one that cannot be regenerated (the identity map). The identity map (`storage.idmap.postgres.IdMap`) and then the reference queues (`storage.idmap.postgres.ReferenceMap`) were moved to Postgres: copied and verified (`migrate-idmap.py --verify-pct 0.1`, ~17 min for 97.5M keys), the backends compared on real keys with writes (`compare-idmap.py --keys 20000 --writes`), then switched by the map records' `storeClass`. `IdentityResolver`'s five direct Redis pipeline uses became `get_multi()`, `assign_bulk()` and `delete_empty_yuids()` on every backend, verified to give identical map state and stats.

One merge slice (`run-merge.py 0 48`, ~983k records), same machine, same data:

| run | idmap | shared_buffers | wall | ms/record |
|---|---|---|---|---|
| 1 | redis | 128 MB | 53m 59s | 3.30 |
| 2 | postgres | 128 MB | 57m 59s | 3.54 |
| 3 | postgres + LMDB tier | 32 GB | 45m 29s | 2.78 |
| 4 | **postgres** | **32 GB** | **38m 00s** | **2.32** |

30% faster per slice, Redis gone, 24 GB returned. The backend swap and the server tuning were never separable: Postgres was slower than Redis until `shared_buffers` was sized for the machine.

Discarded: an LMDB read tier (a frozen `uri -> yuid` / `yuid -> members` snapshot rebuilt from Postgres every run) was faster per lookup (2.1 us against 18.6 us) but once the buffer pool was right it made the slice 7.5 minutes slower, plus 5.4 minutes to build, because it moved lookups off a warm buffer pool onto a memory-mapped file the OS had to fault in; scoping it to objects and works served only 7.9% of merge's reads, and maintaining it incrementally was moot. (The snapshot merge reads today, made once after identify, came later: `docs/performance.md` §2.3.) What the migration taught about the schema, server settings, queue concurrency and cost traps is in `docs/idmap-storage.md`.

### DEVBOX-INSTALL. databox_dev installed, 2026-12-14

- **Ids:** `DEVBOX-INSTALL` (docs/devbox-install-2026-12-14.md)
- **Done:** 2026-12-14 and 15 (the state at the end of the install, not checked against the box since; the problems it found are the `DEV-` entries of the outstanding list)

The dev box installed from `docs/install.md`. Where things are:

| | |
|---|---|
| Machine | `databox_dev` (ip-10-5-34-67): 16 cores, 62 GB RAM, one 1.9 TB filesystem |
| Python | 3.12, `~/lux/ENV` |
| data-pipeline | `~/lux/dev/data-pipeline` |
| pipeline-configs | `~/lux/pipeline/pipeline-configs` |
| Data (`input`, `files`, `indexes`, `logs`, `temp`) | `~/lux/pipeline` |
| `.env` | `~/.lux/.env`; `LUX_LOCAL_CONFIG=local`, so local overrides are in `~/lux/pipeline/local` |
| Postgres | 16, the systemd unit `postgresql@16-main`; database `rs2668` |
| Updating both checkouts | `~/lux/update.sh` |

Local overrides (`--local`), not in pipeline-configs:

* **wikimedia** reads the dated dump directory `commonswiki/20261201/` (`rsync.source`, `rsync.include` of that date's `pages-articles-multistream` parts, `rsync.delete true`), because the mirror's `latest/` kept links to the previous dump's parts and `rsync -L` stopped on them (the recipe is in `docs/install.md`).
* **viaf** disabled: its download answered 403, and a configured source never loaded blocks the build through its `reconcile_id` index.

`LUX_MAX_WORKERS` not set: a command with no `--max-workers` uses 13 (cpus - 3).

Put there by hand: `~/.lux/google-token.json`, the Google sign-in the `google_sheets` artifact needs (Rob, 2026-12-15; without it `google_sheets`, `entity_judgments`, `record_fixes` and `rule_tables` cannot be made and the build is blocked); `~/lux/pipeline/files/sameAs/matches-llm.csv`, copied from the build server for `llm_matches` (since replaced by `ai_links`, which needs `LUX_CHAI_DSN` or a dump read with `--read`).

Not loaded: VIAF (`https://viaf.org/api/download/files` answered 403), BNE (every `www.bne.es/media/datosgob/...-JSON.zip` answered 403), wikipedia (no download URL), pleiades (disabled in pipeline-configs until its loader streams the file: parsing its 1.87 GB file in all 12 workers, about 10 GB each, was the second of two OOM kills that stopped Postgres during the install).

What the loads took:

| Source | Workers | Time | Records |
|---|---|---|---|
| wikidata (156 GB dump) | 16 | 6 h 16 min; one slice alone 3 h 8 min (gzip decompression bounds it, not Postgres) | ~112M in the datacache; `wikidata.reconcile_id` 28,776,094 entries |
| wikimedia (138 parts, 131 GB) | 12 | 4 h 30 min | 81,418,227 |
| orcid (24 shards) | 16 | 79 min | ~5.7M |
| ils | 12 | 49 min | 40,418,422 (82 GB) |
| bnf | 8 | 21 min | 2,880,472 |
| ypm (its export) | | 5 min | ~2.7M |
| gbif (its export) | 4 | 2 min | ~462k |
| aat, ulan, tgn (their exports) | | 4 min together | 59,602 / ~410k / ~3.0M |
| geonames, ror | | 3 min together | ~13.5M / ~149k |
| lcdgt | 2 | seconds | 2,571 |

Every artifact was then made in about 45 minutes (`lux artifact --stale`). Disk after the loads and the artifacts: 1.1 TB used, 895 GB free; Postgres 625 GB (wikidata 233, orcid 124, wikimedia 104, ils 82). Downloaded dumps that can go if space runs short: wikidata 146 GB, wikimedia 123 GB, orcid 59 GB, yul 16 GB. Wikidata's slice 7 failed and was loaded again alone (`--my-worker 7 --prefix ~/lux/pipeline/logs/retry/load-2026-12-15-055057`; the recipe is in `docs/rebuild.md` 1.2).

### INC-LIVE1. First live update, databox_dev, 2026-12-22

- **Ids:** `INC-LIVE1` (docs/incremental.md, "The first live update")
- **Done:** 2026-12-22; PRs #574, #575

The first `lux update` over a week of harvested changes of ycba, ypm and yuag (to 2026-12-14: 1,052 creates, 26,199 updates, 3,819 deletes): changes 6 s; reconcile of 27,251 records 2 min; identify 87 s (1,054 clusters changed, 1,051 YUIDs minted, 1,253 links refused); the idmap backup 4 min; merge of 27,245 clusters 29 s; cascade 2.5 min over 117 candidates (93 deleted, 98 kept as reachable, 19 kept as never deleted); export 84 s. The merge first failed on a Postgres connection the cache's `put_all` had closed (PR #574). The patch: 24 MB of records, a 45 MB MarkLogic file, 93 deletes, and two SPARQL Update files of 212 MB and 190 MB plain, 19 MB each gzipped, which is why they are written gzipped (PR #575). On the middle tier's side (qlever-middletier PR #70, `apply_update`) the patch applied to the distribution store's overlay in 49 s and read back correctly through `LmdbCache`; the SPARQL Update side ran against a stand-in index (57 operations in 28 requests, 58 s) and survived `qlever stop` / `start --persist-updates`. The spike before it (2026-12-21) measured the full reference graph in QLever and the feeds' volumes; what it showed about the query shape is in `docs/incremental.md`, "Why the reachability check is written this way".

### DF-6. data-files.md's tables are out of date in places

- **Ids:** `DF-6` (docs/reviews/outstanding.md)
- **Done:** 2027-01-02, in the docs tidy that emptied docs/ of reviews (this branch)

`docs/data-files.md` was rewritten as a current reference: files named by the symbol that reads them, with no `file:line` references; `lib_okay_parts.json` moved to "Files no longer read" (nothing reads it); `unidentified_people_ulan.csv` listed as package data, the `unidentified_people_ulan` entity-judgments member, made by `artifacts/getty.py`; `sameAs/matches-llm.csv` / `llm_matches` replaced by the `ai_links` artifact. All four corrections DF-6 asked for are made.

### DEV-23. How to run one failed slice of a load again

- **Ids:** `DEV-23` (outstanding)
- **Done:** the docs reorganisation of 2027-01-02 (this change)

`docs/rebuild.md` §1.2 now says how: `lux load --my-worker N --prefix <the failed run's directory name under another parent>`, so the slice's index rows complete the same set.

### OUT-47. What the sort of 2026-12-25 left undecided about `docs/`

- **Ids:** `Decisions for Rob 47` (outstanding)
- **Done:** the docs reorganisation of 2027-01-02 (this change), at Rob's request that `docs/` hold documentation only

(a) The "looked at and not proposed" appendix went to `done/declined.md`. (b) The migration history of `idmap-migration.md` went to the IDM-MIG entry, and the file became `docs/idmap-storage.md`. (c) `performance-backlog.md` became `docs/performance.md`, with its citations in `pg_tune.py`, `storage/idmap/postgres.py` and `tests/test_pg_tune.py` updated. (d) The databox_dev install note became the DEVBOX-INSTALL entry, and its general how-tos moved into `rebuild.md` and `install.md`.
