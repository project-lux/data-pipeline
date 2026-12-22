# Old code

Code the LUX pipeline **no longer needs or uses**. It is kept because other
users of this code might like to resurrect it.

Nothing in `lux_pipeline/` imports it, it is not installed with the package, no
test runs it, and it is not kept up to date as the rest changes.

## redis/

The stores that kept maps and caches in Redis. The identity map and the
reference queues moved to Postgres in 2026 (why, and what it gained:
`docs/idmap-migration.md`), then the last map, the record of failed fetches
(`networkmap`). Redis was taken out of the pipeline on 2026-12-22; the last
commit with it in place is `c94081eb`.

| Here | What it is | Was |
|---|---|---|
| `storage/idmap/redis.py` | `IdMap`, `ReferenceMap`, `NetworkOperationMap`, `MultiMap`, `TransitiveMultiMap` | `lux_pipeline/storage/idmap/` |
| `storage/cache/redis.py` | `RedisDataCache`, a record cache; it never had the whole cache interface (`AbstractCache`) | `lux_pipeline/storage/cache/` |
| `cli/redis_services.py` | what `lux initialize` (`--redis`, `--no-redis`) and `lux testinstall` did about Redis: pieces to put back, not a module that runs | `lux_pipeline/cli/_services.py`, `initialize.py`, `testinstall.py` |
| `sample_config/` | the sample map records that named Redis stores | `docs/sample_config/` |
| `tests/` | the tests of the above | `tests/` |
| `experiments/` | scripts that compared the Redis and Postgres maps, or copied one to the other. `legacy_compare.py` needs modules that went before Redis did | `experiments/` |

### Moving a configuration off Redis

`lux initialize --no-redis` used to do this. By hand, in each map record whose
`storeClass` starts `storage.idmap.redis.`:

* `IdMap`, `ReferenceMap` and `NetworkOperationMap`: change `redis` to
  `postgres` in the class and remove `host`, `port`, `db` and `maxItems`.
* `MultiMap` and `TransitiveMultiMap` (`redirects`, `record_refs`): delete the
  record; nothing in the pipeline reads them.

This changes where the map is kept and copies nothing. `networkmap`, `all_refs`
and `done_refs` fill again by themselves. **An identity map does not**: every
YUID in it is lost unless it is copied first, so back it up and move its
contents before changing its record.

### Bringing it back

1. Copy `redis/storage/idmap/redis.py` to `lux_pipeline/storage/idmap/` and, if
   wanted, `redis/storage/cache/redis.py` to `lux_pipeline/storage/cache/`.
2. `pip install redis` (and `fakeredis` for the tests), and add it to
   `pyproject.toml` and `requirements.txt`.
3. Name the class in the map's record, as in `redis/sample_config/`:
   `"storeClass": "storage.idmap.redis.NetworkOperationMap"` with `host`,
   `port` and `db`. `lux config check` reports those three as keys it does not
   know until they are back in `MAP` in `lux_pipeline/config_schema.py`.
4. Copy `redis/tests/test_redis_store.py`, `test_reference_batching.py` and
   `test_reference_queue_batching.py` to `tests/` under other names (two
   there have the same) and run them.
5. For the installer's questions and check, put back the pieces in
   `redis/cli/redis_services.py`; `git diff c94081eb -- lux_pipeline/cli`
   shows where each was.

## marklogic/

The client of a running MarkLogic server: reading, writing and searching its
records over REST. Nothing in the pipeline talked to a server any more. It was
taken out on 2026-12-22; the last commit with it in place is `39a9251c`.

**The MarkLogic export is not here and has not changed.** The documents are
still made by `lux export --type marklogic`, with the mapper
`lux_pipeline/sources/lux/marklogic/mapper.py` and the `marklogic` source
record, and loaded into MarkLogic with MLCP.

| Here | What it is | Was |
|---|---|---|
| `storage/marklogic/rest.py` | `MarkLogicStore`: documents, search and SPARQL over REST | `lux_pipeline/storage/marklogic/` |
| `storage/marklogic/cts.py`, `ml_lexer.py`, `query_token_rules.py`, `searchConfig.json` | building and parsing queries. `ml_lexer.py` uses names it does not define, and did before it moved | `lux_pipeline/storage/marklogic/` |
| `config_store_records.py` | what the configuration did with `"type": "marklogic"` records: pieces to put back, not a module that runs | `lux_pipeline/config.py`, `config_schema.py` |
| `sample_config/` | sample store records | `docs/sample_config/` |
| `experiments/experiment-incremental-update.py` | an early incremental update that wrote to a server; `lux update` replaced it | `experiments/` |

A configuration must no longer have a default record named `ml` or `marklogic`
(it stops the configuration loading), nor records of `"type": "marklogic"` (read
as an unknown type, logged and ignored). The `marklogic` record of `"type":
"results"` stays.

### Bringing it back

1. Copy `marklogic/storage/marklogic/` to `lux_pipeline/storage/`.
2. Put back the pieces in `marklogic/config_store_records.py`;
   `git diff 39a9251c -- lux_pipeline` shows where each was, and the lines in
   `lux testinstall` and the web UI that built and listed the stores.
3. Add the store's record, as in `marklogic/sample_config/`.
