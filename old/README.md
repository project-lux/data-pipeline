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
