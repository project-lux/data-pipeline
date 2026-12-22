"""What `lux initialize` and `lux testinstall` had for Redis. Not runnable as
it is: the names it uses (`_services`, `ask`, `record_file`, `change_record`,
`read_json`) are `lux_pipeline/cli/initialize.py`'s. See old/README.md.
"""

import sys

import redis


# --- lux_pipeline/cli/_services.py ------------------------------------------


def redis_settings(map_record, map_defaults=None):
    """``{host, port, db}`` for a map record over the map defaults."""
    merged = dict(map_defaults or {})
    merged.update({k: v for k, v in (map_record or {}).items() if v is not None})
    return {"host": merged.get("host") or "localhost", "port": int(merged.get("port") or 6379),
            "db": int(merged.get("db") or 0)}


def redis_targets(map_records, map_defaults=None):
    """Distinct ``(host, port)`` of every map record whose storeClass is a
    redis store; empty when the configuration uses none."""
    seen = []
    for rec in map_records:
        cls = (rec or {}).get("storeClass") or (map_defaults or {}).get("storeClass") or ""
        if "redis" not in str(cls).lower():
            continue
        s = redis_settings(rec, map_defaults)
        key = (s["host"], s["port"])
        if key not in seen:
            seen.append(key)
    return seen


def probe_redis(host, port, timeout=5):
    """PING and the server version; raises on failure."""
    r = redis.Redis(host=host, port=port, socket_connect_timeout=timeout, socket_timeout=timeout)
    try:
        r.ping()
        version = r.info("server").get("redis_version", "?")
    finally:
        try:
            r.close()
        except Exception:
            pass
    return f"redis {version} at {host}:{port}"


# --- lux_pipeline/cli/initialize.py -----------------------------------------


def redis_maps(cfgs):
    """The names of the map records kept in Redis, sorted."""
    default = (cfgs.defaults.get("map") or {}).get("storeClass") or ""
    return sorted(n for n, r in cfgs.map_stores.items()
                  if "redis" in str(r.get("storeClass") or default).lower())


def probe_redis(cfgs):
    """``[(ok, detail)]`` for each Redis server a map record names."""
    out = []
    for host, port in _services.redis_targets(cfgs.map_stores.values(), cfgs.defaults.get("map") or {}):
        try:
            out.append((True, _services.probe_redis(host, port)))
        except Exception as e:
            out.append((False, f"{host}:{port}: {type(e).__name__}: {str(e).strip()}"))
    return out


# the Postgres store for each Redis one that has one
REDIS_TO_POSTGRES = {
    "IdMap": "storage.idmap.postgres.IdMap",
    "ReferenceMap": "storage.idmap.postgres.ReferenceMap",
    "NetworkOperationMap": "storage.idmap.postgres.NetworkOperationMap",
}
# Redis-only stores that nothing in the pipeline reads (the redirects and
# record_refs maps): their records are removed rather than moved
REDIS_UNREAD = ("MultiMap", "TransitiveMultiMap")
REDIS_KEYS = ("host", "port", "db")


def move_maps_to_postgres(cfgs, out=print, local=None):
    """Rewrite every map record kept in Redis to use Postgres: the store
    class swapped for the Postgres one and Redis's host / port / db
    dropped (the Postgres maps use the cache defaults' database); a map
    whose Redis store nothing reads is removed. With `local` (a
    checkout's `LocalOverrides`) each change is a local override and the
    checkout is not written (`change_record`). Returns the names left in
    Redis (a store with no Postgres equivalent)."""
    default = (cfgs.defaults.get("map") or {}).get("storeClass") or ""
    left = []
    for name in redis_maps(cfgs):
        fn, rec = record_file(cfgs, lambda r, n=name: r.get("type") == "map" and r.get("name") == n,
                              local)
        if fn is None:
            left.append(name)
            out(f"  {name}: no record file found to change")
            continue
        cls = str(rec.get("storeClass") or default).rsplit(".", 1)[-1]
        if cls in REDIS_TO_POSTGRES:
            rec["storeClass"] = REDIS_TO_POSTGRES[cls]
            for k in REDIS_KEYS:
                rec.pop(k, None)
            written = change_record(fn, rec, local)
            out(f"  {name}: {fn.name} -> {rec['storeClass']}"
                + (f" (local override {written})" if local is not None else ""))
        elif cls in REDIS_UNREAD:
            written = change_record(fn, None, local)
            out(f"  {name}: removed {fn.name} (a Redis {cls}, which nothing in the pipeline reads)"
                + (f" (local override {written})" if local is not None else ""))
        else:
            left.append(name)
            out(f"  {name}: left in Redis ({cls} has no Postgres store)")
    return left


def is_redis_map(rec):
    return (isinstance(rec, dict) and rec.get("type") == "map"
            and "redis" in str(rec.get("storeClass") or "").lower())


def off_redis(directory):
    """Whether the map records in `directory` have been moved off Redis:
    there are some, and none names a Redis store."""
    maps = []
    for fn in directory.glob("*.json"):
        try:
            rec = read_json(fn)
        except ValueError:
            continue
        if isinstance(rec, dict) and rec.get("type") == "map":
            maps.append(rec)
    return bool(maps) and not any(is_redis_map(r) for r in maps)


def redis_choice(args, names, reachable):
    """True to keep the maps in Redis, False to move them to Postgres, None
    to leave the configuration as it is (no flag and no one to ask)."""
    if getattr(args, "redis", False):
        return True
    if getattr(args, "no_redis", False):
        return False
    if not sys.stdin.isatty():
        return None
    state = "is running" if reachable else "is not reachable"
    return ask(f"The maps {', '.join(names)} are kept in Redis, which {state}. "
               f"Keep using Redis for them? (no: Postgres instead)")


# `CommandHandler.add_args`:
#
#   ap.add_argument("--redis", action="store_true",
#       help="Keep the maps the configuration puts in Redis there, without asking")
#   ap.add_argument("--no-redis", action="store_true",
#       help="Move the maps the configuration puts in Redis to Postgres, without asking")
#
# and in `CommandHandler.process`, after Postgres is probed:
#
#   if self.ensure_redis(cfgs, args, local=cfgs.local if self.checkout else None):
#       # records were rewritten
#       cfgs = Config(basepath=str(basepath))
#   elif self.redis_problem:
#       problems.append("redis")


class InitializeHandler:
    """The method of `initialize.CommandHandler`."""

    def ensure_redis(self, cfgs, args, out=print, local=None):
        """Probe the Redis the map records name and settle whether they stay
        there (``--redis``), move to Postgres (``--no-redis``), or, with no
        flag, whatever the person at the keyboard says; with no one there
        the configuration is left alone. Sets ``redis_problem`` when the
        maps stay in a Redis that does not answer. Returns True when
        records were rewritten."""
        self.redis_problem = False
        names = redis_maps(cfgs)
        if not names:
            out("  redis: not used by this configuration")
            return False
        probes = probe_redis(cfgs)
        for ok, detail in probes:
            out(f"  redis: {'OK' if ok else 'NOT REACHABLE'}: {detail}")
        reachable = all(ok for ok, _ in probes)
        keep = redis_choice(args, names, reachable)
        if keep is False:
            out("  maps: moving the maps kept in Redis to Postgres")
            move_maps_to_postgres(cfgs, out, local)
            return True
        if not reachable:
            out(f"  redis: the maps {', '.join(names)} need it; start it, "
                f"or rerun with --no-redis to keep them in Postgres")
            self.redis_problem = True
        return False


# --- lux_pipeline/cli/testinstall.py ----------------------------------------
#
# The check's row, after "postgres reachable" (False: not required, a WARN):
#
#   ("redis reachable", self.check_redis, False, "configs"),


class TestinstallHandler:
    """The method of `testinstall.CommandHandler`."""

    def check_redis(self):
        targets = _services.redis_targets(self.cfgs.map_stores.values(), self.cfgs.defaults.get("map") or {})
        if not targets:
            return "not used by this configuration"
        return "; ".join(_services.probe_redis(host, port) for host, port in targets)
