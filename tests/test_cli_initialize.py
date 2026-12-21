"""`lux initialize` and `lux testinstall`: the layout, the configuration
copies, the .env, the checkout mode, and the step-by-step checks."""

import json
import os
import sys
from argparse import Namespace
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline import runtime
from lux_pipeline.cli import initialize, testinstall
from lux_pipeline.config import Config

PIPELINE_CONFIGS = ROOT.parent / "pipeline-configs"


from lux_pipeline.cli import _services


@pytest.fixture(autouse=True)
def _no_network(monkeypatch, tmp_path):
    """initialize fetches the Linked Art schemas and probes the servers;
    answer with a tiny schema and reachable servers."""
    class Resp:
        text = '{"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}'

        def raise_for_status(self):
            pass

    monkeypatch.setattr(initialize.requests, "get", lambda url, **kw: Resp())
    monkeypatch.setattr(_services, "probe_postgres", lambda s, timeout=5: f"PostgreSQL 16 at {_services.describe_postgres(s)}")
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: f"redis 7 at {h}:{p}")
    # the database offer: not a tty, so nothing is asked or created unless a test says so
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (False, True))
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: False, raising=False)
    # the machine alias suggested (and, with no one to ask, taken)
    monkeypatch.setattr(initialize.socket, "gethostname", lambda: "Build_Box.example.org")
    # a home whose ~/.lux/.env exists, so the offer to write it is not made
    # unless a test removes it; never the real one
    home = tmp_path / "_home"
    (home / ".lux").mkdir(parents=True)
    (home / ".lux" / ".env").write_text("LUX_BASEPATH=/elsewhere\n")
    monkeypatch.setenv("HOME", str(home))
    # a new installation clones pipeline-configs; these tests use the samples
    # unless they say otherwise (REAL_DEFAULT puts the clone back)
    monkeypatch.setattr(initialize.CommandHandler, "default_configuration",
                        lambda self, root, out=print: self.install_samples(root, out))


REAL_DEFAULT = initialize.CommandHandler.default_configuration


def init(rest, home=False, alias="build_box"):
    """`lux initialize` with `rest`; the installation's .env in its
    directory (--no-home-dotenv) unless `home` or `rest` says otherwise;
    the machine alias `alias` (None: asked, or the host name's)."""
    rest = list(rest)
    if alias and "--machine-alias" not in rest:
        rest += ["--machine-alias", alias]
    if not home and not {"--home-dotenv", "--no-home-dotenv"} & set(rest):
        rest.append("--no-home-dotenv")
    return initialize.CommandHandler(None).process(Namespace(command="initialize"), rest)


def local_override(root, key):
    """The local override `lux initialize` wrote for record `key` (its
    checkout's records are never written), or None when there is none."""
    path = root / "local" / f"{key}.json"
    return json.loads(path.read_text()) if path.exists() else None


def wired_to_subs(root, bp, name="sources"):
    """The checkout's store record is as it was, and its local override
    points it at ../subs."""
    return (json.load(open(bp / "config_cache" / f"{name}.json"))["base_dir"] != "../subs"
            and local_override(root, name) == {"base_dir": "../subs"})


def test_samples_layout_config_and_dotenv(tmp_path, capsys):
    root = tmp_path / "inst"
    bp = init([str(root)])
    assert bp == root
    cc = root / "config_cache"
    assert {p.name for p in cc.iterdir()} == {p.name for p in initialize.SAMPLES.glob("*.json")}
    assert not (cc / "example-dotenv.txt").exists()
    base = json.load(open(cc / "base.json"))
    assert base["base_dir"] == str(root)
    for key in ("data_dir", "dumps_dir", "exports_dir", "indexes_dir", "log_dir", "temp_dir"):
        assert (root / base[key]).is_dir(), key
    assert (root / base["log_dir"]).is_dir() and not (root / base["log_dir"] / "flags").exists()
    assert (root / ".env").read_text() == \
        f"LUX_BASEPATH={root}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    out = capsys.readouterr().out
    assert f"Installation at {root}" in out and "lux testinstall" in out
    assert "schemas: 0 present, 11 fetched" in out
    assert ".env: written" in out and "directories: 6 created, 0 existing" in out
    user = os.getenv("USER")
    assert f"postgres: OK: PostgreSQL 16 at local socket, database {user}, user {user}" in out
    assert "redis: OK: redis 7 at localhost:6379" in out
    caches = json.load(open(cc / "caches.json"))
    assert (caches["user"], caches["password"], caches["dbname"]) == (user, "", user)
    assert "database: skipped (rerun with --create-db to create 'lux')" in out
    assert sorted(p.name for p in (root / base["data_dir"] / "schema").iterdir()) == sorted(
        ["core.json", "digital.json", "group.json", "image.json", "object.json", "person.json",
         "place.json", "set.json", "text.json", "concept.json", "event.json"])
    # and the result is a configuration main can read
    cfgs = Config(basepath=str(root))
    assert "ror" in cfgs.external and cfgs.base_dir == str(root)
    assert cfgs.dumps_dir == str(root / "data" / "input")


def test_no_schemas_and_fetch_failures(tmp_path, monkeypatch, capsys):
    root = tmp_path / "a"
    init([str(root), "--no-schemas"])
    assert not (root / "data" / "files" / "schema").exists()
    assert "schemas:" not in capsys.readouterr().out

    def flaky(url, **kw):
        if url.endswith("person.json"):
            raise ConnectionError("down")
        return type("R", (), {"text": '{"$schema": "https://json-schema.org/draft/2020-12/schema"}',
                              "raise_for_status": lambda self: None})()

    monkeypatch.setattr(initialize.requests, "get", flaky)
    root = tmp_path / "b"
    init([str(root)])
    out = capsys.readouterr().out
    assert "0 present, 10 fetched" in out and "FAILED: person.json" in out
    assert not (root / "data" / "files" / "schema" / "person.json").exists()


def test_unreachable_services_are_reported_not_fatal(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(_services, "probe_postgres", lambda s, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: (_ for _ in ()).throw(ConnectionError("no route")))
    root = tmp_path / "inst"
    assert init([str(root)]) == root
    out = capsys.readouterr().out
    assert "postgres: NOT REACHABLE: local socket" in out and "OSError: connection refused" in out
    # the samples keep networkmap in Redis: with no one to ask, the configuration
    # is left alone and the Redis it needs is something to fix
    assert "redis: NOT REACHABLE: localhost:6379: ConnectionError: no route" in out
    assert "the maps networkmap, redirects need it" in out and "--no-redis" in out
    assert "start or configure postgres and redis (" in out
    assert json.load(open(root / "config_cache" / "map_networkmap.json"))["storeClass"].endswith("redis.NetworkOperationMap")


class RecordingIdmap(dict):
    pass


@pytest.fixture
def db_setup(monkeypatch):
    """Stub the parts that touch Postgres: the create and the idmap build."""
    created = []
    monkeypatch.setattr(_services, "create_database", lambda s, name, timeout=5: created.append((s["dbname"], name)) or True)
    monkeypatch.setattr(Config, "get_idmap", lambda self: RecordingIdmap())
    return created


def test_create_db_configures_the_database_and_an_empty_idmap(tmp_path, monkeypatch, capsys, db_setup):
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert db_setup == [(os.getenv("USER"), "lux")]
    assert "database: created 'lux'" in out
    cc = root / "config_cache"
    assert json.load(open(cc / "caches.json"))["dbname"] == "lux"
    assert json.load(open(cc / "map_idmap.json"))["storeClass"] == "storage.idmap.postgres.IdMap"
    token = (root / "data" / "files" / "idmap_update_token.txt").read_text().strip()
    assert len(token) == 12 and token.startswith("__") and token.endswith("__") and token[2:10].isdigit()
    assert "idmap tables: created in 'lux' (RecordingIdmap, 0 entries)" in out
    assert "update token:" in out
    assert "idmap: map_idmap.json" not in out          # the sample already names the Postgres store


def test_prompt_is_asked_at_a_tty_and_a_no_skips(tmp_path, monkeypatch, capsys, db_setup):
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here
    asked = []
    answers = iter(["", "n"])
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or next(answers))
    root = tmp_path / "a"
    init([str(root)])
    assert asked == ["Name of the Postgres database for the pipeline [lux]: ",
                     "Create a Postgres database 'lux' for the pipeline and set up an empty idmap in it? [y/N] "]
    assert db_setup == [] and json.load(open(root / "config_cache" / "caches.json"))["dbname"] != "lux"
    assert "database: skipped" in capsys.readouterr().out
    # a name typed at the prompt, then yes
    asked.clear()
    answers = iter(["mydb", "yes"])
    init([str(tmp_path / "b")])
    assert asked[0].endswith("[lux]: ") and "database 'mydb'" in asked[1]
    assert db_setup == [(os.getenv("USER"), "mydb")]
    assert json.load(open(tmp_path / "b" / "config_cache" / "caches.json"))["dbname"] == "mydb"
    # --dbname given up front: no name prompt
    asked.clear()
    answers = iter(["yes"])
    init([str(tmp_path / "c"), "--dbname", "luxtest"])
    assert len(asked) == 1 and "database 'luxtest'" in asked[0]
    assert db_setup[-1] == (os.getenv("USER"), "luxtest")
    # a rerun on an installation whose database is configured defaults to that name
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (True, True))
    asked.clear()
    answers = iter(["", "yes"])
    init([str(tmp_path / "b")])
    assert asked == ["Name of the Postgres database for the pipeline [mydb]: "]
    assert "database: 'mydb' already configured" in capsys.readouterr().out


def test_existing_database_is_adopted_and_no_create_db_never_asks(tmp_path, monkeypatch, capsys, db_setup):
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (True, False))
    init([str(tmp_path / "a"), "--create-db"])
    out = capsys.readouterr().out
    assert "database: using existing 'lux'" in out and db_setup == []
    assert json.load(open(tmp_path / "a" / "config_cache" / "caches.json"))["dbname"] == "lux"
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (False, False))
    init([str(tmp_path / "b"), "--create-db"])
    assert "may not create databases" in capsys.readouterr().out
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (_ for _ in ()).throw(AssertionError("should not be called")))
    init([str(tmp_path / "c"), "--no-create-db"])
    assert "database:" not in capsys.readouterr().out


def test_create_db_in_a_checkout_switches_the_idmap_in_a_local_override(tmp_path, monkeypatch, capsys, db_setup):
    src = fake_checkout(tmp_path / "checkout")
    cc = src / "system" / "config_cache"
    json.dump({"name": "cache", "type": "default", "host": "", "port": 5432, "user": "", "password": "", "dbname": ""},
              open(cc / "default_cache.json", "w"))
    json.dump({"name": "maps", "type": "config", "base_dir": "pipeline-configs/subs",
               "datacacheClass": "storage.cache.filesystem.FsCache", "tabletype": "cache"}, open(cc / "maps.json", "w"))
    mc = src / "subs" / "maps_cache"
    mc.mkdir()
    json.dump({"name": "idmap", "type": "map", "storeClass": "storage.idmap.redis.IdMap", "db": 0}, open(mc / "map_idmap.json", "w"))
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(src), "--create-db"])
    assert db_setup == [(os.getenv("USER"), "lux")]
    # the database is named in the installation's .env; the checkout stays as git has it
    assert json.load(open(bp / "config_cache" / "default_cache.json"))["dbname"] == ""
    assert "LUX_PG_DBNAME=lux" in (root / ".env").read_text().splitlines()
    installed_map = root / "pipeline-configs" / "subs" / "maps_cache" / "map_idmap.json"
    # the checkout's record stays as git has it; the switch is this machine's
    assert json.load(open(installed_map))["storeClass"] == "storage.idmap.redis.IdMap"
    assert local_override(root, "map_idmap") == {"storeClass": "storage.idmap.postgres.IdMap"}
    assert Config(basepath=str(bp)).map_stores["idmap"]["storeClass"] == "storage.idmap.postgres.IdMap"
    assert json.load(open(mc / "map_idmap.json"))["storeClass"].endswith("redis.IdMap")   # the source untouched
    assert (root / "files" / "idmap_update_token.txt").exists()


def test_database_setup_failure_is_reported_not_fatal(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(_services, "create_database", lambda s, name, timeout=5: (_ for _ in ()).throw(OSError("permission denied")))
    root = tmp_path / "inst"
    assert init([str(root), "--create-db"]) == root
    out = capsys.readouterr().out
    assert "database: FAILED: OSError: permission denied" in out and "start or configure the database" in out


def test_the_shipped_samples_check_clean(tmp_path):
    """Every sample record passes lux config check: the base record names the
    idmap (it was in globals.json, so Config had no idmap_name and creating
    the database failed), classes resolve, matches end at the namespace."""
    from lux_pipeline import config_store as store
    root = tmp_path / "inst"
    init([str(root)])
    cfgs = Config(basepath=str(root))
    assert cfgs.idmap_name == "idmap"
    problems = {k: store.find(cfgs, k).check(k) for k in cfgs.record_origins}
    assert {k: p for k, p in problems.items() if p} == {}


def test_no_idmap_name_says_what_to_add_and_creates_nothing(tmp_path, monkeypatch, capsys, db_setup):
    """An installation from the samples before they set idmap_name."""
    root = tmp_path / "inst"
    init([str(root)])
    base = root / "config_cache" / "base.json"
    rec = json.load(open(base))
    del rec["idmap_name"]
    json.dump(rec, open(base, "w"))
    capsys.readouterr()
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert f'database: FAILED: ValueError: {base} has no idmap_name; add "idmap_name": "idmap"' in out
    assert db_setup == []


def test_no_redis_moves_the_maps_to_postgres_and_stays_moved(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: (_ for _ in ()).throw(ConnectionError("refused")))
    root = tmp_path / "inst"
    init([str(root), "--no-redis"])
    out = capsys.readouterr().out
    cc = root / "config_cache"
    assert json.load(open(cc / "map_networkmap.json")) == {
        "name": "networkmap", "type": "map", "storeClass": "storage.idmap.postgres.NetworkOperationMap"}
    assert not (cc / "map_redirects.json").exists()
    assert "networkmap: map_networkmap.json -> storage.idmap.postgres.NetworkOperationMap" in out
    assert "redirects: removed map_redirects.json" in out
    assert "start or configure" not in out
    cfgs = Config(basepath=str(root))
    assert initialize.redis_maps(cfgs) == [] and "redirects" not in cfgs.map_stores
    # a rerun neither asks nor puts the Redis sample back
    init([str(root)])
    out = capsys.readouterr().out
    assert "redis: not used by this configuration" in out
    assert not (cc / "map_redirects.json").exists() and "added the missing samples" not in out


def test_redis_question_at_a_tty(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    asked = []
    answers = iter(["y"])
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or next(answers))
    init([str(tmp_path / "a"), "--no-create-db", "--no-home-dotenv"])
    assert asked == ["The maps networkmap, redirects are kept in Redis, which is running. "
                     "Keep using Redis for them? (no: Postgres instead) [y/N] "]
    assert json.load(open(tmp_path / "a" / "config_cache" / "map_networkmap.json"))["storeClass"].endswith("redis.NetworkOperationMap")
    assert "start or configure" not in capsys.readouterr().out
    # no: moved; and --redis keeps them without asking
    asked.clear()
    answers = iter(["n"])
    init([str(tmp_path / "b"), "--no-create-db", "--no-home-dotenv"])
    assert len(asked) == 1
    assert json.load(open(tmp_path / "b" / "config_cache" / "map_networkmap.json"))["storeClass"].endswith("postgres.NetworkOperationMap")
    asked.clear()
    init([str(tmp_path / "c"), "--redis", "--no-create-db", "--no-home-dotenv"])
    assert asked == []
    assert (tmp_path / "c" / "config_cache" / "map_redirects.json").exists()


def test_moving_maps_in_a_checkout(tmp_path, capsys):
    """The build machine's maps: a Redis idmap and reference map move to
    their Postgres stores, record_refs (a MultiMap) is removed, and the
    edits are local overrides: neither the installed checkout nor the
    source is written."""
    src = fake_checkout(tmp_path / "checkout")
    cc = src / "system" / "config_cache"
    json.dump({"name": "maps", "type": "config", "base_dir": "pipeline-configs/subs",
               "datacacheClass": "storage.cache.filesystem.FsCache", "tabletype": "cache"}, open(cc / "maps.json", "w"))
    mc = src / "subs" / "maps_cache"
    mc.mkdir()
    records = {"map_networkmap.json": {"name": "networkmap", "storeClass": "storage.idmap.redis.NetworkOperationMap", "db": 2},
               "map_recrefs.json": {"name": "record_refs", "storeClass": "storage.idmap.redis.MultiMap", "db": 8},
               "map_allrefs.json": {"name": "all_refs", "storeClass": "storage.idmap.redis.ReferenceMap", "host": "r", "port": 1},
               "map_odd.json": {"name": "odd", "storeClass": "storage.idmap.redis.RedisDictValue"}}
    for fn, rec in records.items():
        json.dump({"type": "map", **rec}, open(mc / fn, "w"))
    root = tmp_path / "inst"
    init([str(root), "--configs", str(src), "--no-redis"])
    out = capsys.readouterr().out
    installed = root / "pipeline-configs" / "subs" / "maps_cache"
    assert sorted(p.name for p in installed.iterdir()) == sorted(records)      # the checkout unwritten
    assert all(json.load(open(installed / fn)) == {"type": "map", **rec} for fn, rec in records.items())
    assert local_override(root, "map_networkmap") == {
        "storeClass": "storage.idmap.postgres.NetworkOperationMap", "db": None}
    assert local_override(root, "map_allrefs") == {
        "storeClass": "storage.idmap.postgres.ReferenceMap", "host": None, "port": None}
    assert (root / "local" / "map_recrefs.json").read_text() == "null\n"
    # as lux reads them here
    cfgs = Config(basepath=str(root / "pipeline-configs" / "system"))
    assert cfgs.map_stores["all_refs"] == {"type": "map", "name": "all_refs",
                                           "storeClass": "storage.idmap.postgres.ReferenceMap"}
    assert cfgs.map_stores["networkmap"]["storeClass"] == "storage.idmap.postgres.NetworkOperationMap"
    assert "record_refs" not in cfgs.map_stores
    assert "odd: left in Redis (RedisDictValue has no Postgres store)" in out
    # a rerun moves nothing twice: only the map with no Postgres store is left
    capsys.readouterr()
    init([str(root), "--no-redis"])
    out = capsys.readouterr().out
    assert "networkmap:" not in out and "all_refs:" not in out and "record_refs:" not in out
    assert "odd: left in Redis" in out
    assert sorted(p.name for p in mc.iterdir()) == sorted(records)            # the source untouched
    assert json.load(open(mc / "map_networkmap.json"))["storeClass"].endswith("redis.NetworkOperationMap")


def test_services_module_settings():
    s = _services.postgres_settings({"host": "db.example.org", "port": "5433", "user": "USERNAME",
                                     "password": "PASSWORD", "dbname": "lux"})
    assert s == {"host": "db.example.org", "port": 5433, "user": os.getenv("USER"), "password": "", "dbname": "lux"}
    assert _services.describe_postgres(s) == "db.example.org:5433, database lux, user " + os.getenv("USER")
    assert _services.redis_settings({"db": 3}, {"host": "cache", "port": 6380}) == {"host": "cache", "port": 6380, "db": 3}
    maps = [{"storeClass": "storage.idmap.redis.IdMap", "host": "a"}, {"storeClass": "storage.idmap.postgres.IdMap"},
            {"storeClass": "storage.idmap.redis.MultiMap", "host": "a", "db": 8}, {"host": "b"}]
    assert _services.redis_targets(maps, {"port": 6379}) == [("a", 6379)]
    assert _services.redis_targets(maps[3:], {"storeClass": "storage.idmap.redis.IdMap"}) == [("b", 6379)]
    assert _services.redis_targets([{"storeClass": "storage.idmap.postgres.IdMap"}]) == []


def test_rerun_keeps_everything_and_reports_it(tmp_path, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    cc = root / "config_cache"
    # the user edited a record and a stray sample vanished; a directory was removed; .env too
    caches = json.load(open(cc / "caches.json"))
    caches["dbname"] = "mine"
    json.dump(caches, open(cc / "caches.json", "w"))
    (cc / "ror.json").unlink()
    (root / "data" / "input").rmdir()
    (root / ".env").unlink()
    capsys.readouterr()
    init([str(root)])
    out = capsys.readouterr().out
    assert "configuration:" in out and "exists; added the missing samples ror.json" in out
    assert json.load(open(cc / "caches.json"))["dbname"] == "mine"           # the edit survives
    assert (cc / "ror.json").exists() and (root / "data" / "input").is_dir()
    assert "directories: 1 created, 5 existing (data/input)" in out
    assert ".env: written" in out and (root / ".env").read_text() == \
        f"LUX_BASEPATH={root}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert "schemas: 11 present, 0 fetched" in out
    capsys.readouterr()
    init([str(root)])
    out = capsys.readouterr().out
    assert "exists, kept" in out and ".env: kept" in out and "directories: 0 created, 6 existing" in out
    assert "base_dir:" not in out and "placeholders" not in out


def test_rerun_after_services_were_down_completes_the_database(tmp_path, monkeypatch, capsys, db_setup):
    """The case Rob raised: Postgres was not up the first time."""
    monkeypatch.setattr(_services, "probe_postgres", lambda s, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "postgres: NOT REACHABLE" in out and "run lux initialize" in out and "carries on from here" in out
    assert db_setup == [] and json.load(open(root / "config_cache" / "caches.json"))["dbname"] != "lux"
    # Postgres is up now
    monkeypatch.setattr(_services, "probe_postgres", lambda s, timeout=5: "PostgreSQL 16")
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "configuration:" in out and "exists, kept" in out
    assert db_setup == [(os.getenv("USER"), "lux")] and "database: created 'lux'" in out
    assert json.load(open(root / "config_cache" / "caches.json"))["dbname"] == "lux"
    assert json.load(open(root / "config_cache" / "map_idmap.json"))["storeClass"] == "storage.idmap.postgres.IdMap"
    # and a third run only verifies
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (True, True))
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "database: 'lux' already configured" in out and "idmap tables: verified in 'lux'" in out
    assert "cache defaults:" not in out and "idmap: map_idmap.json" not in out
    assert db_setup == [(os.getenv("USER"), "lux")]


def test_already_configured_database_asks_nothing(tmp_path, monkeypatch, capsys, db_setup):
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    monkeypatch.setattr(_services, "postgres_database_status", lambda s, name, timeout=5: (True, True))
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here

    def only_the_name(q):
        assert q.startswith("Name of the Postgres database"), f"asked: {q}"
        return ""                                   # the default: the configured database
    monkeypatch.setattr("builtins.input", only_the_name)
    capsys.readouterr()
    init([str(root)])
    assert "database: 'lux' already configured" in capsys.readouterr().out


def test_partial_layout_is_completed(tmp_path, capsys):
    """config_cache was created by hand (or a crashed run): no .env, no dirs."""
    root = tmp_path / "inst"
    cc = root / "config_cache"
    cc.mkdir(parents=True)
    for fn in initialize.SAMPLES.glob("*.json"):
        (cc / fn.name).write_text(fn.read_text())
    init([str(root)])
    out = capsys.readouterr().out
    assert "exists, kept" in out and f"base_dir: set to {root}" in out
    assert "directories: 6 created" in out and ".env: written" in out
    assert json.load(open(cc / "base.json"))["base_dir"] == str(root)


def test_dotenv_pointing_at_another_valid_install_is_kept_a_stale_one_rewritten(tmp_path, capsys):
    other = tmp_path / "other"
    init([str(other)])
    root = tmp_path / "inst"
    root.mkdir()
    (root / ".env").write_text(f"LUX_BASEPATH={other}\n")
    capsys.readouterr()
    init([str(root)])
    out = capsys.readouterr().out
    assert f".env: kept; it points at {other}, not {root}" in out
    assert (root / ".env").read_text() == f"LUX_BASEPATH={other}\n"
    (root / ".env").write_text("LUX_BASEPATH=/nowhere\n")
    init([str(root)])
    assert ".env: rewritten (was LUX_BASEPATH=/nowhere" in capsys.readouterr().out
    assert (root / ".env").read_text() == \
        f"LUX_BASEPATH={root}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"


def test_default_directory_is_the_current_one(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    assert init([]) == tmp_path
    assert (tmp_path / "config_cache" / "base.json").exists()


def configs(checkout, old_layout=False):
    """Where a checkout's system/ and subs/ are."""
    return checkout / "configs" if old_layout else checkout


OLD_SYSTEM_DIRS = {"base_dir": "path-to-where-files-should-live", "data_dir": "files",
                   "dumps_dir": "input", "exports_dir": "output", "indexes_dir": "indexes",
                   "log_dir": "logs", "temp_dir": "temp", "tests_dir": "tests"}


def fake_checkout(where, dirs=False, old_layout=False):
    """A pipeline-configs-shaped tree: system/config_cache with a system
    record (no directories: they are each machine's .env; `dirs` for the
    shape before 2026-12) and a sub-config store pointing at
    subs/sources_cache; `old_layout` puts both under configs/, as the
    repository had them before 2026-12-02."""
    cc = configs(where, old_layout) / "system" / "config_cache"
    cc.mkdir(parents=True)
    json.dump({"type": "system", **(OLD_SYSTEM_DIRS if dirs else {}), "ok_record_types": {},
               "parent_record_types": {}, "path_types": {}, "idmap_name": "idmap"},
              open(cc / "system.json", "w"))
    json.dump({"name": "sources", "type": "config", "base_dir": "pipeline-configs/subs",
               "datacacheClass": "storage.cache.filesystem.FsCache", "tabletype": "cache"},
              open(cc / "sources.json", "w"))
    sc = configs(where, old_layout) / "subs" / "sources_cache"
    sc.mkdir(parents=True)
    json.dump({"name": "aat", "type": "external", "namespace": "http://vocab.getty.edu/aat/",
               "matches": ["vocab.getty.edu/aat/"]}, open(sc / "aat.json", "w"))
    return where


def test_configs_checkout_is_copied_and_wired(tmp_path):
    src = fake_checkout(tmp_path / "checkout")
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(src)])
    assert bp == root / "pipeline-configs" / "system"
    # the machine's settings are its .env's; the checkout's system record is not edited
    system = json.load(open(bp / "config_cache" / "system.json"))
    assert "base_dir" not in system
    assert wired_to_subs(root, bp)
    assert (root / "input").is_dir() and (root / "logs").is_dir() and (root / "local").is_dir()
    assert (root / "output" / "nt").is_dir() and (root / "backups").is_dir()
    assert (root / ".env").read_text() == "".join(
        f"{line}\n" for line in [f"LUX_BASEPATH={bp}", "LUX_GOOGLE_SHEET_ID=", f"LUX_BASE_DIR={root}",
                                  *(f"{k}={v}" for k, v in initialize.ENV_LAYOUT.items()),
                                  "LUX_MACHINE_ALIAS=build_box"])
    # the source checkout is untouched
    assert json.load(open(src / "system" / "config_cache" / "sources.json"))["base_dir"] == "pipeline-configs/subs"
    # and it loads, sub-store included (item 35)
    cfgs = Config(basepath=str(bp))
    assert "aat" in cfgs.external and cfgs.base_dir == str(root)
    # a rerun, with the flag or without, finds the installed checkout and keeps an edit in it
    rec = json.load(open(bp / "config_cache" / "system.json"))
    rec["max_workers"] = 3
    json.dump(rec, open(bp / "config_cache" / "system.json", "w"))
    assert init([str(root), "--configs", str(src)]) == bp
    assert init([str(root)]) == bp
    assert json.load(open(bp / "config_cache" / "system.json"))["max_workers"] == 3


def test_a_checkout_in_the_old_layout_installs_and_its_configs_dir_too(tmp_path):
    """Before 2026-12-02 pipeline-configs had system/ and subs/ under
    configs/: such a checkout, or its configs/ itself, still installs."""
    src = fake_checkout(tmp_path / "checkout", old_layout=True)
    root = tmp_path / "old"
    bp = init([str(root), "--configs", str(src)])
    assert bp == root / "pipeline-configs" / "configs" / "system"
    assert wired_to_subs(root, bp)
    assert "aat" in Config(basepath=str(bp)).external
    assert init([str(root)]) == bp
    bp = init([str(tmp_path / "a"), "--configs", str(src / "configs")])
    assert bp == tmp_path / "a" / "pipeline-configs" / "system"


def test_the_copy_leaves_out_the_repositorys_history(tmp_path):
    src = fake_checkout(tmp_path / "checkout")
    (src / ".git").mkdir()
    (src / "README.md").write_text("x")
    root = tmp_path / "inst"
    init([str(root), "--configs", str(src)])
    assert (root / "pipeline-configs" / "README.md").exists()
    assert not (root / "pipeline-configs" / ".git").exists()


def test_a_pull_past_the_layout_change_is_followed_by_a_rerun(tmp_path, capsys):
    """A clone made with configs/, then git pull: system/ moves up a level
    and .env names a directory that is gone; a rerun points it at the new
    one and keeps the machine settings."""
    src = fake_checkout(tmp_path / "checkout", old_layout=True)
    root = tmp_path / "inst"
    old_bp = init([str(root), "--configs", str(src)])
    checkout = root / "pipeline-configs"
    for d in ("system", "subs"):
        (checkout / "configs" / d).rename(checkout / d)
    (checkout / "configs").rmdir()
    capsys.readouterr()
    bp = init([str(root)])
    assert bp == checkout / "system" and bp != old_bp
    env = (root / ".env").read_text().splitlines()
    assert env[0] == f"LUX_BASEPATH={bp}" and f"LUX_BASE_DIR={root}" in env
    assert ".env: rewritten" in capsys.readouterr().out
    assert "aat" in Config(basepath=str(bp)).external


def test_configs_rejects_other_dirs(tmp_path):
    with pytest.raises(ValueError, match="not a pipeline-configs checkout"):
        init([str(tmp_path / "b"), "--configs", str(tmp_path)])
    # a checkout already at <root>/pipeline-configs is used in place
    root = tmp_path / "c"
    fake_checkout(root / "pipeline-configs")
    bp = init([str(root), "--configs", str(root / "pipeline-configs")])
    assert bp == root / "pipeline-configs" / "system"
    assert wired_to_subs(root, bp)


def test_clone_runs_git_and_wires_the_result(tmp_path, monkeypatch):
    calls = []

    def fake_run(cmd, **kw):
        calls.append(cmd)
        fake_checkout(Path(cmd[-1]))
        return type("R", (), {"returncode": 0, "stderr": "", "stdout": ""})()

    monkeypatch.setattr(initialize.subprocess, "run", fake_run)
    root = tmp_path / "inst"
    bp = init([str(root), "--clone"])
    assert calls == [["git", "clone", initialize.PIPELINE_CONFIGS_URL, str(root / "pipeline-configs")]]
    assert bp == root / "pipeline-configs" / "system"
    assert wired_to_subs(root, bp)
    # a rerun does not clone again
    assert init([str(root), "--clone"]) == bp
    assert len(calls) == 1


def test_clone_failure_is_reported(tmp_path, monkeypatch):
    monkeypatch.setattr(initialize.subprocess, "run",
                        lambda cmd, **kw: type("R", (), {"returncode": 128, "stderr": "fatal: nope", "stdout": ""})())
    with pytest.raises(RuntimeError, match="git clone .* failed: fatal: nope"):
        init([str(tmp_path / "inst"), "--clone", "https://example.org/x.git"])


def fake_git(monkeypatch, calls):
    def fake_run(cmd, **kw):
        calls.append(cmd)
        fake_checkout(Path(cmd[-1]))
        return type("R", (), {"returncode": 0, "stderr": "", "stdout": ""})()
    monkeypatch.setattr(initialize.subprocess, "run", fake_run)
    monkeypatch.setattr(initialize.CommandHandler, "default_configuration", REAL_DEFAULT)


def test_a_new_installation_clones_pipeline_configs(tmp_path, monkeypatch, capsys):
    calls = []
    fake_git(monkeypatch, calls)
    root = tmp_path / "inst"
    bp = init([str(root)])
    assert calls == [["git", "clone", initialize.PIPELINE_CONFIGS_URL, str(root / "pipeline-configs")]]
    assert bp == root / "pipeline-configs" / "system"
    assert not (root / "config_cache").exists()
    assert (root / ".env").read_text().startswith(f"LUX_BASEPATH={bp}\nLUX_GOOGLE_SHEET_ID=\nLUX_BASE_DIR={root}\n")
    # a rerun keeps the checkout and does not clone again
    assert init([str(root)]) == bp and len(calls) == 1


def test_a_checkout_that_still_names_directories_keeps_them(tmp_path, capsys):
    """A checkout from before the directories moved to the .env: only what
    its system record does not set is added, and LUX_BASE_DIR replaces its
    placeholder base_dir."""
    src = fake_checkout(tmp_path / "checkout", dirs=True)
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(src)])
    env = (root / ".env").read_text().splitlines()
    assert env == [f"LUX_BASEPATH={bp}", "LUX_GOOGLE_SHEET_ID=", f"LUX_BASE_DIR={root}", "LUX_NT_DIR=output/nt",
                   "LUX_BACKUP_DIR=backups", "LUX_LOCAL_CONFIG=local", "LUX_MACHINE_ALIAS=build_box"]
    assert Config(basepath=str(bp)).data_dir == str(root / "files")


def test_a_rerun_keeps_the_machine_settings_in_the_dotenv(tmp_path, capsys):
    src = fake_checkout(tmp_path / "checkout")
    root = tmp_path / "inst"
    init([str(root), "--configs", str(src)])
    env = root / ".env"
    elsewhere = tmp_path / "elsewhere" / "dumps"
    env.write_text(env.read_text().replace("LUX_DUMPS_DIR=input", f"LUX_DUMPS_DIR={elsewhere}")
                   + "# a comment\nLUX_MAX_WORKERS=3\n")
    before = env.read_text()
    capsys.readouterr()
    init([str(root)])
    assert env.read_text() == before
    assert "machine settings kept" in capsys.readouterr().out
    cfgs = Config(basepath=str(root / "pipeline-configs" / "system"))
    assert cfgs.dumps_dir == str(elsewhere) and cfgs.max_workers == 3


def test_samples_on_request_and_an_existing_samples_installation_is_kept(tmp_path, monkeypatch):
    calls = []
    fake_git(monkeypatch, calls)
    root = tmp_path / "inst"
    assert init([str(root), "--samples"]) == root
    assert (root / "config_cache" / "base.json").exists()
    # later, with no flag: still the samples, nothing cloned
    assert init([str(root)]) == root
    assert calls == [] and not (root / "pipeline-configs").exists()
    with pytest.raises(ValueError, match="cannot go with --clone or --configs"):
        init([str(tmp_path / "b"), "--samples", "--clone"])


def test_without_git_the_error_says_how_to_go_on(tmp_path, monkeypatch):
    def no_git(cmd, **kw):
        raise FileNotFoundError("git")
    monkeypatch.setattr(initialize.subprocess, "run", no_git)
    monkeypatch.setattr(initialize.CommandHandler, "default_configuration", REAL_DEFAULT)
    root = tmp_path / "inst"
    with pytest.raises(RuntimeError, match=f"git is not installed.*lux initialize {root} --samples"):
        init([str(root)])


@pytest.mark.skipif(not (PIPELINE_CONFIGS / "system").is_dir(),
                    reason="pipeline-configs checkout not beside this repo")
def test_the_real_pipeline_configs_checkout_installs_and_loads(tmp_path):
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(PIPELINE_CONFIGS)])
    cfgs = Config(basepath=str(bp))
    assert {"ror", "wikidata", "aat"} <= set(cfgs.external) and "ycba" in cfgs.internal
    assert cfgs.base_dir == str(root) and (root / "input").is_dir()


# --- testinstall ---------------------------------------------------------------


def tuned_server(monkeypatch, pending=(), srv=True, seen=None):
    """`pg_tune.analyse` and `pending_changes` stubbed: a server (or none)
    whose settings differ from the recommendation by `pending`."""
    from lux_pipeline.storage import pg_tune

    def analyse(db, no_db=False, idmap_table="idmap", unreadable=None):
        if seen is not None:
            seen.update(db=db, idmap_table=idmap_table)
        return ({"ram": {"total": 1}}, {"version": "PostgreSQL 16.4"} if srv else None,
                "could not connect (connection refused)")

    def pending_changes(m, s, workers):
        if seen is not None:
            seen["workers"] = workers
        return list(pending)

    monkeypatch.setattr(pg_tune, "analyse", analyse)
    monkeypatch.setattr(pg_tune, "pending_changes", pending_changes)


def stub_build(monkeypatch):
    monkeypatch.setattr(Config, "get_idmap", lambda self: {})
    monkeypatch.setattr(Config, "cache_globals", lambda self, idmap=None: None)
    monkeypatch.setattr(Config, "instantiate", lambda self, name, which=None: getattr(self, which)[name])
    monkeypatch.setattr(Config, "instantiate_ml", lambda self, name: None)


class LoadedDatacache:
    """Every source's datacache, as the artifact check reads it: loaded
    long ago (never this machine's own Postgres)."""
    def latest(self):
        return "2000-01-01T00:00:00+00:00"


def init_with_indexes(root, monkeypatch):
    """`init` the samples, then make their index artifacts as `lux
    artifact` would, from datacaches `LoadedDatacache` stands for, so
    testinstall's last check passes."""
    from index_stubs import write_index
    from lux_pipeline.artifacts.cache import ArtifactCache

    monkeypatch.setattr(ArtifactCache, "datacache", lambda self, source: LoadedDatacache())
    bp = init([str(root)])
    made = Config(basepath=str(bp))
    for name in made.derived_artifacts:
        source, index = name.split(".")
        write_index(made, source, index, {"x": "1"})
    made.artifacts_cache.close()
    return bp


def run_testinstall(rest=(), cwd=None, monkeypatch=None):
    if cwd is not None:
        monkeypatch.chdir(cwd)
        # never the real ~/.lux/.env
        monkeypatch.setenv("HOME", str(Path(cwd).parent / "home"))
    runtime.reset_configs()
    return testinstall.CommandHandler(None).process(Namespace(command="testinstall"), list(rest))


def test_testinstall_stops_at_the_first_failure_without_dotenv(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    (tmp_path / "empty").mkdir()
    with pytest.raises(SystemExit) as info:
        run_testinstall(cwd=tmp_path / "empty", monkeypatch=monkeypatch)
    assert info.value.code == 1
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("FAIL  .env:") and "Stopped at the first failure" in out[-1]


def test_testinstall_reports_a_broken_configuration(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    (root / "config_cache" / "base.json").write_text("{not json")
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert [l[:4] for l in lines[:4]] == ["OK  ", "OK  ", "OK  ", "FAIL"]
    assert lines[3].startswith("FAIL  configuration builds")


def test_testinstall_reports_postgres_as_the_first_failure_without_one(tmp_path, monkeypatch, capsys):
    """The acceptance case: a fresh install on a machine without Postgres."""
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(_services, "probe_postgres", lambda s, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert [l[:4] for l in lines[:5]] == ["OK  ", "OK  ", "OK  ", "OK  ", "FAIL"]
    assert lines[4].startswith("FAIL  postgres reachable: OSError: connection refused")
    assert "max_workers" in lines[3]


def test_testinstall_redis_down_is_a_warning_not_a_failure(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(_services, "probe_redis", lambda h, p, timeout=5: (_ for _ in ()).throw(ConnectionError("no redis")))
    monkeypatch.setattr(Config, "get_idmap", lambda self: (_ for _ in ()).throw(ConnectionError("no idmap")))
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert lines[5] == "WARN  redis reachable: ConnectionError: no redis (not required)"
    assert lines[6].startswith("FAIL  idmap reachable")           # it carried on past redis


def test_testinstall_reports_an_unreachable_idmap_after_the_servers(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(Config, "get_idmap", lambda self: (_ for _ in ()).throw(ConnectionError("no idmap")))
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert lines[4].startswith("OK    postgres reachable: PostgreSQL 16")
    assert lines[5].startswith("OK    redis reachable: redis 7 at localhost:6379")
    assert lines[6].startswith("FAIL  idmap reachable: ConnectionError: no idmap")


def test_testinstall_all_ok_with_stubbed_databases_and_real_workers(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init_with_indexes(root, monkeypatch)
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)

    class FakeIdmap(dict):
        pass

    class FakeCache:
        def len_estimate(self):
            return 42
    monkeypatch.setattr(Config, "get_idmap", lambda self: FakeIdmap(a=1))
    monkeypatch.setattr(Config, "cache_globals", lambda self, idmap=None: setattr(self, "globals", {"g": 1}))

    def fake_instantiate(self, name, which=None):
        cfg = getattr(self, which)[name]
        cfg["datacache"] = FakeCache()
        return cfg

    monkeypatch.setattr(Config, "instantiate", fake_instantiate)
    monkeypatch.setattr(Config, "instantiate_ml", lambda self, name: None)
    tuned_server(monkeypatch, pending=[])
    # a machine whose reference graph is built and running
    from lux_pipeline.storage.refgraph import ReferenceGraph
    monkeypatch.setattr(ReferenceGraph, "check", lambda self: [])
    assert run_testinstall(["--workers", "2"], cwd=root, monkeypatch=monkeypatch) is True
    lines = capsys.readouterr().out.splitlines()
    assert all(l.startswith("OK    ") for l in lines[:-1]) and lines[-1] == "All checks passed."
    assert lines[4].startswith("OK    postgres reachable") and lines[5].startswith("OK    redis reachable")
    assert "1 entries" in lines[6] and "1 globals" in lines[7] and "sources built; " in lines[8] and "~42 records" in lines[8]
    assert lines[10] == "OK    machine alias: build_box"
    assert lines[11].startswith("OK    no old index files: none in ")
    assert lines[12].startswith("OK    reference graph: built, current and answering at ")
    assert lines[13].startswith("OK    validator schemas present: 11 schemas")
    assert lines[14] == "OK    bash completion current: none (lux completion > ~/.lux/lux.bash makes one)"
    assert "2 workers spawned and reported" in lines[15]
    assert lines[16] == ("OK    postgres tuned for the build: PostgreSQL 16.4: every setting as "
                         "recommended for 2 workers")
    assert len(list((root / "tmp").glob("testinstall-*/spawn/w*.status"))) == 2


def test_testinstall_names_every_source_that_fails_to_build(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init([str(root)])
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(Config, "get_idmap", lambda self: {})
    monkeypatch.setattr(Config, "cache_globals", lambda self, idmap=None: None)

    def flaky(self, name, which=None):
        if name in ("viaf", "wikidata"):
            raise ModuleNotFoundError(f"No module named 'sources.{name}'")
        return getattr(self, which)[name]

    monkeypatch.setattr(Config, "instantiate", flaky)
    monkeypatch.setattr(Config, "instantiate_ml", lambda self, name: None)
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    line = [l for l in capsys.readouterr().out.splitlines() if l.startswith("FAIL")][0]
    assert line.startswith("FAIL  source components build, caches reachable: RuntimeError: 2 of ")
    assert "viaf: ModuleNotFoundError" in line and "wikidata: ModuleNotFoundError" in line


def test_testinstall_skip_workers(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init_with_indexes(root, monkeypatch)
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    monkeypatch.setattr(Config, "get_idmap", lambda self: {})
    monkeypatch.setattr(Config, "cache_globals", lambda self, idmap=None: None)
    monkeypatch.setattr(Config, "instantiate", lambda self, name, which=None: getattr(self, which)[name])
    monkeypatch.setattr(Config, "instantiate_ml", lambda self, name: None)
    assert run_testinstall(["--skip-workers"], cwd=root, monkeypatch=monkeypatch) is True
    assert "worker processes" not in capsys.readouterr().out


def test_both_commands_are_listed_and_need_no_config():
    from lux_pipeline.cli.help import list_commands
    names = dict(list_commands())
    assert names["initialize"].startswith("Create or complete an installation")
    assert names["testinstall"].startswith("Check an installation step by step")
    assert initialize.CommandHandler.needs_configs is False
    assert testinstall.CommandHandler.needs_configs is False


# --- the postgres tuning step ----------------------------------------------------


@pytest.fixture
def installed(tmp_path, monkeypatch, capsys):
    root = tmp_path / "inst"
    init_with_indexes(root, monkeypatch)
    capsys.readouterr()
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    stub_build(monkeypatch)
    return root


def test_testinstall_ends_with_settings_to_change_as_a_warning(installed, monkeypatch, capsys):
    seen = {}
    pending = [("max_connections", "100", "125"), ("shared_buffers", "128MB", "44GB")] + \
        [(f"setting_{i}", None, "x") for i in range(6)]
    tuned_server(monkeypatch, pending=pending, seen=seen)
    assert run_testinstall(["--skip-workers"], cwd=installed, monkeypatch=monkeypatch) is True
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1] == "All checks passed."
    n = seen["workers"]
    # the artifacts check comes last; the samples' only artifacts are their indexes
    assert lines[-2].startswith("OK    artifacts made and current: 8 current in ")
    assert lines[-3] == ("WARN  postgres tuned for the build: 8 settings differ from the "
                         f"recommendation for {n} workers: max_connections (100 -> 125), "
                         "shared_buffers (128MB -> 44GB), setting_0, setting_1, setting_2, "
                         "setting_3 and 2 more. lux pg-tune prints the SQL")
    # sized for the configuration's database, max_workers and idmap table
    assert n == runtime.get_configs(instantiate=False).max_workers
    assert seen["idmap_table"] == "idmap"
    assert "dbname" in seen["db"]


def test_testinstall_sizes_for_the_workers_given(installed, monkeypatch, capsys):
    seen = {}
    tuned_server(monkeypatch, pending=[], seen=seen)
    run_testinstall(["--skip-workers", "--workers", "32"], cwd=installed, monkeypatch=monkeypatch)
    assert seen["workers"] == 32
    assert "recommended for 32 workers" in capsys.readouterr().out


def test_testinstall_an_unreadable_server_is_a_warning(installed, monkeypatch, capsys):
    tuned_server(monkeypatch, srv=False)
    assert run_testinstall(["--skip-workers"], cwd=installed, monkeypatch=monkeypatch) is True
    lines = capsys.readouterr().out.splitlines()
    assert lines[-3] == ("WARN  postgres tuned for the build: RuntimeError: server not inspected: "
                         "could not connect (connection refused) (not required)")


def test_testinstall_skip_pg_tune(installed, monkeypatch, capsys):
    def boom(*a, **kw):
        raise AssertionError("pg-tune ran")
    from lux_pipeline.storage import pg_tune
    monkeypatch.setattr(pg_tune, "analyse", boom)
    assert run_testinstall(["--skip-workers", "--skip-pg-tune"], cwd=installed,
                           monkeypatch=monkeypatch) is True
    assert "postgres tuned" not in capsys.readouterr().out


# --- the .env in ~/.lux ---------------------------------------------------------


def lux_dir():
    return Path(os.environ["HOME"]) / ".lux"


def fresh_home():
    """No ~/.lux at all: a machine's first install."""
    import shutil
    shutil.rmtree(lux_dir())


def from_anywhere(monkeypatch, where):
    monkeypatch.chdir(where)
    monkeypatch.delenv("LUX_BASEPATH", raising=False)
    runtime.reset_configs()
    return runtime.get_basepath()


def test_the_first_install_is_default_env_and_lux_env_links_to_it(tmp_path, monkeypatch, capsys):
    fresh_home()
    root = tmp_path / "inst"
    bp = init([str(root), "--no-create-db"], home=True)       # no tty: yes
    default, link = lux_dir() / "default.env", lux_dir() / ".env"
    assert default.read_text() == f"LUX_BASEPATH={bp}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert link.is_symlink() and os.readlink(link) == "default.env"
    assert not (root / ".env").exists()
    assert lux_dir().stat().st_mode & 0o777 == 0o700
    assert default.stat().st_mode & 0o777 == 0o600
    out = capsys.readouterr().out
    assert "~/.lux/default.env: written" in out and f"  lux testinstall" in out
    # lux finds it from anywhere, and --env default names it
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    assert from_anywhere(monkeypatch, elsewhere) == str(bp)
    assert runtime.resolve_env("default") == default
    # a rerun uses it, and asks nothing
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here
    monkeypatch.setattr("builtins.input", lambda q: pytest.fail(f"asked: {q}"))
    init([str(root), "--no-create-db"], home=True)
    assert "~/.lux/default.env: kept" in capsys.readouterr().out
    assert sorted(p.name for p in lux_dir().iterdir()) == [".env", "default.env", "lux.bash"]


def test_a_checkouts_machine_settings_go_in_default_env(tmp_path):
    fresh_home()
    src = fake_checkout(tmp_path / "src")
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(src), "--no-create-db"], home=True)
    env = (lux_dir() / "default.env").read_text().splitlines()
    assert env[:3] == [f"LUX_BASEPATH={bp}", "LUX_GOOGLE_SHEET_ID=", f"LUX_BASE_DIR={root}"]
    assert not (root / ".env").exists()


def test_a_later_install_is_named_for_its_directory(tmp_path, monkeypatch, capsys):
    fresh_home()
    first = init([str(tmp_path / "first")], home=True)
    second = init([str(tmp_path / "lux data")], home=True)
    named = lux_dir() / "lux-data.env"
    assert named.read_text() == f"LUX_BASEPATH={second}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert (lux_dir() / "default.env").read_text().startswith(f"LUX_BASEPATH={first}\n")
    out = capsys.readouterr().out
    assert "this one is ~/.lux/lux-data.env: lux --env lux-data" in out
    assert "  lux --env lux-data testinstall" in out
    assert runtime.resolve_env("lux-data") == named
    # another directory of the same name gets a number
    init([str(tmp_path / "x" / "lux data")], home=True)
    assert (lux_dir() / "lux-data-2.env").exists()


def test_an_existing_plain_home_dotenv_is_kept(tmp_path, capsys):
    # ~/.lux/.env from before default.env, for another installation
    bp = init([str(tmp_path / "a")], home=True)
    assert (lux_dir() / ".env").read_text() == "LUX_BASEPATH=/elsewhere\n"
    assert (lux_dir() / "a.env").read_text().startswith(f"LUX_BASEPATH={bp}\n")
    assert "~/.lux/.env: kept (another installation's)" in capsys.readouterr().out


def test_no_to_home_keeps_it_in_the_installation(tmp_path, monkeypatch, capsys):
    fresh_home()
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here
    asked = []
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or "n")
    root = tmp_path / "a"
    bp = init([str(root), "--no-create-db"], home=True)
    assert asked == [f"Keep this installation's settings in {lux_dir()}, so lux works from any "
                     f"directory? [Y/n] "]
    assert (root / ".env").read_text() == f"LUX_BASEPATH={bp}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert not lux_dir().exists()
    assert f"cd {root} && lux testinstall" in capsys.readouterr().out
    # a rerun keeps using it, without asking
    asked.clear()
    init([str(root), "--no-create-db"], home=True)
    assert asked == [] and not lux_dir().exists()


def test_home_dotenv_flags(tmp_path, monkeypatch):
    fresh_home()
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here
    monkeypatch.setattr("builtins.input", lambda q: pytest.fail(f"asked: {q}"))
    init([str(tmp_path / "a"), "--no-create-db", "--no-home-dotenv"])
    assert (tmp_path / "a" / ".env").exists() and not lux_dir().exists()
    bp = init([str(tmp_path / "b"), "--no-create-db", "--home-dotenv"])
    assert (lux_dir() / "default.env").read_text().startswith(f"LUX_BASEPATH={bp}\n")


def test_an_answer_at_enter_is_yes(tmp_path, monkeypatch):
    fresh_home()
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr(initialize, "redis_choice", lambda args, names, reachable: True)   # not asked about here
    monkeypatch.setattr("builtins.input", lambda q: "")
    init([str(tmp_path / "a"), "--no-create-db"], home=True)
    assert (lux_dir() / "default.env").exists()


def test_install_is_initialize(tmp_path, capsys):
    """An alias: the same module, listed once, with the alias beside it."""
    from lux_pipeline.cli import _entry as entry
    mod, err = entry.resolve_command("install")
    assert mod is initialize and err is None
    root = tmp_path / "inst"
    assert entry.run(["install", str(root), "--samples", "--no-create-db", "--no-home-dotenv"]) == 0
    assert (root / "config_cache" / "base.json").exists()
    capsys.readouterr()
    entry.run(["help"])
    line = next(l for l in capsys.readouterr().out.splitlines() if l.strip().startswith("initialize"))
    assert line.endswith("(also: lux install)")
    from lux_pipeline.cli.help import list_commands
    assert "install" not in dict(list_commands())          # one command, not two


# --- the .env files are their owner's alone -----------------------------------------------------


def mode(path):
    return path.stat().st_mode & 0o777


def test_every_dotenv_written_is_mode_0600(tmp_path, monkeypatch, capsys):
    import os
    old = os.umask(0o022)
    try:
        # written new
        root = tmp_path / "inst"
        init([str(root), "--samples", "--no-create-db", "--no-schemas"])
        assert mode(root / ".env") == 0o600
        # rewritten: an existing world-readable one is made private
        (root / ".env").write_text("LUX_BASEPATH=/nowhere\n")
        (root / ".env").chmod(0o644)
        init([str(root), "--no-create-db", "--no-schemas"])
        assert ".env: rewritten" in capsys.readouterr().out
        assert mode(root / ".env") == 0o600
        # ~/.lux/default.env, a first install's
        home = tmp_path / "home2"
        home.mkdir()
        monkeypatch.setenv("HOME", str(home))
        init([str(tmp_path / "inst2"), "--samples", "--no-create-db", "--no-schemas"], home=True)
        assert mode(home / ".lux" / "default.env") == 0o600
    finally:
        os.umask(old)


def test_set_env_values_makes_the_file_private(tmp_path):
    from lux_pipeline.cli.initialize import set_env_values, write_private
    env = tmp_path / ".env"
    env.write_text("LUX_BASEPATH=/x\n")
    env.chmod(0o664)
    assert set_env_values(env, {"LUX_PG_PASSWORD": "secret"}) == ["LUX_PG_PASSWORD"]
    assert mode(env) == 0o600
    assert env.read_text() == "LUX_BASEPATH=/x\nLUX_PG_PASSWORD=secret\n"
    write_private(tmp_path / "new", "x\n")
    assert mode(tmp_path / "new") == 0o600


# --- the machine alias ---------------------------------------------------------------


def env_alias(root):
    lines = [l for l in (root / ".env").read_text().splitlines() if l.startswith("LUX_MACHINE_ALIAS=")]
    return [l.split("=", 1)[1] for l in lines]


def test_with_no_one_to_ask_the_alias_is_the_host_name(tmp_path, capsys):
    root = tmp_path / "inst"
    init([str(root), "--no-create-db"], alias=None)
    assert env_alias(root) == ["build_box"]
    assert "LUX_MACHINE_ALIAS=build_box (the host name: --machine-alias to choose one)" in \
        capsys.readouterr().out


def test_the_alias_is_asked_for_again_until_it_is_one_and_kept_on_a_rerun(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    answers = iter(["Prod Build!", "prod-build"])
    asked = []
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or next(answers))
    root = tmp_path / "inst"
    init([str(root), "--no-create-db", "--no-redis"], alias=None)
    assert len(asked) == 2 and asked[0].endswith("[build_box]: ")
    assert "machine_alias 'Prod Build!' should be lower-case letters" in capsys.readouterr().out
    assert env_alias(root) == ["prod-build"]
    # a rerun keeps it without asking; --machine-alias replaces it
    monkeypatch.setattr("builtins.input", lambda q: pytest.fail(f"asked: {q}"))
    init([str(root), "--no-create-db", "--no-redis"], alias=None)
    assert "machine alias: prod-build (kept)" in capsys.readouterr().out
    init([str(root), "--no-create-db", "--machine-alias", "dev"], alias=None)
    assert env_alias(root) == ["dev"]


def test_an_empty_answer_takes_the_suggestion_and_a_bad_flag_stops(tmp_path, monkeypatch):
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    monkeypatch.setattr("builtins.input", lambda q: "")
    root = tmp_path / "inst"
    init([str(root), "--no-create-db", "--no-redis"], alias=None)
    assert env_alias(root) == ["build_box"]
    with pytest.raises(ValueError, match="--machine-alias: machine_alias 'A B'"):
        init([str(tmp_path / "b"), "--no-create-db", "--machine-alias", "A B"], alias=None)


def test_suggest_machine_alias():
    assert initialize.suggest_machine_alias("LUX-Prod.yale.edu") == "lux-prod"
    assert initialize.suggest_machine_alias("ip-10-0-0-1.ec2.internal") == "ip-10-0-0-1"
    assert initialize.suggest_machine_alias("Rob's MacBook") == "rob-s-macbook"
    assert initialize.suggest_machine_alias("...") == "lux"


def test_testinstall_machine_alias_check(tmp_path, monkeypatch):
    from types import SimpleNamespace
    h = testinstall.CommandHandler(None)
    h.cfgs = SimpleNamespace(machine_alias=None, uploads={})
    assert h.check_machine_alias().startswith("not set (no upload needs it yet)")
    h.cfgs.uploads = {"idmap_backup": {"dest": "s3://yale-lux-data/backup/{machine}/idmap/"},
                      "other": {"dest": "s3://b/x/"}}
    with pytest.raises(ValueError, match="the uploads idmap_backup go under it"):
        h.check_machine_alias()
    h.cfgs.machine_alias = "Bad Alias"
    with pytest.raises(ValueError, match="fix LUX_MACHINE_ALIAS"):
        h.check_machine_alias()
    h.cfgs.machine_alias = "prod"
    assert h.check_machine_alias() == "prod"


# --- bash completion -----------------------------------------------------------------------


@pytest.fixture
def bash_user(monkeypatch):
    """A bash user on Linux: the script is sourced from ~/.bashrc."""
    from lux_pipeline.cli import completion
    monkeypatch.setenv("SHELL", "/bin/bash")
    monkeypatch.setattr(completion.sys, "platform", "linux")
    monkeypatch.delenv("XDG_DATA_HOME", raising=False)
    monkeypatch.delenv("BASH_COMPLETION_USER_DIR", raising=False)
    return completion


def next_steps(out):
    return out.split("Next:\n", 1)[1].splitlines()


def test_initialize_writes_the_completion_script_and_says_how_to_source_it_last(
        tmp_path, capsys, bash_user):
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    script = lux_dir() / "lux.bash"
    assert script.read_text() == bash_user.script()
    out = capsys.readouterr().out
    assert "  bash completion: ~/.lux/lux.bash written" in out
    steps = next_steps(out)
    assert steps[-1] == "  echo 'source ~/.lux/lux.bash' >> ~/.bashrc   # Tab completion for lux"
    assert "testinstall" in steps[-2]


def test_initialize_never_writes_over_a_completion_script(tmp_path, capsys, bash_user):
    script = lux_dir() / "lux.bash"
    script.write_text("# an older lux's\n")
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    assert script.read_text() == "# an older lux's\n"
    out = capsys.readouterr().out
    assert "bash completion" not in out
    assert next_steps(out)[-1].startswith("  echo 'source ~/.lux/lux.bash' >> ~/.bashrc")


@pytest.mark.parametrize("startup", [".bashrc", ".bash_profile"])
def test_no_step_once_a_startup_file_sources_the_script(tmp_path, capsys, bash_user, startup):
    (Path.home() / startup).write_text("[ -f ~/.lux/lux.bash ] && source ~/.lux/lux.bash\n")
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    assert "testinstall" in next_steps(capsys.readouterr().out)[-1]


def test_no_step_when_bash_completion_loads_one(tmp_path, capsys, bash_user):
    found = Path.home() / ".local" / "share" / "bash-completion" / "completions" / "lux"
    found.parent.mkdir(parents=True)
    found.write_text("")
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    assert "testinstall" in next_steps(capsys.readouterr().out)[-1]


def test_macos_sources_it_from_bash_profile(tmp_path, capsys, bash_user, monkeypatch):
    monkeypatch.setattr(bash_user.sys, "platform", "darwin")
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    assert next_steps(capsys.readouterr().out)[-1].startswith(
        "  echo 'source ~/.lux/lux.bash' >> ~/.bash_profile")


def test_without_home_dotenv_nothing_is_written_to_lux_home(tmp_path, capsys, bash_user):
    root = tmp_path / "inst"
    init([str(root), "--no-create-db"])
    assert not (lux_dir() / "lux.bash").exists() and not (root / "lux.bash").exists()
    assert next_steps(capsys.readouterr().out)[-1] == (
        f"  lux completion > {root / 'lux.bash'}   # Tab completion for lux: source it from "
        f"~/.bashrc")


def test_no_step_for_a_shell_that_is_not_bash(tmp_path, capsys, bash_user, monkeypatch):
    monkeypatch.setenv("SHELL", "/bin/zsh")
    init([str(tmp_path / "inst"), "--no-create-db"], home=True)
    assert (lux_dir() / "lux.bash").exists()
    assert "testinstall" in next_steps(capsys.readouterr().out)[-1]


def test_a_completion_script_that_cannot_be_written_stops_nothing(tmp_path, capsys, bash_user,
                                                                  monkeypatch):
    def boom():
        raise PermissionError("read-only")
    monkeypatch.setattr(bash_user, "write_home_script", boom)
    root = tmp_path / "inst"
    assert init([str(root), "--no-create-db"], home=True)
    out = capsys.readouterr().out
    assert "  bash completion: not written: PermissionError: read-only" in out
    assert next_steps(out)[-1] == ("  lux completion > ~/.lux/lux.bash   # Tab completion for lux: "
                                   "source it from ~/.bashrc")
