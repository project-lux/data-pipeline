"""`lux initialize` and `lux testinstall`: the layout, the configuration
copies, the .env, the checkout mode, and the step-by-step checks."""

import json
import os
import subprocess
import sys
from argparse import Namespace
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline import runtime
from lux_pipeline.cli import initialize, testinstall
from lux_pipeline.config import Config
from lux_pipeline.environment import EnvFile
from lux_pipeline.process.network import http as network_http
from lux_pipeline.storage.postgres.server import PostgresServer

PIPELINE_CONFIGS = ROOT.parent / "pipeline-configs"


class Keyboard(initialize.Prompter):
    """The `Prompter` the tests pass: nobody at the keyboard (each question
    takes its default), or with `answers` a person typing them in turn.
    What was asked is in `asked`; a question past the last answer fails
    the test."""

    def __init__(self, answers=None):
        super().__init__()
        self.answers = None if answers is None else list(answers)
        self.asked = []

    def at_keyboard(self):
        return self.answers is not None

    def read(self, prompt):
        self.asked.append(prompt)
        if not self.answers:
            pytest.fail(f"asked: {prompt}")
        return self.answers.pop(0)


@pytest.fixture(autouse=True)
def _no_network(monkeypatch, tmp_path):
    """initialize fetches the Linked Art schemas and probes the servers;
    answer with a tiny schema and reachable servers."""
    class Resp:
        text = '{"$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object"}'

        def raise_for_status(self):
            pass

    monkeypatch.setattr(network_http.requests, "get", lambda url, **kw: Resp())
    monkeypatch.setattr(PostgresServer, "probe", lambda self, timeout=5: f"PostgreSQL 16 at {self.describe()}")
    # the database offer: nobody at the keyboard (`init`'s Keyboard), so
    # nothing is asked or created unless a test says so
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (False, True))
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
    monkeypatch.setattr(initialize.Installation, "default_configuration",
                        lambda self: self.install_samples())


REAL_DEFAULT = initialize.Installation.default_configuration


def init(rest, home=False, alias="build_box", keyboard=None):
    """`lux initialize` with `rest`: its options parsed as the command
    parses them, then an `Installation` asking through `keyboard` (default:
    nobody at the keyboard); the installation's .env in its directory
    (--no-home-dotenv) unless `home` or `rest` says otherwise; the machine
    alias `alias` (None: asked, or the host name's)."""
    rest = list(rest)
    if alias and "--machine-alias" not in rest:
        rest += ["--machine-alias", alias]
    if not home and not {"--home-dotenv", "--no-home-dotenv"} & set(rest):
        rest.append("--no-home-dotenv")
    args = Namespace(command="initialize")
    initialize.CommandHandler(None).parse_args(args, rest)
    root = Path(args.directory).resolve()
    return initialize.Installation(root, keyboard if keyboard is not None else Keyboard()).run(args)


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
    caches = json.load(open(cc / "caches.json"))
    # the sample's PASSWORD placeholder is taken out: no password in a record
    assert (caches["user"], caches["dbname"]) == (user, user) and "password" not in caches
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

    monkeypatch.setattr(network_http.requests, "get", flaky)
    root = tmp_path / "b"
    init([str(root)])
    out = capsys.readouterr().out
    assert "0 present, 10 fetched" in out and "FAILED: person.json" in out
    assert not (root / "data" / "files" / "schema" / "person.json").exists()


def test_unreachable_services_are_reported_not_fatal(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(PostgresServer, "probe", lambda self, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    root = tmp_path / "inst"
    assert init([str(root)]) == root
    out = capsys.readouterr().out
    assert "postgres: NOT REACHABLE: local socket" in out and "OSError: connection refused" in out
    assert "start or configure postgres (" in out


def test_the_local_reference_graphs_token_is_made_up_front(tmp_path, capsys):
    """SEC8: lux initialize makes <refgraph_dir>/access_token (0600) for a
    reference graph on this machine, and keeps it on a rerun."""
    import stat
    from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
    root = tmp_path / "inst"
    bp = init([str(root)])
    path = Path(ReferenceGraph(Config(basepath=str(bp))).token_path())
    token = path.read_text().strip()
    assert len(token) >= 24 and stat.S_IMODE(path.stat().st_mode) == 0o600
    out = capsys.readouterr().out
    assert f"reference graph: access token written to {path}" in out and token not in out
    init([str(root)])
    assert path.read_text().strip() == token
    assert f"reference graph: access token kept in {path}" in capsys.readouterr().out


def test_another_machines_reference_graph_gets_no_token_made(tmp_path, capsys):
    root = tmp_path / "inst"
    root.mkdir()
    (root / ".env").write_text("LUX_REFGRAPH_URL=https://qlever.example.org:7019\n")
    (root / ".env").chmod(0o600)
    init([str(root)])
    out = capsys.readouterr().out
    assert ("reference graph: https://qlever.example.org:7019 is not on this machine: its "
            "operator's access token goes in") in out and "(not there yet)" in out
    assert not list(root.rglob("access_token"))


class RecordingIdmap(dict):
    pass


@pytest.fixture
def db_setup(monkeypatch):
    """Stub the parts that touch Postgres: the create and the idmap build."""
    created = []
    monkeypatch.setattr(PostgresServer, "create_database",
                        lambda self, name, timeout=5: created.append((self.settings["dbname"], name)) or True)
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


@pytest.mark.parametrize("name", ['a"b', "a b", "Lux", "x; drop table y"])
def test_dbname_is_refused_before_anything_connects(tmp_path, monkeypatch, name):
    """--dbname is a plain Postgres name (`StoreName`), checked before the
    installation is touched."""
    monkeypatch.setattr(initialize, "Installation",
                        lambda *a, **kw: pytest.fail("the installation was started"))
    args = Namespace(command="initialize")
    handler = initialize.CommandHandler(None)
    handler.parse_args(args, [str(tmp_path / "inst"), "--dbname", name])
    with pytest.raises(ValueError, match=r"--dbname .* cannot name a Postgres"):
        handler.process(args, [])


def test_a_typed_database_name_is_refused_before_its_status_is_asked(tmp_path, monkeypatch, capsys,
                                                                    db_setup):
    monkeypatch.setattr(PostgresServer, "database_status",
                        lambda self, name, timeout=5: pytest.fail(f"asked about {name!r}"))
    init([str(tmp_path / "a")], keyboard=Keyboard(['a"b']))
    out = capsys.readouterr().out
    assert "database: FAILED: ValueError: the database name 'a\"b' cannot name a Postgres" in out
    assert db_setup == []


def test_prompt_is_asked_at_a_tty_and_a_no_skips(tmp_path, monkeypatch, capsys, db_setup):
    keyboard = Keyboard(["", "n"])
    root = tmp_path / "a"
    init([str(root)], keyboard=keyboard)
    assert keyboard.asked == ["Name of the Postgres database for the pipeline [lux]: ",
                              "Create a Postgres database 'lux' for the pipeline and set up an empty idmap in it? [y/N] "]
    assert db_setup == [] and json.load(open(root / "config_cache" / "caches.json"))["dbname"] != "lux"
    assert "database: skipped" in capsys.readouterr().out
    # a name typed at the prompt, then yes
    keyboard = Keyboard(["mydb", "yes"])
    init([str(tmp_path / "b")], keyboard=keyboard)
    assert keyboard.asked[0].endswith("[lux]: ") and "database 'mydb'" in keyboard.asked[1]
    assert db_setup == [(os.getenv("USER"), "mydb")]
    assert json.load(open(tmp_path / "b" / "config_cache" / "caches.json"))["dbname"] == "mydb"
    # --dbname given up front: no name prompt
    keyboard = Keyboard(["yes"])
    init([str(tmp_path / "c"), "--dbname", "luxtest"], keyboard=keyboard)
    assert len(keyboard.asked) == 1 and "database 'luxtest'" in keyboard.asked[0]
    assert db_setup[-1] == (os.getenv("USER"), "luxtest")
    # a rerun on an installation whose database is configured defaults to that name
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (True, True))
    keyboard = Keyboard(["", "yes"])
    init([str(tmp_path / "b")], keyboard=keyboard)
    assert keyboard.asked == ["Name of the Postgres database for the pipeline [mydb]: "]
    assert "database: 'mydb' already configured" in capsys.readouterr().out


def test_existing_database_is_adopted_and_no_create_db_never_asks(tmp_path, monkeypatch, capsys, db_setup):
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (True, False))
    init([str(tmp_path / "a"), "--create-db"])
    out = capsys.readouterr().out
    assert "database: using existing 'lux'" in out and db_setup == []
    assert json.load(open(tmp_path / "a" / "config_cache" / "caches.json"))["dbname"] == "lux"
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (False, False))
    init([str(tmp_path / "b"), "--create-db"])
    assert "may not create databases" in capsys.readouterr().out
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (_ for _ in ()).throw(AssertionError("should not be called")))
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
    json.dump({"name": "idmap", "type": "map", "storeClass": "storage.idmap.memory.IdMap"}, open(mc / "map_idmap.json", "w"))
    root = tmp_path / "inst"
    bp = init([str(root), "--configs", str(src), "--create-db"])
    assert db_setup == [(os.getenv("USER"), "lux")]
    # the database is named in the installation's .env; the checkout stays as git has it
    assert json.load(open(bp / "config_cache" / "default_cache.json"))["dbname"] == ""
    assert "LUX_PG_DBNAME=lux" in (root / ".env").read_text().splitlines()
    installed_map = root / "pipeline-configs" / "subs" / "maps_cache" / "map_idmap.json"
    # the checkout's record stays as git has it; the switch is this machine's
    assert json.load(open(installed_map))["storeClass"] == "storage.idmap.memory.IdMap"
    assert local_override(root, "map_idmap") == {"storeClass": "storage.idmap.postgres.IdMap"}
    assert Config(basepath=str(bp)).map_stores["idmap"]["storeClass"] == "storage.idmap.postgres.IdMap"
    assert json.load(open(mc / "map_idmap.json"))["storeClass"].endswith("memory.IdMap")   # the source untouched
    assert (root / "files" / "idmap_update_token.txt").exists()


def test_database_setup_failure_is_reported_not_fatal(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(PostgresServer, "create_database", lambda self, name, timeout=5: (_ for _ in ()).throw(OSError("permission denied")))
    root = tmp_path / "inst"
    assert init([str(root), "--create-db"]) == root
    out = capsys.readouterr().out
    assert "database: FAILED: OSError: permission denied" in out and "start or configure the database" in out


def test_the_shipped_samples_check_clean(tmp_path):
    """Every sample record passes lux config check: the base record names the
    idmap (it was in globals.json, so Config had no idmap_name and creating
    the database failed), classes resolve, matches end at the namespace."""
    from lux_pipeline.config_store import ConfigRecords
    root = tmp_path / "inst"
    init([str(root)])
    cfgs = Config(basepath=str(root))
    assert cfgs.idmap_name == "idmap"
    problems = {k: ConfigRecords(cfgs).find(k).check(k) for k in cfgs.record_origins}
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


def test_the_server_of_a_cache_defaults_record():
    server = PostgresServer.from_cache_defaults({"host": "db.example.org", "port": "5433", "user": "USERNAME",
                                                 "password": "PASSWORD", "dbname": "lux"})
    assert server.settings == {"host": "db.example.org", "port": 5433, "user": os.getenv("USER"),
                               "password": "", "dbname": "lux"}
    assert server.describe() == "db.example.org:5433, database lux, user " + os.getenv("USER")

def test_directories_are_every_directory_setting_the_base_record_or_dotenv_names(tmp_path, capsys):
    """initialize makes every directory of config_schema.SETTINGS that is
    set (artifacts_dir, distribution_dir and refgraph_dir too, since
    2026-12-25), and the local override directory; testinstall checks them
    all but the four made by the command that first writes there."""
    from lux_pipeline.config_schema import SETTINGS
    directories = [s.key for s in SETTINGS if s.directory]
    assert initialize.DIR_KEYS == (*directories, "local_config_dir")
    assert set(testinstall.DIR_KEYS) == set(directories) - {"backup_dir", "distribution_dir",
                                                            "artifacts_dir", "refgraph_dir"}
    root = tmp_path / "inst"
    init([str(root), "--no-create-db", "--no-schemas"])
    base = root / "config_cache" / "base.json"
    rec = json.load(open(base))
    rec.update(artifacts_dir="data/artifacts", refgraph_dir=str(tmp_path / "graph"))
    json.dump(rec, open(base, "w"))
    with open(root / ".env", "a") as fh:
        fh.write("LUX_DISTRIBUTION_DIR=dist\n")
    capsys.readouterr()
    init([str(root), "--no-create-db", "--no-schemas"])
    assert f"directories: 3 created, 6 existing (dist, data/artifacts, {tmp_path / 'graph'})" \
        in capsys.readouterr().out
    assert (root / "data" / "artifacts").is_dir() and (root / "dist").is_dir()
    assert (tmp_path / "graph").is_dir()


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
    monkeypatch.setattr(PostgresServer, "probe", lambda self, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "postgres: NOT REACHABLE" in out and "run lux initialize" in out and "carries on from here" in out
    assert db_setup == [] and json.load(open(root / "config_cache" / "caches.json"))["dbname"] != "lux"
    # Postgres is up now
    monkeypatch.setattr(PostgresServer, "probe", lambda self, timeout=5: "PostgreSQL 16")
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "configuration:" in out and "exists, kept" in out
    assert db_setup == [(os.getenv("USER"), "lux")] and "database: created 'lux'" in out
    assert json.load(open(root / "config_cache" / "caches.json"))["dbname"] == "lux"
    assert json.load(open(root / "config_cache" / "map_idmap.json"))["storeClass"] == "storage.idmap.postgres.IdMap"
    # and a third run only verifies
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (True, True))
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "database: 'lux' already configured" in out and "idmap tables: verified in 'lux'" in out
    assert "cache defaults:" not in out and "idmap: map_idmap.json" not in out
    assert db_setup == [(os.getenv("USER"), "lux")]


def test_already_configured_database_asks_nothing(tmp_path, monkeypatch, capsys, db_setup):
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    monkeypatch.setattr(PostgresServer, "database_status", lambda self, name, timeout=5: (True, True))
    keyboard = Keyboard([""])                       # the default: the configured database
    capsys.readouterr()
    init([str(root)], keyboard=keyboard)
    assert len(keyboard.asked) == 1 and keyboard.asked[0].startswith("Name of the Postgres database")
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
    assert calls == [["git", "clone", "--", initialize.PIPELINE_CONFIGS_URL, str(root / "pipeline-configs")]]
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


def test_a_url_that_looks_like_an_option_is_still_the_url(tmp_path, monkeypatch):
    calls = []

    def fake_run(cmd, **kw):
        calls.append(cmd)
        return type("R", (), {"returncode": 128, "stderr": "fatal: not a repository", "stdout": ""})()

    monkeypatch.setattr(initialize.subprocess, "run", fake_run)
    root = tmp_path / "inst"
    with pytest.raises(RuntimeError, match="git clone"):
        init([str(root), "--clone=--upload-pack=touch x"])
    assert calls == [["git", "clone", "--", "--upload-pack=touch x", str(root / "pipeline-configs")]]


def fake_git(monkeypatch, calls):
    def fake_run(cmd, **kw):
        calls.append(cmd)
        fake_checkout(Path(cmd[-1]))
        return type("R", (), {"returncode": 0, "stderr": "", "stdout": ""})()
    monkeypatch.setattr(initialize.subprocess, "run", fake_run)
    monkeypatch.setattr(initialize.Installation, "default_configuration", REAL_DEFAULT)


def test_a_new_installation_clones_pipeline_configs(tmp_path, monkeypatch, capsys):
    calls = []
    fake_git(monkeypatch, calls)
    root = tmp_path / "inst"
    bp = init([str(root)])
    assert calls == [["git", "clone", "--", initialize.PIPELINE_CONFIGS_URL, str(root / "pipeline-configs")]]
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
    monkeypatch.setattr(initialize.Installation, "default_configuration", REAL_DEFAULT)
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
    """`Tuning.measure` and `pending` stubbed: a server (or none) whose
    settings differ from the recommendation by `pending`."""
    from lux_pipeline.storage.postgres.pg_tune import Machine, Server, Tuning

    def measure(cls, db, workers, idmap_table="idmap"):
        if seen is not None:
            seen.update(db=db, idmap_table=idmap_table, workers=workers)
        return cls(Machine(1, 1), Server({}, version="PostgreSQL 16.4") if srv else None,
                   "could not connect (connection refused)", workers, idmap_table)

    monkeypatch.setattr(Tuning, "measure", classmethod(measure))
    monkeypatch.setattr(Tuning, "pending", lambda self: list(pending))


def stub_build(monkeypatch):
    monkeypatch.setattr(Config, "get_idmap", lambda self: {})
    monkeypatch.setattr(Config, "cache_globals", lambda self, idmap=None: None)
    monkeypatch.setattr(Config, "instantiate", lambda self, name, which=None: getattr(self, which)[name])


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
    monkeypatch.setattr(PostgresServer, "probe", lambda self, timeout=5: (_ for _ in ()).throw(OSError("connection refused")))
    with pytest.raises(SystemExit):
        run_testinstall(cwd=root, monkeypatch=monkeypatch)
    lines = capsys.readouterr().out.splitlines()
    assert [l[:4] for l in lines[:5]] == ["OK  ", "OK  ", "OK  ", "OK  ", "FAIL"]
    assert lines[4].startswith("FAIL  postgres reachable: OSError: connection refused")
    assert "max_workers" in lines[3]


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
    assert lines[5].startswith("FAIL  idmap reachable: ConnectionError: no idmap")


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
    tuned_server(monkeypatch, pending=[])
    # a machine whose reference graph is built and running
    from lux_pipeline.storage.qlever.refgraph import ReferenceGraph
    monkeypatch.setattr(ReferenceGraph, "check", lambda self: [])
    assert run_testinstall(["--workers", "2"], cwd=root, monkeypatch=monkeypatch) is True
    lines = capsys.readouterr().out.splitlines()
    assert all(l.startswith("OK    ") for l in lines[:-1]) and lines[-1] == "All checks passed."
    assert lines[4].startswith("OK    postgres reachable")
    assert "1 entries" in lines[5] and "1 globals" in lines[6] and "sources built; " in lines[7] and "~42 records" in lines[7]
    assert lines[9] == "OK    machine alias: build_box"
    assert lines[10].startswith("OK    no old index files: none in ")
    assert lines[11].startswith("OK    reference graph: built, current and answering at ")
    assert lines[12].startswith("OK    validator schemas present: 11 schemas")
    assert lines[13] == "OK    bash completion current: none (lux completion > ~/.lux/lux.bash makes one)"
    assert "2 workers spawned and reported" in lines[14]
    assert lines[15] == ("OK    postgres tuned for the build: PostgreSQL 16.4: every setting as "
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
    from lux_pipeline.storage.postgres import pg_tune
    monkeypatch.setattr(pg_tune.Tuning, "measure", boom)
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
    assert EnvFile.named("default").path == default
    # a rerun uses it, and asks nothing
    init([str(root), "--no-create-db"], home=True, keyboard=Keyboard([]))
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
    # a path with a space is quoted (`EnvFile.quote`), and reads back as it is
    assert named.read_text() == f"LUX_BASEPATH='{second}'\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert EnvFile(named).basepath == str(second)
    assert (lux_dir() / "default.env").read_text().startswith(f"LUX_BASEPATH={first}\n")
    out = capsys.readouterr().out
    assert "this one is ~/.lux/lux-data.env: lux --env lux-data" in out
    assert "  lux --env lux-data testinstall" in out
    assert EnvFile.named("lux-data").path == named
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
    keyboard = Keyboard(["n"])
    root = tmp_path / "a"
    bp = init([str(root), "--no-create-db"], home=True, keyboard=keyboard)
    assert keyboard.asked == [f"Keep this installation's settings in {lux_dir()}, so lux works from any "
                              f"directory? [Y/n] "]
    assert (root / ".env").read_text() == f"LUX_BASEPATH={bp}\nLUX_GOOGLE_SHEET_ID=\nLUX_MACHINE_ALIAS=build_box\n"
    assert not lux_dir().exists()
    assert f"cd {root} && lux testinstall" in capsys.readouterr().out
    # a rerun keeps using it, without asking
    keyboard = Keyboard([])
    init([str(root), "--no-create-db"], home=True, keyboard=keyboard)
    assert keyboard.asked == [] and not lux_dir().exists()


def test_home_dotenv_flags(tmp_path, monkeypatch):
    fresh_home()
    init([str(tmp_path / "a"), "--no-create-db", "--no-home-dotenv"], keyboard=Keyboard([]))
    assert (tmp_path / "a" / ".env").exists() and not lux_dir().exists()
    bp = init([str(tmp_path / "b"), "--no-create-db", "--home-dotenv"], keyboard=Keyboard([]))
    assert (lux_dir() / "default.env").read_text().startswith(f"LUX_BASEPATH={bp}\n")


def test_an_answer_at_enter_is_yes(tmp_path, monkeypatch):
    fresh_home()
    init([str(tmp_path / "a"), "--no-create-db"], home=True, keyboard=Keyboard([""]))
    assert (lux_dir() / "default.env").exists()


def test_install_is_initialize(tmp_path, capsys):
    """An alias: the same module, listed once, with the alias beside it."""
    from lux_pipeline.cli import _entry as entry
    mod, err = entry.resolve_command("install")
    assert mod is initialize and err is None
    root = tmp_path / "inst"
    assert entry.run(["install", str(root), "--samples", "--no-create-db", "--no-home-dotenv",
                      "--machine-alias", "build_box"]) == 0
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


def test_setting_a_value_makes_the_file_private(tmp_path):
    env = tmp_path / ".env"
    env.write_text("LUX_BASEPATH=/x\n")
    env.chmod(0o664)
    assert EnvFile(env).set({"LUX_PG_PASSWORD": "secret"}) == ["LUX_PG_PASSWORD"]
    assert mode(env) == 0o600
    assert env.read_text() == "LUX_BASEPATH=/x\nLUX_PG_PASSWORD=secret\n"
    EnvFile(tmp_path / "new").write("x\n")
    assert mode(tmp_path / "new") == 0o600


def test_an_env_file_read_and_what_it_says(tmp_path):
    from lux_pipeline.environment import EnvHome
    env = EnvFile(tmp_path / ".env")
    assert (env.values, env.basepath, env.is_of(tmp_path)) == ({}, "", False)
    env.write(f"# mine\nLUX_BASEPATH='{tmp_path}/inst/system'\nOTHER=1\nLUX_LOG_DIR=here\nLUX_DATA_DIR=\n")
    assert env.basepath == f"{tmp_path}/inst/system"
    assert env.is_of(tmp_path / "inst") and not env.is_of(tmp_path / "ins")
    assert set(env.values) == {"LUX_BASEPATH", "LUX_LOG_DIR", "LUX_DATA_DIR"}
    # an empty one leaves the record's
    assert env.settings({"data_dir": "d", "log_dir": "l"}) == {"data_dir": "d", "log_dir": "here"}
    assert env.set({"LUX_LOG_DIR": "there", "LUX_TEMP_DIR": "t"}) == ["LUX_TEMP_DIR"]
    assert env.set({"LUX_LOG_DIR": "there"}, replace=True) == ["LUX_LOG_DIR"]
    assert str(env) == ".env" and str(EnvFile(EnvHome().path / "a.env")) == "~/.lux/a.env"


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
    keyboard = Keyboard(["Prod Build!", "prod-build"])
    root = tmp_path / "inst"
    init([str(root), "--no-create-db"], alias=None, keyboard=keyboard)
    assert len(keyboard.asked) == 2 and keyboard.asked[0].endswith("[build_box]: ")
    assert "machine_alias 'Prod Build!' should be lower-case letters" in capsys.readouterr().out
    assert env_alias(root) == ["prod-build"]
    # a rerun keeps it without asking; --machine-alias replaces it
    init([str(root), "--no-create-db"], alias=None, keyboard=Keyboard([]))
    assert "machine alias: prod-build (kept)" in capsys.readouterr().out
    init([str(root), "--no-create-db", "--machine-alias", "dev"], alias=None, keyboard=Keyboard([]))
    assert env_alias(root) == ["dev"]


def test_an_empty_answer_takes_the_suggestion_and_a_bad_flag_stops(tmp_path, monkeypatch):
    root = tmp_path / "inst"
    init([str(root), "--no-create-db"], alias=None, keyboard=Keyboard([""]))
    assert env_alias(root) == ["build_box"]
    with pytest.raises(ValueError, match="--machine-alias: machine_alias 'A B'"):
        init([str(tmp_path / "b"), "--no-create-db", "--machine-alias", "A B"], alias=None,
             keyboard=Keyboard([]))


def test_the_prompter_asks_only_a_person_and_takes_defaults_otherwise(monkeypatch):
    typed, asked = [], []
    monkeypatch.setattr("builtins.input", lambda q: asked.append(q) or typed.pop(0))
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: True, raising=False)
    p = initialize.Prompter()
    assert p.at_keyboard()
    typed[:] = ["", "no", "", "Y", "", "mine "]
    assert p.yes("Go?") is True and p.yes("Go?") is False
    assert p.no_by_default("Make it?") is False and p.no_by_default("Make it?") is True
    assert p.name("Name", "lux") == "lux" and p.name("Name", "lux") == "mine"
    assert asked == ["Go? [Y/n] ", "Go? [Y/n] ", "Make it? [y/N] ", "Make it? [y/N] ",
                     "Name [lux]: ", "Name [lux]: "]
    # a question's own answer (its flag) is never asked
    asked.clear()
    assert p.yes("Go?", assume=False) is False and p.no_by_default("Make it?", assume=True) is True
    # a prompter that assumes answers every question no flag settles, and is
    # at no keyboard: a name is its default
    sure = initialize.Prompter(assume=False)
    assert not sure.at_keyboard()
    assert sure.yes("Go?") is False and sure.no_by_default("Make it?", assume=True) is True
    assert sure.name("Name", "lux") == "lux"
    assert asked == []
    # nobody at the keyboard: each question's default
    monkeypatch.setattr(initialize.sys.stdin, "isatty", lambda: False, raising=False)
    assert not p.at_keyboard()
    assert p.yes("Go?") is True and p.no_by_default("Make it?") is False and p.name("Name", "lux") == "lux"
    assert asked == []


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


def test_a_password_goes_to_the_dotenv_never_a_record(tmp_path, capsys, db_setup):
    """SEC15: setting up the database with a password writes it to the
    installation's .env (0600), and the cache defaults record keeps none:
    one an operator put in caches.json is moved there."""
    root = tmp_path / "inst"
    init([str(root)])
    cc = root / "config_cache" / "caches.json"
    rec = json.load(open(cc))
    rec["password"] = "s3cret"
    cc.write_text(json.dumps(rec))
    capsys.readouterr()
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    caches = json.load(open(cc))
    assert caches["dbname"] == "lux" and "password" not in caches
    env = root / ".env"
    assert "LUX_PG_PASSWORD=s3cret" in env.read_text().splitlines()
    assert (env.stat().st_mode & 0o777) == 0o600
    assert ".env -> LUX_PG_PASSWORD (not in caches.json)" in out and "s3cret" not in out
    # and lux reads it from there
    assert Config(basepath=str(root)).defaults["cache"].get("password") == "s3cret"


@pytest.mark.parametrize("value", ["p #ss", "p#ss", "it's", "'quoted'", '"dq"', "trail ", " lead",
                                   "back\\slash\\'", "$HOME", "a=b", "plain-1.x/y:z@h", ""])
def test_a_value_set_reads_back_as_it_was(tmp_path, value):
    """SEC15 review: EnvFile.set writes a value python-dotenv (`values`)
    reads back identically: a space before #, quotes, a trailing space."""
    env = EnvFile(tmp_path / ".env")
    env.write("LUX_BASEPATH=/x\n")
    env.set({"LUX_PG_PASSWORD": value}, replace=True)
    assert env.values == {"LUX_BASEPATH": "/x", "LUX_PG_PASSWORD": value}


@pytest.mark.parametrize("value", ["two\nlines", "cr\rhere", "${HOME}x", "a'${X}'", "vt\x0bhere",
                                   "ls\u2028here", "nel\x85", "end\x0c"])
def test_a_value_a_dotenv_cannot_hold_is_refused(tmp_path, value):
    """A line break (the rest read as variables of its own) and ``${`` (expanded
    by python-dotenv, quoted or not) are refused, the file left as it was."""
    env = EnvFile(tmp_path / ".env")
    env.write("LUX_BASEPATH=/x\n")
    with pytest.raises(ValueError, match="cannot be written to a .env"):
        env.set({"LUX_LOG_DIR": "l", "LUX_PG_PASSWORD": value}, replace=True)
    assert (tmp_path / ".env").read_text() == "LUX_BASEPATH=/x\n"


def test_a_dotenv_is_utf_8_whatever_the_locale(tmp_path):
    """SEC15 review (R15-d): the .env is written and read as UTF-8, which
    python-dotenv reads, under a locale whose encoding is not."""
    path = tmp_path / ".env"
    script = ("import sys; from pathlib import Path; from lux_pipeline.environment import EnvFile; "
              "env = EnvFile(Path(sys.argv[1])); env.write('LUX_BASEPATH=/x\\n'); "
              "env.set({'LUX_PG_PASSWORD': 'p\\u00e9 \\u65e5x'}); env.set({'LUX_LOG_DIR': 'l'}); "
              "print(env.values['LUX_PG_PASSWORD'] == 'p\\u00e9 \\u65e5x')")
    environ = {**os.environ, "LC_ALL": "en_US.ISO8859-1", "LANG": "en_US.ISO8859-1",
               "PYTHONUTF8": "0", "PYTHONPATH": os.pathsep.join(sys.path)}
    environ.pop("PYTHONIOENCODING", None)
    done = subprocess.run([sys.executable, "-c", script, str(path)], env=environ,
                          capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == "True"
    assert EnvFile(path).values["LUX_PG_PASSWORD"] == "p\u00e9 \u65e5x"
    assert "LUX_PG_PASSWORD='p\u00e9 \u65e5x'" in path.read_bytes().decode("utf-8").splitlines()


def test_a_new_dotenvs_basepath_reads_back_as_it_was(tmp_path, capsys):
    """SEC15 review (R15-e): the LUX_BASEPATH of a new .env is written
    through `EnvFile.quote`, so a base path with " #" in it survives."""
    root = tmp_path / "an #inst"
    init([str(root)])
    assert EnvFile(root / ".env").basepath == str(root)


def with_recorded_password(root, password):
    cc = root / "config_cache" / "caches.json"
    rec = json.load(open(cc))
    rec["password"] = password
    cc.write_text(json.dumps(rec))
    return cc


def test_a_password_with_special_characters_reaches_the_dotenv_intact(tmp_path, capsys, db_setup):
    root = tmp_path / "inst"
    init([str(root)])
    cc = with_recorded_password(root, "p #s's ")
    init([str(root), "--create-db"])
    assert "password" not in json.load(open(cc))
    assert EnvFile(root / ".env").values["LUX_PG_PASSWORD"] == "p #s's "
    assert Config(basepath=str(root)).defaults["cache"]["password"] == "p #s's "


@pytest.mark.parametrize("password", [" pw x ", "pw\t", "  lead"])
def test_a_password_with_outer_spaces_reaches_the_connection_settings_intact(tmp_path, capsys,
                                                                            db_setup, password):
    """SEC15 review (R15-a): the password moved to the .env is the one the
    connection gets: `Setting.from_env` does not strip a secret."""
    root = tmp_path / "inst"
    init([str(root)])
    with_recorded_password(root, password)
    init([str(root), "--create-db"])
    assert EnvFile(root / ".env").values["LUX_PG_PASSWORD"] == password
    assert Config(basepath=str(root)).defaults["cache"]["password"] == password


def test_a_password_the_dotenv_cannot_hold_leaves_the_record_alone(tmp_path, capsys, db_setup):
    root = tmp_path / "inst"
    init([str(root)])
    cc = with_recorded_password(root, "a${B}c")
    before = cc.read_text()
    capsys.readouterr()
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    assert "database: not configured (LUX_PG_PASSWORD): a value with '${' cannot be written" in out
    assert cc.read_text() == before
    assert "LUX_PG_PASSWORD" not in EnvFile(root / ".env").values


def test_a_dotenv_that_cannot_be_written_leaves_the_record_alone(tmp_path, capsys, db_setup,
                                                                monkeypatch):
    """The .env is written first: when it fails, the record still has the
    password (it is never in neither)."""
    root = tmp_path / "inst"
    init([str(root)])
    cc = with_recorded_password(root, "s3cret")
    before = cc.read_text()

    def refuse(self, text):
        raise PermissionError("read-only")
    monkeypatch.setattr(EnvFile, "write", refuse)
    capsys.readouterr()
    init([str(root), "--create-db"])
    assert "database: FAILED: PermissionError: read-only" in capsys.readouterr().out
    assert cc.read_text() == before


def test_a_password_in_the_record_is_moved_on_a_rerun(tmp_path, capsys, db_setup):
    """Not only when the record is pointed at a new database: a rerun of an
    installation already set up moves one an operator wrote there since."""
    root = tmp_path / "inst"
    init([str(root), "--create-db"])
    cc = with_recorded_password(root, "s3cret")
    capsys.readouterr()
    init([str(root), "--create-db"])
    out = capsys.readouterr().out
    caches = json.load(open(cc))
    assert "password" not in caches and caches["dbname"] == "lux"
    assert EnvFile(root / ".env").values["LUX_PG_PASSWORD"] == "s3cret"
    assert "-> LUX_PG_PASSWORD (not in caches.json)" in out
