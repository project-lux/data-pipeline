"""`storage.postgres.server.PostgresServer`: the settings of the cache
defaults, what a message calls the server, and the questions asked of it
(`lux initialize`, `lux testinstall`, the dashboard, `pg_tune.Server`). No
Postgres: ``psycopg2.connect`` is stubbed."""

import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from psycopg2 import sql

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.storage.postgres import pg_tune, server as server_module
from lux_pipeline.storage.postgres.server import PostgresServer
from sql_text import sql_text

USER = os.getenv("USER")


class FakeCursor:
    def __init__(self, conn):
        self.conn = conn
        self.row = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        self.conn.statements.append(sql)
        sql = sql_text(sql)
        self.conn.executed.append((sql, params))
        self.row = self.conn.answer(sql, params)

    def fetchone(self):
        return self.row

    def fetchall(self):
        return []


class FakeConnection:
    """A connection whose queries are answered by `answers` (``{SQL start:
    row}``), recording what it was asked and whether it was closed."""

    def __init__(self, kw, answers):
        self.kw, self.answers = kw, answers
        self.executed, self.closed, self.autocommit = [], False, False
        self.statements = []      # as handed to execute: a string or a psycopg2.sql composition

    def answer(self, sql, params):
        for start, row in self.answers.items():
            if sql.startswith(start):
                return row
        return None

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        self.closed = True


@pytest.fixture
def connect(monkeypatch):
    """``psycopg2.connect`` stubbed: each call's keywords in `calls`, the
    connections made in `made`; a database named in `refuse` raises."""
    state = SimpleNamespace(calls=[], made=[], refuse=set(), answers={
        "SELECT version()": ("PostgreSQL 16.4 (Homebrew) on aarch64-apple-darwin, compiled by clang",),
    })

    def fake_connect(**kw):
        state.calls.append(kw)
        if kw.get("dbname") in state.refuse:
            raise OSError(f"no database {kw['dbname']}")
        conn = FakeConnection(kw, state.answers)
        state.made.append(conn)
        return conn

    monkeypatch.setattr(server_module.psycopg2, "connect", fake_connect)
    return state


def test_a_cache_defaults_record_with_blanks_and_placeholders():
    s = PostgresServer.from_cache_defaults({"host": "", "user": "", "password": "PASSWORD",
                                            "dbname": "DBNAME"})
    assert s.settings == {"host": "", "port": 5432, "user": USER, "password": "", "dbname": USER}
    assert s.describe() == f"local socket, database {USER}, user {USER}"
    assert PostgresServer.from_cache_defaults(None).settings == s.settings


def test_of_a_configuration_reads_its_cache_defaults():
    cfgs = SimpleNamespace(defaults={"cache": {"host": "db", "port": "6000", "dbname": "lux"}},
                           caches={"dbname": "not this"})
    assert PostgresServer.of(cfgs).describe() == f"db:6000, database lux, user {USER}"
    # a legacy caches record when there is no default record (PostgresStorage.cache_defaults)
    legacy = SimpleNamespace(defaults={"cache": {}}, caches={"dbname": "old"})
    assert PostgresServer.of(legacy).settings["dbname"] == "old"


def test_connect_names_the_database_and_the_time_limit(connect):
    s = PostgresServer.from_cache_defaults({"host": "db", "port": 5433, "user": "u", "password": "p",
                                            "dbname": "lux"})
    s.connect()
    s.connect("postgres", timeout=9)
    s.connect(timeout=None)
    common = {"host": "db", "port": 5433, "user": "u", "password": "p", "keepalives": 1,
              "keepalives_idle": 30}
    assert connect.calls == [{**common, "dbname": "lux", "connect_timeout": 5},
                             {**common, "dbname": "postgres", "connect_timeout": 9},
                             {**common, "dbname": "lux"}]


def test_probe_says_the_version_and_where(connect):
    s = PostgresServer.from_cache_defaults({})
    assert s.probe() == f"PostgreSQL 16.4 (Homebrew) on aarch64-apple-darwin at local socket, " \
                        f"database {USER}, user {USER}"
    assert connect.made[0].closed


def test_database_status_falls_back_to_the_postgres_database(connect):
    connect.refuse = {"lux"}
    connect.answers.update({"SELECT 1 FROM pg_database": (1,), "SELECT rolcreatedb": (False,)})
    s = PostgresServer.from_cache_defaults({"dbname": "lux"})
    assert s.database_status("other") == (True, False)
    assert [c["dbname"] for c in connect.calls] == ["lux", "postgres"]
    conn = connect.made[0]
    assert conn.closed and conn.executed[0] == ("SELECT 1 FROM pg_database WHERE datname = %s", ("other",))
    # neither answers: the last failure
    connect.refuse = {"lux", "postgres"}
    with pytest.raises(OSError, match="no database postgres"):
        s.database_status("other")


def test_create_database_runs_in_autocommit(connect):
    s = PostgresServer.from_cache_defaults({"dbname": "lux"})
    assert s.create_database("newdb") is True
    conn = connect.made[0]
    assert conn.autocommit and conn.closed
    assert conn.executed == [('CREATE DATABASE "newdb"', None)]


@pytest.mark.parametrize("name, text", [("lux_test", 'CREATE DATABASE "lux_test"'),
                                        ('a"b', 'CREATE DATABASE "a""b"'),
                                        ("a b", 'CREATE DATABASE "a b"')])
def test_create_database_composes_the_name_as_an_identifier(connect, name, text):
    s = PostgresServer.from_cache_defaults({"dbname": "lux"})
    s.create_database(name)
    conn = connect.made[0]
    assert conn.statements == [sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name))]
    assert conn.executed == [(text, None)]


def test_pg_tune_reads_the_server_through_it(connect, monkeypatch):
    """`pg_tune.Server.inspect` connects as the stores do (the settings as
    given, no placeholder resolved, no time limit) and reads the version
    up to " on "."""
    connect.answers.update({"SELECT current_setting('server_version_num')": (160004,)})
    srv, why = pg_tune.Server.inspect({"user": "USERNAME", "dbname": "lux"})
    assert why is None and srv.version == "PostgreSQL 16.4 (Homebrew)" and srv.version_num == 160004
    assert connect.calls == [{"user": "USERNAME", "dbname": "lux", "keepalives": 1, "keepalives_idle": 30}]
    assert connect.made[0].closed
    connect.refuse = {"lux"}
    srv, why = pg_tune.Server.inspect({"dbname": "lux"})
    assert srv is None and why == "could not connect (no database lux)"
