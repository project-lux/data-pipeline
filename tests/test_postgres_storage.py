"""Connections and tables, what every store in Postgres shares
(lux_pipeline/storage/postgres/base.py). No server: a stub connection."""

import psycopg2
import pytest

from lux_pipeline.storage.cache.postgres import DataCache, InternalRecordCache, PoolManager
from lux_pipeline.storage.postgres.base import ConnectionPool, PostgresStorage


class Conn:
    """`there` is the tables that exist; `lose` how many CREATEs find that
    another process made the tables first."""

    def __init__(self, there=(), lose=0, error=None, autocommit=True):
        self.there, self.lose, self.error = set(there), lose, error
        self.autocommit = autocommit
        self.made, self.commits, self.rollbacks = [], 0, 0

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def execute(self, sql, params=None):
        if "to_regclass" in sql:
            self.row = (params[0] if params[0] in self.there else None,)
            return
        self.made.append(" ".join(sql.split()))
        if self.error:
            raise self.error
        self.there |= {"one", "two"}
        if self.lose:
            self.lose -= 1
            raise psycopg2.errors.UniqueViolation("pg_type_typname_nsp_index")

    def fetchone(self):
        return self.row

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class Store(PostgresStorage):
    TABLES = "CREATE {table};"
    INDEXES = "INDEX {table};"

    def __init__(self, conn):
        self.conn = conn

    def backup_tables(self):
        return ["one", "two"]


def test_nothing_is_run_when_the_tables_are_there():
    s = Store(Conn({"one", "two"}))
    assert s._ensure_schema() is False and s.conn.made == []


def test_a_new_store_gets_its_indexes_in_the_same_statement():
    s = Store(Conn())
    assert s._ensure_schema() is True and s.conn.made == ["CREATE one;INDEX one;"]


def test_a_missing_second_table_builds_no_index_on_the_first():
    s = Store(Conn({"one"}))
    assert s._ensure_schema() is False and s.conn.made == ["CREATE one;"]


def test_another_worker_making_them_first_is_no_error():
    s = Store(Conn(lose=1))
    assert s._ensure_schema() is False and len(s.conn.made) == 1


def test_outside_autocommit_it_commits_and_rolls_back():
    s = Store(Conn(autocommit=False))
    s._ensure_schema()
    assert (s.conn.commits, s.conn.rollbacks) == (1, 0)
    s = Store(Conn(autocommit=False, lose=1))
    s._ensure_schema()
    assert (s.conn.commits, s.conn.rollbacks) == (0, 1)


def test_any_other_error_is_raised():
    s = Store(Conn(error=psycopg2.errors.InsufficientPrivilege("schema public")))
    with pytest.raises(psycopg2.errors.InsufficientPrivilege):
        s._ensure_schema()


@pytest.mark.parametrize("cls, indexed", [(DataCache, True), (InternalRecordCache, False)])
def test_a_caches_table(monkeypatch, cls, indexed):
    conn = Conn()
    pools = PoolManager()
    monkeypatch.setattr(PoolManager, "_instance", pools)
    monkeypatch.setattr(psycopg2, "connect", lambda **kw: conn)
    c = cls({"name": "aat", "host": "db", "port": 5433, "user": "u", "password": "p",
             "dbname": "d"})
    [sql] = conn.made
    assert sql.startswith(f"CREATE TABLE IF NOT EXISTS public.{c.name} (")
    assert ("_time_idx" in sql) is indexed
    assert c.pool_name == "db:5433/d" and pools.params["password"] == "p"


def test_settings_a_blank_record_gives(monkeypatch):
    monkeypatch.setenv("USER", "me")
    kw = PostgresStorage.connection_settings({"host": "", "password": "unused"})
    assert (kw["user"], kw["dbname"]) == ("me", "me") and not {"host", "port", "password"} & set(kw)


def test_the_caches_pool_is_not_the_base_classs(monkeypatch):
    monkeypatch.setattr(PoolManager, "_instance", None)
    monkeypatch.setattr(ConnectionPool, "_instance", None)
    assert type(ConnectionPool.get_instance()) is ConnectionPool
    assert type(PoolManager.get_instance()) is PoolManager
    assert PoolManager.get_instance() is PoolManager.get_instance()
