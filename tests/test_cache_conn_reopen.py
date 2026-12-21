"""A cache whose pool connection was closed takes a new one.

`merge_slice` ends with ``put_all("localsocket")``, which closes every
connection on the pool; each `PooledCache` on it still held the closed
connection in ``self.conn``, so the next read raised ``InterfaceError:
connection already closed``. A build called `merge_slice` once a worker and
never saw it; an update's worker calls it once a source (databox_dev,
2026-12-21: every merge worker failed on its second source).
"""

from lux_pipeline.storage.cache import postgres as pg
from lux_pipeline.storage.cache.postgres import PooledCache, PoolManager, usable


class Cursor:
    def __init__(self, conn):
        self.conn = conn

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, qry, params=None):
        self.conn.queries.append(qry)

    def fetchone(self):
        return {"ok": 1}


class Conn:
    made = 0

    def __init__(self, **kw):
        Conn.made += 1
        self.n = Conn.made
        self.closed = False
        self.autocommit = False
        self.queries = []

    def cursor(self, **kw):
        if self.closed:
            raise pg.psycopg2.InterfaceError("connection already closed")
        return Cursor(self)

    def close(self):
        self.closed = True

    def commit(self):
        pass

    def rollback(self):
        pass


def cache(pools, name):
    c = object.__new__(PooledCache)
    c.name, c.key = name, "identifier"
    c.config = {"name": name, "overwrite": True, "cursor_size": 1000}
    c._cols = None
    c.pools = pools
    c.pool_name = "localsocket"
    c.conn = None
    c.iterating_conn = None
    return c


def test_a_closed_pool_connection_is_made_again(monkeypatch):
    monkeypatch.setattr(pg.psycopg2, "connect", lambda **kw: Conn(**kw))
    Conn.made = 0
    pools = PoolManager()
    pools.make_pool("localsocket", user="u", dbname="d")
    first, second = cache(pools, "ycba_record_cache"), cache(pools, "ypm_record_cache")
    with first._cursor(internal=False) as cur:
        cur.execute("SELECT 1")
    with second._cursor(internal=False) as cur:
        cur.execute("SELECT 2")
    assert first.conn is second.conn and first.conn.n == 1

    # the end of merge_slice
    pools.put_all("localsocket")
    assert first.conn.closed and pools.conn is None and not usable(first.conn)

    # the next source's merge_slice: both caches read again
    with second._cursor(internal=False) as cur:
        cur.execute("SELECT 3")
    with first._cursor(internal=False) as cur:
        cur.execute("SELECT 4")
    assert first.conn is second.conn and first.conn.n == 3 and not first.conn.closed
    assert first.conn.queries == ["SELECT 3", "SELECT 4"]
    # the iterating connection the same
    with first._cursor(iter=True) as cur:
        cur.execute("SELECT 5")
    assert first.iterating_conn.n == 4 and first.iterating_conn.queries == ["SELECT 5"]


def test_usable():
    assert not usable(None)
    c = Conn()
    assert usable(c)
    c.close()
    assert not usable(c)

    class Fake:
        pass

    assert usable(Fake())
