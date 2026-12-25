"""A statement that did not prepare still runs, as plain SQL.

`IdMap._prepare` treats a failed PREPARE (anything but a missing table or
column) as not fatal. Before, `_run` then raised `KeyError` for that
statement: `_db_get` swallowed it, so `get` answered None for every key
-- a map that reads as empty -- while `has_item`, `count`, `delete` and the
update-token methods raised. `_run` now executes the statement's own SQL
as a parameterised query.

No live postgres -- the cursor is stubbed.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import psycopg2
import pytest

from lux_pipeline.storage.idmap import subsidiary
from lux_pipeline.storage.idmap.postgres import IdMap
from lux_pipeline.process.utils.uricache import URICache

INTERNAL = "https://lux.collections.yale.edu/data/"
AAT = "http://vocab.getty.edu/aat/"

YUID_OUT = f"{INTERNAL}person/0123"
YUID_IN = "yuid:person/0123"
KEY_OUT = f"{AAT}300404670##quaPerson"
KEY_IN = "aat:300404670##quaPerson"
TOKEN = "build-7"


class Configs:
    ok_record_types = {"Person": "person"}

    def is_qua(self, key):
        return "##qua" in key

    def make_qua(self, key, typ):
        return f"{key}##qua{typ}"


class Cursor:
    """Records every statement; PREPARE fails for the names in `refuse`.
    Plain queries answer from `rows`, keyed by a fragment of their SQL."""

    def __init__(self, rows=None, refuse=()):
        self.rows = rows or {}
        self.refuse = set(refuse)
        self.calls = []
        self._out = []

    def execute(self, sql, params=None):
        if sql.startswith("PREPARE "):
            stmt = sql.split()[1]
            if any(f"_{n}_" in stmt for n in self.refuse):
                raise psycopg2.Error("cannot prepare")
            return
        self.calls.append((sql, params))
        if sql.startswith("EXECUTE "):
            raise AssertionError(f"executed a prepared statement: {sql}")
        self._out = next((list(v) for k, v in self.rows.items() if k in sql), [])

    def fetchall(self):
        return self._out

    def fetchone(self):
        return self._out[0] if self._out else None


class Conn:
    def __init__(self):
        self.rollbacks = 0

    def rollback(self):
        self.rollbacks += 1


def idmap(rows=None, cls=IdMap, refuse=()):
    m = object.__new__(cls)
    m.configs = Configs()
    m.table = "idmap"
    m.yuid_table = "idmap_yuid"
    m.prefix_map_out = {"yuid": INTERNAL, "aat": AAT}
    m.prefix_map_in = {v: k for (k, v) in m.prefix_map_out.items()}
    m.memory_cache = URICache(capacity=100)
    m.memory_cache_enabled = False
    m.update_token = TOKEN
    m.conn = Conn()
    m._conn_kw = {}
    m._hot = Cursor(rows, refuse)
    return m


def unprepared(rows=None):
    """A map whose statements all prepared, then lost from `_stmt` -- as a
    failed PREPARE leaves them."""
    m = idmap(rows)
    m._prepare()
    m._stmt.clear()
    return m


def test_get_answers_for_a_member_and_a_yuid():
    m = unprepared({"SELECT yuid FROM idmap WHERE uri": [(YUID_IN,)],
                    "SELECT uri FROM idmap WHERE yuid": [(KEY_IN,)]})
    assert m.get(KEY_OUT) == YUID_OUT
    assert m.get(YUID_OUT) == {KEY_OUT}
    assert m._hot.calls == [
        ("SELECT yuid FROM idmap WHERE uri = %s", (KEY_IN,)),
        ("SELECT uri FROM idmap WHERE yuid = %s AND missing_since IS NULL", (YUID_IN,)),
    ]
    assert m.conn.rollbacks == 0


def test_has_item():
    m = unprepared({"FROM idmap WHERE uri": [(1,)]})
    assert m.has_item(KEY_OUT) is True
    assert m.has_item(YUID_OUT) is False
    assert m._hot.calls == [
        ("SELECT 1 FROM idmap WHERE uri = %s", (KEY_IN,)),
        ("SELECT 1 FROM idmap_yuid WHERE yuid = %s", (YUID_IN,)),
    ]


def test_count():
    m = unprepared({"count(*)": [(3,)]})
    assert m.count(YUID_OUT) == 3
    assert m._hot.calls == [
        ("SELECT count(*) FROM idmap WHERE yuid = %s", (YUID_IN,))]


def test_delete():
    m = unprepared()
    assert m.delete(KEY_OUT) is None
    assert m._hot.calls == [("DELETE FROM idmap WHERE uri = %s", (KEY_IN,))]


def test_update_tokens():
    m = unprepared({"AND (token": [(1,)]})
    assert m.has_update_token(YUID_OUT) is True
    m.add_update_token(YUID_OUT)
    assert m._hot.calls == [
        ("SELECT 1 FROM idmap_yuid WHERE yuid = %s "
         "AND (token = %s OR missing_since IS NULL)", (YUID_IN, TOKEN)),
        ("INSERT INTO idmap_yuid (yuid, token) VALUES (%s, %s) "
         "ON CONFLICT (yuid) DO UPDATE SET missing_since = NULL "
         "WHERE idmap_yuid.missing_since IS NOT NULL", (YUID_IN, TOKEN)),
    ]


def test_a_failed_prepare_leaves_the_statement_running_as_plain_sql():
    """The path itself: PREPARE refused for one statement, the rest
    prepared and executed as before."""
    m = idmap({"SELECT yuid FROM idmap WHERE uri": [(YUID_IN,)]}, refuse={"fwd"})
    m._prepare()
    assert "fwd" not in m._stmt and "rev" in m._stmt
    assert m.conn.rollbacks == 1
    assert m.get(KEY_OUT) == YUID_OUT
    assert m._hot.calls == [("SELECT yuid FROM idmap WHERE uri = %s", (KEY_IN,))]


@pytest.mark.parametrize("sql, params, plain, ordered", [
    ("a = $1 AND b = $2", ("x", "y"), "a = %s AND b = %s", ("x", "y")),
    # out of order and repeated: the parameters follow the placeholders
    ("a = $2 OR b = $1 OR c = $2", ("x", "y"), "a = %s OR b = %s OR c = %s",
     ("y", "x", "y")),
    # a literal % is not a placeholder to psycopg2
    ("a LIKE 'p%' AND b = $1", ("x",), "a LIKE 'p%%' AND b = %s", ("x",)),
])
def test_placeholders_become_positional(sql, params, plain, ordered):
    (text, order) = IdMap._plain_sql(sql)
    assert text == plain
    assert tuple(params[i] for i in order) == ordered


def test_the_subsidiary_hydration_check_runs_unprepared():
    m = idmap({"FROM idmap_origin": [(1,)]}, cls=subsidiary.IdMap)
    m.origin_table = "idmap_origin"
    m.change_table = "idmap_changes"
    m._prepare()
    m._stmt.clear()
    assert m._is_hydrated(KEY_IN) is True
    assert m._hot.calls == [("SELECT 1 FROM idmap_origin WHERE key = %s", (KEY_IN,))]
