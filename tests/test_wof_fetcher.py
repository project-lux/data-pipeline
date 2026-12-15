"""The wof fetcher reads the decompressed SQLite distribution in place."""

import logging
import sqlite3
from types import SimpleNamespace

import ujson as json

from lux_pipeline.process.base.fetcher import Fetcher
from lux_pipeline.sources.wof.fetcher import WofFetcher


def make_db(path, rows, alternates=True):
    conn = sqlite3.connect(path)
    if alternates:
        # the table as the admin distribution has it (2026-12)
        conn.execute("CREATE TABLE geojson (id INTEGER NOT NULL, body TEXT, source TEXT, "
                     "alt_label TEXT, is_alt BOOLEAN, lastmodified INTEGER)")
        conn.execute("CREATE UNIQUE INDEX geojson_by_id ON geojson (id, source, alt_label)")
        conn.executemany("INSERT INTO geojson (id, body, is_alt, source, alt_label) VALUES (?, ?, ?, ?, ?)",
                         [(i, b, alt, "naturalearth" if alt else "whosonfirst", "naturalearth" if alt else None)
                          for i, b, alt in rows])
    else:
        conn.execute("CREATE TABLE geojson (id INTEGER NOT NULL, body TEXT)")
        conn.executemany("INSERT INTO geojson (id, body) VALUES (?, ?)", [r[:2] for r in rows])
    conn.commit()
    conn.close()


def make_fetcher(db):
    return WofFetcher({"name": "wof", "fetch": "https://data.whosonfirst.org/",
                       "dumpFilePath": str(db), "all_configs": SimpleNamespace(allow_network=False)})


def network(monkeypatch):
    asked = []
    monkeypatch.setattr(Fetcher, "fetch", lambda self, ident: asked.append(ident) or {"net": ident})
    return asked


def test_reads_the_place_not_its_alternate_geometry(tmp_path, monkeypatch):
    asked = network(monkeypatch)
    db = tmp_path / "latest_wof.db"
    make_db(db, [(85633793, json.dumps({"id": 85633793, "alt": True}), 1),
                 (85633793, json.dumps({"id": 85633793, "alt": False}), 0)])
    f = make_fetcher(db)
    got = f.fetch("856/337/93/85633793.geojson")
    assert got == {"data": {"id": 85633793, "alt": False}, "source": "wof", "identifier": "85633793.geojson"}
    assert f.fetch("85633793")["data"]["alt"] is False
    assert asked == []


def test_an_older_table_without_alternates_is_read(tmp_path, monkeypatch):
    network(monkeypatch)
    db = tmp_path / "latest_wof.db"
    make_db(db, [(1, json.dumps({"id": 1}), 0)], alternates=False)
    assert make_fetcher(db).fetch("1")["data"] == {"id": 1}


def test_a_place_not_in_the_database_is_fetched(tmp_path, monkeypatch):
    asked = network(monkeypatch)
    db = tmp_path / "latest_wof.db"
    make_db(db, [(1, json.dumps({"id": 1}), 0)])
    assert make_fetcher(db).fetch("2") == {"net": "2"}
    assert asked == ["2"]


def test_the_database_is_opened_once_per_process(tmp_path, monkeypatch):
    network(monkeypatch)
    db = tmp_path / "latest_wof.db"
    make_db(db, [(1, json.dumps({"id": 1}), 0)])
    f = make_fetcher(db)
    f.fetch("1")
    first = f._db[1]
    f.fetch("1")
    assert f._db[1] is first
    f._db = (-1,) + f._db[1:]        # as a forked worker would see it
    f.fetch("1")
    assert f._db[1] is not first


def test_no_database_warns_once_and_fetches(tmp_path, monkeypatch, caplog):
    asked = network(monkeypatch)
    f = make_fetcher(tmp_path / "latest_wof.db")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert f.fetch("1") == {"net": "1"}
        f.fetch("2")
    assert asked == ["1", "2"]
    warnings = [r.message for r in caplog.records if "no database" in r.message]
    assert len(warnings) == 1 and "lux download --source wof" in warnings[0]
