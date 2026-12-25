"""AbstractCache, the interface every record cache implements, and FsCache
honouring all of it (item 38)."""

import datetime
import inspect
import logging
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pytest

from lux_pipeline.storage.cache.abstract import AbstractCache
from lux_pipeline.storage.cache.filesystem import FsCache, MergedRecordCache
from lux_pipeline.storage.cache.postgres import PooledCache

from test_cache_raw_and_fresh import cache as pg_cache


def required():
    """The methods AbstractCache leaves to the backend."""
    return [n for n, f in vars(AbstractCache).items()
            if callable(f) and "raise NotImplementedError()" in inspect.getsource(f)]


@pytest.mark.parametrize("cls", [PooledCache, FsCache])
def test_every_backend_provides_the_required_methods(cls):
    assert len(required()) > 10
    missing = [n for n in required() if getattr(cls, n) is getattr(AbstractCache, n)]
    assert missing == []


@pytest.mark.parametrize("name", ["backup", "restore", "backup_size", "optimize",
                                  "bloat", "rewrite", "drop_time_index"])
def test_optional_capabilities_are_not_in_the_interface(name):
    """process/backup.py and others find these with getattr; a stub here
    would make FsCache look like it had native backup."""
    assert not hasattr(AbstractCache, name)
    assert not hasattr(FsCache, name)


def test_postgres_set_still_checks_its_arguments():
    c = pg_cache()
    with pytest.raises(ValueError, match="Must give YUID or Identifier"):
        c.set({"a": 1})
    with pytest.raises(ValueError, match="Data must be a dict"):
        c.set("text", identifier="x")


def test_postgres_set_writes_the_same_row():
    c = pg_cache()
    c.conn.autocommit = True
    c.set({"a": 1}, yuid=12345)
    qry, params = c.conn.queries[-1]
    assert qry.startswith("INSERT INTO marklogic_merged_record_cache "
                          "(data,yuid,insert_time,record_time,refresh_time)")
    # the yuid became a string; record_time defaults to insert_time
    assert params[1] == "12345" and params[2] == params[3]
    assert params[4] == "9999-12-31T00:00:00Z"


# --- FsCache ---------------------------------------------------------------


@pytest.fixture
def fs(tmp_path):
    return FsCache({"name": "aat", "tabletype": "datacache", "base_dir": str(tmp_path)})


def fill(c, n=6):
    for i in range(n):
        c.set({"id": f"aat:{i}", "type": "Type" if i % 2 else "Place"}, identifier=f"3000{i}/x")


def at(c, key, when):
    c.set_metadata(key, "record_time", when)


def test_reads_and_writes(fs):
    fill(fs, 3)
    assert len(fs) == 3 and fs.len_estimate() == 3
    row = fs.get("30001/x")
    assert row["data"] == {"id": "aat:1", "type": "Type"}
    assert row["identifier"] == "30001/x" and row["source"] == "aat"
    assert isinstance(row["insert_time"], datetime.datetime)
    assert fs.get("30001/x", raw=True)["data"] == '{"id":"aat:1","type":"Type"}'
    assert "30001/x" in fs and "nope" not in fs
    fs["30009/x"] = {"data": {"id": "aat:9"}, "identifier": "30009/x"}
    assert fs["30009/x"]["data"] == {"id": "aat:9"}
    with pytest.raises(ValueError, match="different"):
        fs["30009/x"] = {"data": {}, "identifier": "other"}
    del fs["30009/x"]
    assert fs.get("30009/x") is None


def test_a_miss_is_not_a_warning(fs, caplog):
    assert fs.get("nope") is None
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]


def test_batch_reads(fs):
    fill(fs, 3)
    assert set(fs.get_multi(["30000/x", "gone", "30002/x"])) == {"30000/x", "30002/x"}
    assert fs.get_multi(["30000/x"], raw=True)["30000/x"]["data"].startswith("{")
    assert fs.has_multi(["30000/x", "gone"]) == {"30000/x"}


def test_times_come_from_the_file(fs):
    assert fs.latest() == "0000-01-01T00:00:00"
    fill(fs, 3)
    at(fs, "30000/x", "2020-01-01T00:00:00")
    at(fs, "30001/x", datetime.datetime(2021, 1, 1))
    at(fs, "30002/x", "2022-01-01T00:00:00Z")
    assert fs.metadata("30001/x", "record_time") == {"record_time": datetime.datetime(2021, 1, 1)}
    assert fs.metadata("30001/x")["insert_time"] == datetime.datetime(2021, 1, 1)
    assert fs.metadata("gone") is None
    # a UTC time becomes the local time a file keeps
    utc = datetime.datetime(2022, 1, 1, tzinfo=datetime.timezone.utc)
    assert fs.latest() == utc.astimezone().replace(tzinfo=None).isoformat()
    assert fs.has_item("30001/x", timestamp="2020-06-01")
    assert not fs.has_item("30000/x", timestamp="2020-06-01")
    # newest first, as postgres orders them
    assert list(fs.iter_keys_since("2020-06-01")) == ["30002/x", "30001/x"]
    assert fs.get_fresh("30001/x", since=datetime.datetime(2020, 6, 1))["data"]["id"] == "aat:1"
    assert fs.get_fresh("30000/x", since=datetime.datetime(2020, 6, 1)) is None
    assert fs.get_fresh("30000/x")["data"]["id"] == "aat:0"


def test_set_with_a_record_time(fs):
    fs.set({"id": "aat:0"}, identifier="a", record_time="2019-05-01T12:00:00")
    assert fs.metadata("a", "record_time")["record_time"] == datetime.datetime(2019, 5, 1, 12)


def test_the_other_metadata_lives_beside_the_record(fs, tmp_path):
    fill(fs, 2)
    assert fs.metadata("30000/x", "change") == {"change": None}
    fs.set_metadata("30000/x", "change", "portal")
    fs.set_metadata("30000/x", "valid", True)
    assert fs.metadata("30000/x", "change") == {"change": "portal"}
    row = fs.get("30000/x")
    assert row["change"] == "portal" and row["valid"] is True
    # not a record of its own
    assert len(fs) == 2 and sorted(fs.iter_keys()) == ["30000/x", "30001/x"]
    # a later set() replaces it
    fs.set({"id": "aat:0"}, identifier="30000/x", change="update")
    assert fs.get("30000/x")["change"] == "update" and "valid" not in fs.get("30000/x")
    fs.set({"id": "aat:0"}, identifier="30000/x")
    assert not os.path.exists(fs._path("30000/x") + ".meta")
    fs.set({"id": "aat:1"}, identifier="30001/x", valid=False)
    fs.delete("30001/x")
    assert not os.path.exists(fs._path("30001/x") + ".meta")
    fs.set({"id": "aat:1"}, identifier="30001/x", valid=False)
    fs.clear()
    assert os.listdir(fs.directory) == []


def test_metadata_fields_are_checked(fs):
    fill(fs, 1)
    with pytest.raises(ValueError, match="Unknown metadata field"):
        fs.metadata("30000/x", "colour")
    with pytest.raises(ValueError, match="unsettable"):
        fs.set_metadata("30000/x", "insert_time", "2020-01-01")
    assert fs.set_metadata("gone", "change", "x") is None
    assert not os.path.exists(fs._path("gone") + ".meta")


def test_slices_partition_the_records(fs):
    fill(fs, 7)
    keys = [list(fs.iter_keys_slice(n, 3)) for n in range(3)]
    assert sorted(sum(keys, [])) == sorted(fs.iter_keys())
    assert all(set(a).isdisjoint(b) for a in keys for b in keys if a is not b)
    assert [r["identifier"] for r in fs.iter_records_slice(1, 3)] == keys[1]
    with pytest.raises(ValueError):
        list(fs.iter_keys_slice(3, 3))


def test_keys_with_their_types(fs):
    fill(fs, 4)
    fs.set([1, 2], identifier="list")          # data with no type
    got = dict(fs.iter_keys_with_type())
    assert got == {"30000/x": "Place", "30001/x": "Type", "30002/x": "Place",
                   "30003/x": "Type", "list": None}
    sliced = [dict(fs.iter_keys_with_type(n, 3)) for n in range(3)]
    assert sorted(k for part in sliced for k in part) == sorted(got)
    assert [k for k, _ in fs.iter_keys_with_type(1, 3)] == list(fs.iter_keys_slice(1, 3))


def test_records_by_type(fs):
    fill(fs, 6)
    fs.set({"id": "aat:9", "type": "Language"}, identifier="lang")
    assert sorted(fs.iter_keys_type("Place")) == ["30000/x", "30002/x", "30004/x"]
    assert sorted(fs.iter_keys_type("Concept")) == ["30001/x", "30003/x", "30005/x", "lang"]
    assert [r["identifier"] for r in fs.iter_records_type("Language")] == ["lang"]
    parts = [list(fs.iter_keys_type_slice("Place", n, 2)) for n in range(2)]
    assert sorted(sum(parts, [])) == ["30000/x", "30002/x", "30004/x"]


def test_batching_is_plain_writes(fs):
    fs.defer_commits(every=10, batch=5)
    fs.set({"id": "aat:0"}, identifier="b")
    fs.checkpoint()
    fs.flush()
    fs.resume_commits()
    fs.commit()
    fs.shutdown()
    assert fs["b"]["data"] == {"id": "aat:0"}
    assert dict(fs.iter_items())["b"]["data"] == {"id": "aat:0"}


def test_empty_without_counting(fs):
    """The first key is asked for, and the iteration closed."""
    assert fs.is_empty()
    fill(fs, 2)
    assert not fs.is_empty()
    closed = []

    def keys():
        try:
            yield from ["a", "b"]
        finally:
            closed.append(True)
    fs.iter_keys = keys
    assert not fs.is_empty() and closed == [True]


def test_close_does_nothing_by_default(fs):
    assert fs.close() is None


def test_a_sample_of_keys(fs):
    fill(fs)
    ended = []
    fs.end_read = lambda: ended.append(True)
    assert fs.sample(n=2) == ["30000/x", "30001/x"]
    assert fs.sample(typ="Type") == ["30001/x", "30003/x", "30005/x"]
    assert fs.sample(since=datetime.datetime(2999, 1, 1)) == []
    assert fs.sample(n=0) == [] and len(ended) == 4


def test_a_yuid_keyed_cache(tmp_path):
    c = MergedRecordCache({"name": "merged", "base_dir": str(tmp_path)})
    y = "0123456789abcdef0123456789abcdef0123"
    c[y] = {"id": "x"}
    row = c.get(y)
    assert (row["yuid"], row["data"]) == (y, {"id": "x"})
    assert list(c.iter_items()) == [(y, c.get(y))]


# --- json_format and json_schema ---------------------------------------------------------------


def fs_with(tmp_path, **cfg):
    return FsCache({"name": "cfg", "tabletype": "cache", "base_dir": str(tmp_path), **cfg})


REC = {"id": "http://x/é", "n": [1]}


@pytest.mark.parametrize("fmt,text", [
    (None, '{"id":"http:\\/\\/x\\/\\u00e9","n":[1]}'),               # ujson's defaults, as before
    ("compact", '{"id":"http://x/é","n":[1]}'),
    ("normalized", '{\n  "id": "http://x/é",\n  "n": [\n    1\n  ]\n}\n'),
    ({"indent": 4, "escape_forward_slashes": False}, '{\n    "id": "http://x/\\u00e9",\n    "n": [\n        1\n    ]\n}\n'),
])
def test_json_format(tmp_path, fmt, text):
    c = fs_with(tmp_path, **({} if fmt is None else {"json_format": fmt}))
    c.set(REC, identifier="r")
    assert Path(c.path("r")).read_text(encoding="utf-8") == text == c.read_text("r")
    assert c["r"]["data"] == REC


def test_an_unknown_json_format_is_refused(tmp_path):
    with pytest.raises(ValueError, match="json_format 'pretty' is not one of compact, normalized"):
        fs_with(tmp_path, json_format="pretty")


def test_json_schema_warns_on_set_and_writes_anyway(tmp_path, caplog):
    schema = {"type": "object", "required": ["id"], "properties": {"n": {"type": "array"}}}
    (tmp_path / "s.json").write_text(__import__("json").dumps(schema))
    for c in (fs_with(tmp_path, json_schema=schema), fs_with(tmp_path, json_schema="s.json")):
        assert c.record_problems(REC) == []
        assert c.record_problems({"n": 1}) == ["record: 'id' is a required property",
                                               "n: 1 is not of type 'array'"]
        with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
            c.set({"n": 1}, identifier="bad")
        assert "cfg_cache: bad: n: 1 is not of type 'array'" in caplog.text
        assert c["bad"]["data"] == {"n": 1}
    assert fs_with(tmp_path).record_problems({"n": 1}) == []        # no schema, no checks
    with pytest.raises(ValueError, match="not a valid JSON Schema"):
        fs_with(tmp_path, json_schema={"type": 12}).schema_validator()


# --- FsCache's record operations, for any directory of JSON records ----------------------------


def test_fs_record_operations(tmp_path):
    from lux_pipeline.storage.cache.filesystem import RecordError
    schema = {"type": "object", "required": ["id"], "properties": {"n": {"type": "integer"}}}
    c = fs_with(tmp_path, json_format="normalized", json_schema=schema)
    path, warnings = c.create("r", {"id": "a", "n": 1})
    assert (path, warnings) == (str(tmp_path / "cfg_cache" / "r.json"), [])
    assert c.text("r") == '{\n  "id": "a",\n  "n": 1\n}\n' and c.read("r") == {"id": "a", "n": 1}
    with pytest.raises(RecordError, match="already exists"):
        c.create("r", {"id": "b"})
    assert c.validate("r", {"n": "x"}) == ["record: 'id' is a required property",
                                           "n: 'x' is not of type 'integer'"]
    with pytest.raises(RecordError, match="not writing r: record: 'id' is a required") as e:
        c.write("r", {"n": 2})
    assert len(e.value.problems) == 1 and c.read("r")["n"] == 1
    assert c.diff("r", {"id": "a", "n": 2}).endswith('-  "n": 1\n+  "n": 2\n }\n')
    os.utime(path, (1, 1))
    c.write("r", {"id": "a", "n": 1})                     # unchanged: the file is left alone
    assert os.stat(path).st_mtime == 1
    path, warnings = c.write_text("r", '{"id": "a", "n": 3, "n": 4}')
    assert c.read("r") == {"id": "a", "n": 4}
    assert warnings == ["warning: n appears twice in the file; only the last value counts"]
    Path(path).write_text('{"id": "a", "id": "b"}')
    assert c.check("r") == ["warning: id appears twice in the file; only the last value counts"]
    Path(path).write_text("{nope")
    assert c.check("r")[0].startswith("not JSON")
    with pytest.raises(RecordError, match="is not JSON"):
        c.read("r")
    assert c.delete("r") == path and not os.path.exists(path)
    with pytest.raises(RecordError, match="record 'r' is not in"):
        c.text("r")


def test_setitem_takes_a_full_record_or_the_json(fs):
    # a full record: its data stored, its identifier checked
    fs["a"] = {"identifier": "a", "data": {"id": "a"}}
    assert fs["a"]["data"] == {"id": "a"}
    with pytest.raises(ValueError, match="different"):
        fs["b"] = {"identifier": "c", "data": {"id": "c"}}
    # data that is not a dict is no record: the json is {"data": "<text>"}
    # (the loader's `other` format: a pleiades Turtle block)
    fs["abbey"] = {"data": "<https://pleiades.stoa.org/vocabularies/abbey> a skos:Concept ."}
    assert fs["abbey"]["data"] == {"data": "<https://pleiades.stoa.org/vocabularies/abbey> a skos:Concept ."}
