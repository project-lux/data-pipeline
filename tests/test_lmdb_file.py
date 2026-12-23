"""`LmdbWriter` makes a file whole; `LmdbFile` reads it
(lux_pipeline/storage/lmdb/base.py)."""

import os

import lmdb
import pytest

from lux_pipeline.storage.lmdb.base import LmdbFile, LmdbWriter


class Letters(LmdbFile):
    databases = (b"one", b"two")

    @staticmethod
    def load(data):
        return data.decode("ascii")


def write(path, rows, meta=None, size=2 ** 20, **kw):
    with LmdbWriter(str(path), size, databases=Letters.databases, **kw) as w:
        n = w.append(rows, b"one")
        w.put_meta(meta or {"made": "now"})
    return n


@pytest.mark.parametrize("directory", [False, True])
def test_what_is_written_is_read(tmp_path, directory):
    path = tmp_path / "x.lmdb"
    assert write(path, [(b"a", b"1"), (b"b", b"2")], directory=directory) == 2
    assert os.path.isdir(path) is directory
    assert os.listdir(tmp_path) == ["x.lmdb"]
    f = Letters(str(path))
    assert f.env is None                         # opened when first asked
    assert f.get_from(b"one", "a") == "1" and f.get_from(b"one", "z") is None
    assert f.get_from(b"one", "x" * 600) is None
    assert f.get_many_from(b"one", ["b", "a", "z", "x" * 600]) == {"a": "1", "b": "2"}
    assert list(f.items_from(b"one")) == [("a", "1"), ("b", "2")]
    assert (f.count(b"one"), f.count(b"two")) == (2, 0)
    assert f.meta == {"made": "now"} and f.names() == [b"meta", b"one", b"two"]
    f.close()
    assert f.get_from(b"one", "b") == "2"        # and again after a close
    f.close()


def test_no_file_is_the_readers_own_error(tmp_path):
    class Missing(Letters):
        missing_error = KeyError
    with pytest.raises(FileNotFoundError):
        Letters(str(tmp_path / "x.lmdb")).open()
    with pytest.raises(KeyError, match="does not exist"):
        Missing(str(tmp_path / "x.lmdb")).meta


def test_a_full_map_grows_and_every_row_is_there_once(tmp_path):
    rows = [(b"%06d" % n, b"x" * 400) for n in range(9000)]
    with LmdbWriter(str(tmp_path / "x.lmdb"), 2 ** 20, databases=(b"one",)) as w:
        assert w.append(iter(rows), b"one", chunk=700) == 9000
        assert w.env.info()["map_size"] > 2 ** 20
    f = LmdbFile(str(tmp_path / "x.lmdb"))
    f.databases = (b"one",)
    assert list(f.items_from(b"one")) == [(k.decode(), v) for k, v in rows]
    f.close()


def test_a_map_that_cannot_grow_enough_is_an_error(tmp_path, monkeypatch):
    monkeypatch.setattr(LmdbWriter, "GROW_ATTEMPTS", 1)
    with pytest.raises(lmdb.MapFullError, match="in 1 doublings"):
        write(tmp_path / "x.lmdb", [(b"%06d" % n, b"x" * 400) for n in range(9000)], size=2 ** 20)
    assert os.listdir(tmp_path) == []


@pytest.mark.parametrize("directory", [False, True])
def test_a_failure_leaves_what_was_there(tmp_path, directory):
    path = tmp_path / "x.lmdb"
    write(path, [(b"a", b"1")], directory=directory)
    with pytest.raises(OSError, match="disk"):
        with LmdbWriter(str(path), 2 ** 20, databases=Letters.databases, directory=directory) as w:
            w.append([(b"b", b"2")], b"one")
            raise OSError("disk")
    assert os.listdir(tmp_path) == ["x.lmdb"]
    with Letters(str(path)) as f:
        assert list(f.items_from(b"one")) == [("a", "1")]


@pytest.mark.parametrize("rows", [[(b"b", b"1"), (b"a", b"2")], [(b"a", b"1"), (b"a", b"2")]])
def test_rows_out_of_order_are_refused(tmp_path, rows):
    with pytest.raises(RuntimeError, match="1 keys out of order"):
        write(tmp_path / "x.lmdb", rows)
    assert os.listdir(tmp_path) == []


def test_starting_from_a_copy_leaves_the_original(tmp_path):
    old, new = tmp_path / "old.lmdb", tmp_path / "new.lmdb"
    write(old, [(b"a", b"1")])
    write(new, [(b"b", b"2")], start_from=str(old))
    with Letters(str(new)) as f:
        assert list(f.items_from(b"one")) == [("a", "1"), ("b", "2")]
    with Letters(str(old)) as f:
        assert list(f.items_from(b"one")) == [("a", "1")]


def test_what_a_killed_run_left_is_replaced(tmp_path):
    (tmp_path / "x.lmdb.tmp").write_bytes(b"half")
    write(tmp_path / "x.lmdb", [(b"a", b"1")])
    assert os.listdir(tmp_path) == ["x.lmdb"]
