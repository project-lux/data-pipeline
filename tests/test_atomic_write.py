"""Files written whole or not at all (process/utils/io: `Replacing`,
`write_json`) and for their owner alone (`write_private`). About twenty
copies of the tmp-then-rename steps used to keep three tmp names, some of
them shared by two writers, and most left the tmp file behind when the
write failed."""

import gzip
import json
import os
import stat

import pytest
import ujson

from lux_pipeline.process.utils.io import Replacing, write_json, write_private


def names(d):
    return sorted(os.listdir(d))


def test_a_file_is_renamed_into_place_when_the_block_ends(tmp_path):
    path = tmp_path / "a.txt"
    path.write_text("old")
    with Replacing(path) as fh:
        fh.write("new ✓")
        # until then a reader sees the old file, and the new one has a
        # name of this process's own
        assert path.read_text() == "old"
        assert names(tmp_path) == ["a.txt", f"a.txt.{os.getpid()}.tmp"]
    assert path.read_text(encoding="utf-8") == "new ✓"
    assert names(tmp_path) == ["a.txt"]


def test_a_failed_write_leaves_the_old_file_and_no_tmp(tmp_path):
    path = tmp_path / "a.txt"
    path.write_text("old")
    with pytest.raises(RuntimeError):
        with Replacing(path) as fh:
            fh.write("half")
            raise RuntimeError("stopped")
    assert path.read_text() == "old" and names(tmp_path) == ["a.txt"]


def test_binary_and_gzipped_files(tmp_path):
    with Replacing(tmp_path / "b.bin", "wb") as fh:
        fh.write(b"\x00\x01")
    with Replacing(tmp_path / "t.gz", gz=True, compresslevel=1) as fh:
        fh.write("line ✓\n")
    with Replacing(tmp_path / "b.gz", "wb", gz=True) as fh:
        fh.write(b"bytes")
    assert (tmp_path / "b.bin").read_bytes() == b"\x00\x01"
    assert gzip.open(tmp_path / "t.gz", "rt", encoding="utf-8").read() == "line ✓\n"
    assert gzip.open(tmp_path / "b.gz", "rb").read() == b"bytes"
    assert names(tmp_path) == ["b.bin", "b.gz", "t.gz"]


def test_with_no_mode_the_caller_writes_the_tmp_file(tmp_path):
    src = tmp_path / "src"
    src.write_text("copied")
    with Replacing(tmp_path / "dest", mode=None) as out:
        assert not os.path.exists(out.tmp)
        with open(out.tmp, "w") as fh:
            fh.write(src.read_text())
    assert (tmp_path / "dest").read_text() == "copied"
    # nothing written and a failure: nothing to remove, nothing raised but it
    with pytest.raises(OSError):
        with Replacing(tmp_path / "gone", mode=None):
            raise OSError("no")
    assert names(tmp_path) == ["dest", "src"]


def test_a_named_tmp_file(tmp_path):
    part = tmp_path / "d.bin.part"
    with Replacing(tmp_path / "d.bin", "wb", tmp=part) as fh:
        fh.write(b"x")
        assert part.exists()
    with pytest.raises(ValueError):
        with Replacing(tmp_path / "e.bin", "wb", tmp=tmp_path / "e.bin.part") as fh:
            fh.write(b"x")
            raise ValueError
    assert names(tmp_path) == ["d.bin"]


def test_commit_and_discard_by_hand(tmp_path):
    """What the update export does: five files, each committed only when
    all of them are written."""
    kept, dropped = Replacing(tmp_path / "kept"), Replacing(tmp_path / "dropped")
    kept.write("k")
    dropped.write("d")
    kept.close()
    kept.commit()
    dropped.discard()
    dropped.discard()  # twice is fine
    assert names(tmp_path) == ["kept"] and (tmp_path / "kept").read_text() == "k"


def test_a_failed_rename_removes_the_tmp_file(tmp_path):
    (tmp_path / "dir").mkdir()
    (tmp_path / "dir" / "inside").write_text("")
    with pytest.raises(OSError):
        with Replacing(tmp_path / "dir") as fh:
            fh.write("a file onto a directory")
    assert names(tmp_path) == ["dir"]


def test_write_json_keeps_each_callers_format(tmp_path):
    path = tmp_path / "x.json"
    write_json(path, {"b": "/é", "a": 1}, newline=True, indent=2, sort_keys=True,
               ensure_ascii=False)
    assert path.read_text(encoding="utf-8") == '{\n  "a": 1,\n  "b": "/é"\n}\n'
    write_json(path, {"u": "a/b"}, dumps=ujson.dumps, escape_forward_slashes=False)
    assert path.read_text() == '{"u":"a/b"}'
    assert json.loads(path.read_text()) == {"u": "a/b"}


def test_data_that_cannot_be_written_leaves_the_file_as_it_was(tmp_path):
    path = tmp_path / "x.json"
    write_json(path, [1])
    with pytest.raises(TypeError):
        write_json(path, {"no": object()})
    assert path.read_text() == "[1]" and names(tmp_path) == ["x.json"]


def mode(path):
    return stat.S_IMODE(os.stat(path).st_mode)


def test_write_private_makes_a_file_its_owners_alone(tmp_path):
    new = tmp_path / "token"
    write_private(new, "secret\n")
    assert new.read_text() == "secret\n" and mode(new) == 0o600
    # one there already, readable by all, is made private first
    old = tmp_path / "old"
    old.write_text("before, and longer")
    os.chmod(old, 0o644)
    write_private(old, "after")
    assert old.read_text() == "after" and mode(old) == 0o600


def test_write_private_writes_through_a_link(tmp_path):
    """The machine's .env is a link to ~/.lux/default.env: written in place,
    it stays one."""
    target = tmp_path / "default.env"
    target.write_text("A=1\n")
    link = tmp_path / ".env"
    link.symlink_to(target)
    write_private(link, "A=2\n")
    assert link.is_symlink() and target.read_text() == "A=2\n" and mode(target) == 0o600
