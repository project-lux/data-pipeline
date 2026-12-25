"""An artifact's ``inputs`` (docs/artifacts.md, "`inputs`: artifacts an
artifact reads"): the generator gets their files, `make` refuses one never
made, one made again since makes the reader stale, `make_order` and
`cannot_make` take them like members, `lux artifact` makes a reader after
its input and not when the input failed, and `lux config check`. On the
W00 installation, with tests/artifact_fixtures.py's generators."""

import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.cli import _entry as entry
from webui_fixtures import make_configs, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")
SOURCES = ("ycba", "aat", "ulan")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


def lines(name, rows=2, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": [f"{name}.txt"], "rows": rows, **extra}


def reader(inputs, name="reader", **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Reader",
            "files": [f"{name}.txt"], "inputs": inputs, **extra}


def store(members, name="pairs"):
    return {"name": name, "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.pairs.Pairs",
            "files": [f"{name}.lmdb"], "artifacts": members}


def install(tmp_path, *records):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return root


def cache_for(tmp_path, *records):
    install(tmp_path, *records)
    return make_configs(tmp_path, sources=SOURCES).artifacts_cache


def test_the_generator_reads_its_inputs_files(tmp_path):
    cache = cache_for(tmp_path, lines("a"), lines("b", rows=1), reader(["b", "a"]))
    cache.artifact("a").make()
    cache.artifact("b").make()
    entry = cache.artifact("reader").make()
    with open(cache.artifact("reader").path()) as fh:
        assert fh.read() == "b\nb.txt 0\na\na.txt 0\na.txt 1\n"
    assert entry["files"][0]["rows"] == 3
    # what it read, kept as a store keeps its members
    assert set(entry["inputs"]) == {"a", "b"}
    assert entry["inputs"]["a"]["md5"] == [cache.artifact("a").entry["files"][0]["md5"]]
    assert "artifacts" not in entry


def test_it_refuses_an_input_never_made(tmp_path):
    cache = cache_for(tmp_path, lines("a"), lines("b"), reader(["a", "b"]))
    cache.artifact("a").make()
    with pytest.raises(ArtifactError, match=r"artifact reader cannot be made: input b: never "
                                            r"made; make its inputs first: lux artifact "
                                            r"--type a,b"):
        cache.artifact("reader").make()


def test_an_input_made_again_makes_it_stale(tmp_path):
    cache = cache_for(tmp_path, lines("a"), reader(["a"]))
    cache.artifact("a").make()
    cache.artifact("reader").make()
    assert cache.artifact("reader").stale() is None
    # the same again: still current
    cache.artifact("a").make()
    assert cache.artifact("reader").stale() is None
    cache.records["a"]["rows"] = 3
    cache.artifact("a").make()
    assert cache.artifact("reader").stale() == ("warning", "input a made again since it was made")
    cache.artifact("reader").make()
    assert cache.artifact("reader").stale() is None


def test_an_input_not_configured_is_an_error(tmp_path):
    cache = cache_for(tmp_path, lines("a"), reader(["a"]))
    cache.artifact("a").make()
    cache.artifact("reader").make()
    del cache.configs.artifacts["a"]
    assert cache.artifact("reader").stale() == ("error", "input a is not configured")
    row = {r["name"]: r for r in cache.status()}["reader"]
    assert row["inputs"] == ["a"] and row["artifacts"] == [] and row["level"] == "error"


def test_make_order_puts_inputs_first_and_adds_their_readers(tmp_path):
    cache = cache_for(tmp_path, lines("a"), lines("b"), reader(["a", "b"]),
                      store(["reader"]))
    assert cache.make_order(["reader", "b", "a"]) == ["a", "b", "reader", "pairs"]
    # making an input makes what reads it again, and what that is compiled into
    assert cache.make_order(["a"]) == ["a", "reader", "pairs"]
    assert cache.make_order(["b", "pairs"]) == ["b", "reader", "pairs"]


def test_cannot_make_follows_an_input(tmp_path):
    cache = cache_for(tmp_path, lines("a", sources=["nonesuch"]), reader(["a"]),
                      reader(["gone"], name="orphan"))
    assert cache.artifact("reader").cannot_make() == [
        "input a: source nonesuch is not configured: configure source nonesuch, or take it out "
        "of the artifact's sources (lux config edit a)"]
    assert cache.artifact("orphan").cannot_make() == [
        "input gone is not configured: configure gone, or take it out of orphan's inputs "
        "(lux config edit orphan)"]
    # the same as (why, do): lux artifact shows the step on its own
    assert cache.artifact("orphan").cannot_make_steps() == [
        ("input gone is not configured", "configure gone, or take it out of orphan's inputs "
                                         "(lux config edit orphan)")]


# --- lux artifact --------------------------------------------------------------------------------


def run(*argv):
    return entry.run(["artifact", "--no-ui", *argv])


def test_lux_artifact_makes_a_reader_after_its_input(tmp_path, monkeypatch, caplog):
    root = install(tmp_path, lines("a"), reader(["a"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert run("--type", "a") == 0
    assert "Also making reader: made from what is made" in caplog.text
    manifest = json.loads((root / "data/files/artifacts/manifest.json").read_text())
    assert set(manifest) == {"a", "reader"}


def test_lux_artifact_skips_a_reader_whose_input_failed(tmp_path, monkeypatch, capsys, caplog):
    root = install(tmp_path, lines("a", fail=True), reader(["a"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    assert run("--all") == 1
    assert "not made: a, reader" in capsys.readouterr().err
    assert "its input a was not made" in caplog.text


def test_a_stand_in_input_makes_its_reader(tmp_path, monkeypatch, caplog):
    root = install(tmp_path, lines("a"), lines("b"), reader(["a"]), reader(["a", "b"], name="r2"))
    use_installation(monkeypatch, root, sources=SOURCES)
    old = tmp_path / "old-a.txt"
    old.write_text("a.txt 0\n")
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert run("--type", "a", "--from-file", str(old)) == 0
    manifest = json.loads((root / "data/files/artifacts/manifest.json").read_text())
    # r2 waits for b, never made
    assert set(manifest) == {"a", "reader"}
    assert "artifact r2 not made yet: input b: never made" in caplog.text


# --- lux config check ----------------------------------------------------------------------------


def test_a_good_inputs_list_has_no_problems(tmp_path):
    cfgs = make_configs(install(tmp_path, lines("a"), reader(["a"])), sources=SOURCES)
    assert ArtifactCheck("reader", cfgs.artifacts["reader"], cfgs).input_problems() == []
    assert ArtifactCheck("a", cfgs.artifacts["a"], cfgs).input_problems() == []


@pytest.mark.parametrize("inputs, problem", [
    ("a", "inputs should be a list of artifact names, not 'a'"),
    (["a", "a"], "inputs: a listed more than once"),
    (["reader"], "inputs: an artifact cannot read itself"),
    (["nonesuch"], "inputs: nonesuch is not an artifact of this configuration"),
])
def test_inputs_problems(tmp_path, inputs, problem):
    cfgs = make_configs(install(tmp_path, lines("a")), sources=SOURCES)
    assert problem in ArtifactCheck("reader", reader(inputs), cfgs).input_problems()


def test_a_cycle_through_inputs_and_members_is_a_problem(tmp_path):
    cfgs = make_configs(install(tmp_path, reader(["pairs"]), store(["reader"])),
                        sources=SOURCES)
    assert ArtifactCheck("reader", cfgs.artifacts["reader"], cfgs).input_problems() == [
        "inputs: pairs is made from reader: a cycle"]


def test_lux_config_check_reports_an_input_not_configured(tmp_path):
    cfgs = make_configs(install(tmp_path, reader(["nonesuch"])), sources=SOURCES)
    problems = ArtifactCheck("reader", cfgs.artifacts["reader"], cfgs).own_problems()
    assert "inputs: nonesuch is not an artifact of this configuration" in problems
