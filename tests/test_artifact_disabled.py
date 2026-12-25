"""A disabled artifact (``"disabled": true``, `Config.disabled`) and what is
made from it: a store leaves a disabled member out (compiled from the
others, not an error; one compiled with it a warning until it is compiled
again), while a disabled input is an error naming how to switch it back
on, since the generator reads its files. `lux config check` agrees. On the
W00 installation, with tests/artifact_fixtures.py's generators."""

import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.stores.entity_judgments import JudgmentStore
from lux_pipeline.cli._artifact_listing import Listing
from webui_fixtures import make_configs, make_installation

LOGGER = logging.getLogger("lux_pipeline")
AAT = "http://vocab.getty.edu/aat/"
SOURCES = ("ycba", "aat", "ulan")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


def judged(name, judgments, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Judged",
            "files": [f"{name}.json"], "judgments": judgments, **extra}


def store(members, name="entity_judgments"):
    return {"name": name, "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
            "files": [f"{name}.lmdb"], "artifacts": members}


def lines(name, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": [f"{name}.txt"], "rows": 1, **extra}


def reader(inputs, name="reader"):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Reader",
            "files": [f"{name}.txt"], "inputs": inputs}


def write(root, *records):
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))


def cache_for(tmp_path, *records):
    write(make_installation(tmp_path, sources=SOURCES), *records)
    return make_configs(tmp_path, sources=SOURCES).artifacts_cache


def again(tmp_path, *records):
    """The installation's configuration read again, `records` rewritten
    first (as ``lux config set``)."""
    write(tmp_path, *records)
    return make_configs(tmp_path, sources=SOURCES).artifacts_cache


M = judged("m", [[AAT + "300000001", {"id": None}]])
N = judged("n", [[AAT + "300000002", {"id": None}]])


def test_a_store_is_compiled_without_a_disabled_member(tmp_path):
    cache = cache_for(tmp_path, M, {**N, "disabled": True}, store(["m", "n"]))
    assert cache.disabled("n") and not cache.disabled("m")
    assert cache.artifact("entity_judgments").members == ["m"]
    assert cache.artifact("entity_judgments").disabled_members == ["n"]
    cache.artifact("m").make()
    assert cache.artifact("entity_judgments").cannot_make() == []
    entry = cache.artifact("entity_judgments").make()
    assert set(entry["artifacts"]) == {"m"}
    found = JudgmentStore(cache.artifact("entity_judgments").path())
    assert found.get(AAT + "300000001") is not None
    assert found.get(AAT + "300000002") is None
    assert cache.artifact("entity_judgments").stale() is None
    row = {r["name"]: r for r in cache.status()}["entity_judgments"]
    assert row["artifacts"] == ["m"] and row["level"] is None
    # the tree shows no member that is "not configured"
    nodes = [n for _, section in Listing(cache.status()).sections for n in section]
    store_node = next(n for n in nodes if n.name == "entity_judgments")
    assert [c.name for c in store_node.children] == ["m"]


def test_disabling_a_member_makes_its_store_stale_until_compiled_again(tmp_path):
    cache = cache_for(tmp_path, M, N, store(["m", "n"]))
    for name in ("m", "n", "entity_judgments"):
        cache.artifact(name).make()
    assert cache.artifact("entity_judgments").stale() is None

    cache = again(tmp_path, {**N, "disabled": True})
    assert cache.artifact("entity_judgments").stale_step() == (
        "warning", "compiled with n, disabled since", "lux artifact --type entity_judgments")
    cache.artifact("entity_judgments").make()
    assert cache.artifact("entity_judgments").stale() is None
    assert JudgmentStore(cache.artifact("entity_judgments").path()).get(AAT + "300000002") is None

    # enabled again: compiled without it, so stale until it is in again
    cache = again(tmp_path, N)
    assert cache.artifact("entity_judgments").stale() == \
        ("warning", "n changed since it was compiled")


def test_a_disabled_input_is_an_error_saying_how_to_enable_it(tmp_path):
    cache = cache_for(tmp_path, lines("a"), lines("b", disabled=True), reader(["a", "b"]))
    cache.artifact("a").make()
    assert cache.artifact("reader").inputs == ["a", "b"]
    row = {r["name"]: r for r in cache.status()}["reader"]
    assert row["blocked"] == [{
        "why": "input b is disabled",
        "do": "lux config unset b disabled, or take it out of reader's inputs "
              "(lux config edit reader)",
        "via": None}]
    assert cache.artifact("reader").cannot_make() == [
        "input b is disabled: lux config unset b disabled, or take it out of reader's "
        "inputs (lux config edit reader)"]
    with pytest.raises(ArtifactError, match="input b is disabled"):
        cache.artifact("reader").make()


def test_config_check_passes_a_disabled_member_and_warns_of_a_disabled_input(tmp_path):
    root = make_installation(tmp_path, sources=SOURCES)
    write(root, M, {**N, "disabled": True}, lines("b", disabled=True))
    cfgs = make_configs(tmp_path, sources=SOURCES)
    assert ArtifactCheck("entity_judgments", store(["m", "n"]), cfgs).own_problems() == []
    assert ArtifactCheck("reader", reader(["b"]), cfgs).own_problems() == [
        "warning: inputs: b is disabled, and this artifact's generator reads it: it cannot "
        "be made until b is enabled"]
