"""The compiled stores (docs/artifacts.md, "Applied changes", "Compiling"):
the ``artifacts`` record key and its checks, `ArtifactCache` building a store
from its members and keeping it stale when one is made again, `lux artifact`
making members before their stores, and the first store, the entity
judgments (`artifacts/stores/entity_judgments.py`), compiled from the Getty replaced ids and
the language type overrides. On the W00 installation; no database, no
network (the Getty endpoint is stubbed)."""

import json
import logging
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline import runtime
from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts.artifact import Artifact
from lux_pipeline.process.network import http as network_http
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.languages import LanguageTypes
from lux_pipeline.artifacts.stores.base import write_store
from lux_pipeline.artifacts.stores.entity_judgments import JudgmentStore, judgment_problem, resolve_chains
from lux_pipeline.cli import _entry as entry
from webui_fixtures import make_configs, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")
AAT = "http://vocab.getty.edu/aat/"
ULAN = "http://vocab.getty.edu/ulan/"
WD = "http://www.wikidata.org/entity/"
SOURCES = ("ycba", "aat", "ulan")


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    monkeypatch.setattr(network_http.time, "sleep", lambda s: None)
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


def judged(name, judgments, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Judged",
            "files": [f"{name}.json"], "judgments": judgments, **extra}


def store(members, name="entity_judgments", **extra):
    return {"name": name, "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
            "files": [f"{name}.lmdb"], "artifacts": members, **extra}


def install(tmp_path, *records):
    root = make_installation(tmp_path, sources=SOURCES)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return root


def cache_for(tmp_path, *records):
    install(tmp_path, *records)
    return make_configs(tmp_path, sources=SOURCES).artifacts_cache


def read(cache, name="entity_judgments"):
    return JudgmentStore(cache.artifact(name).path())


def sparql(rows):
    return json.dumps({"head": {"vars": ["from", "to"]},
                       "results": {"bindings": [{"from": {"type": "uri", "value": f},
                                                 "to": {"type": "uri", "value": t}}
                                                for f, t in rows]}})


class Answer:
    def __init__(self, text):
        self.text, self.status_code = text, 200


# --- the store ---------------------------------------------------------------------------------


def test_a_store_compiles_the_getty_ids_and_the_language_types(tmp_path, monkeypatch):
    getty = {"name": "getty_replacement_uris", "type": "artifact",
             "generatorClass": "lux_pipeline.artifacts.getty.ReplacementUris",
             "files": ["getty_replacement_uris.json"]}
    langs = judged("type_overrides", [])
    cache = cache_for(tmp_path, getty, langs,
                      store(["getty_replacement_uris", "type_overrides"]))
    monkeypatch.setattr(network_http.requests, "get", lambda *a, **k: Answer(sparql([
        (AAT + "300000001", AAT + "300000002"),
        (ULAN + "500000001-agent", ULAN + "500000002")])))
    cache.artifact("getty_replacement_uris").make()
    # LanguageTypes' file, as it writes it, read by its own judgments()
    langs_file = Path(cache.directory, "type_overrides.json")
    cache.artifact("type_overrides").make()
    langs_file.write_text(json.dumps({AAT + "300388277": "Language", WD + "Q1860": "Language"}))
    monkeypatch.setattr(Artifact, "generator_class", _with_language_types(Artifact.generator_class))

    entry = cache.artifact("entity_judgments").make()
    store_ = read(cache)
    assert store_.get(AAT + "300000001") == {
        "id": AAT + "300000002", "origin": [{"artifact": "getty_replacement_uris"}]}
    # canonical keys: ULAN's -agent is fixed as its mapper fixes it, with no mapper built
    assert store_.get(ULAN + "500000001")["id"] == ULAN + "500000002"
    assert store_.get(AAT + "300388277") == {
        "type": "Language", "replaces": "Type", "origin": [{"artifact": "type_overrides"}]}
    # Wikidata is not a source here: its URI is never canonical, so not kept
    assert store_.get(WD + "Q1860") is None
    assert len(store_) == 3
    meta = store_.meta
    assert meta["members"]["type_overrides"]["not canonical"] == 1
    assert meta["members"]["getty_replacement_uris"]["judgments"] == 2
    assert entry["files"][0]["rows"] == 3
    assert entry["artifacts"] == {
        m: {"generated_at": cache.artifact(m).entry["generated_at"],
            "md5": [cache.artifact(m).entry["files"][0]["md5"]]}
        for m in ("getty_replacement_uris", "type_overrides")}
    assert store_.get_many([AAT + "300000001", AAT + "nothing"]).keys() == {AAT + "300000001"}
    store_.close()


def _with_language_types(original):
    """generator_class with type_overrides' generator LanguageTypes, whose
    generate asks Wikidata: the test writes its file instead."""
    def generator_class(self):
        return LanguageTypes if self.name == "type_overrides" else original(self)
    return generator_class


def test_a_later_member_wins_and_a_class_comes_with_its_replaces(tmp_path, caplog):
    a, b = AAT + "300000001", AAT + "300000002"
    cache = cache_for(tmp_path,
                      judged("first", [[a, {"id": AAT + "300000009"}],
                                       [b, {"type": "Language", "replaces": "Type"}]]),
                      judged("second", [[a, {"id": AAT + "300000008"}],
                                        [b, {"type": "Place", "origin": {"row": 7}}]]),
                      store(["first", "second"]))
    cache.artifact("first").make()
    cache.artifact("second").make()
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        cache.artifact("entity_judgments").make()
    assert "2 URIs judged differently by two members" in caplog.text
    s = read(cache)
    assert s.get(a)["id"] == AAT + "300000008"
    assert s.get(b) == {"type": "Place", "origin": [{"artifact": "first"},
                                                    {"artifact": "second", "row": 7}]}


def test_a_replacement_by_itself_keeps_only_its_class(tmp_path):
    a, b = AAT + "300000001", AAT + "300000002"
    cache = cache_for(tmp_path, judged("m", [[a, {"id": "https://vocab.getty.edu/aat/300000001"}],
                                             [b, {"id": b, "type": "Language"}]]),
                      store(["m"]))
    cache.artifact("m").make()
    cache.artifact("entity_judgments").make()
    s = read(cache)
    assert s.get(a) is None
    assert s.get(b) == {"type": "Language", "origin": [{"artifact": "m"}]}
    assert s.meta["members"]["m"]["itself"] == 1


def test_chains_are_followed_and_take_the_first_class_on_them():
    judgments = {
        "a": {"id": "b"}, "b": {"id": "c", "type": "Place"}, "c": {"id": "d"},
        "n": {"id": "c2"}, "c2": {"id": None},
        "t": {"id": "u"}, "u": {"type": "Language", "replaces": "Type"},
        "own": {"id": "b", "type": "Type"},
    }
    out, chains = resolve_chains(judgments)
    assert out["a"] == {"id": "d", "type": "Place", "via": ["b", "c"]}
    assert out["n"] == {"id": None, "via": ["c2"]}
    assert out["t"] == {"id": "u", "type": "Language", "replaces": "Type"}
    assert out["own"] == {"id": "d", "type": "Type", "via": ["b", "c"]}
    assert out["c2"] == {"id": None}
    assert chains == 4


def test_a_cycle_is_an_error_and_leaves_the_store_as_it_was(tmp_path):
    a, b = AAT + "300000001", AAT + "300000002"
    cache = cache_for(tmp_path, judged("m", [[a, {"id": AAT + "300000003"}]]), store(["m"]))
    cache.artifact("m").make()
    cache.artifact("entity_judgments").make()
    before = cache.artifact("entity_judgments").entry
    rec = cache.records["m"]
    rec["judgments"] = [[a, {"id": b}], [b, {"id": a}]]
    cache.artifact("m").make()
    with pytest.raises(ArtifactError, match="a cycle of replacements"):
        cache.artifact("entity_judgments").make()
    assert cache.artifact("entity_judgments").entry == before
    assert read(cache).get(a)["id"] == AAT + "300000003"


@pytest.mark.parametrize("judgment,problem", [
    ({}, "neither id nor type"),
    ({"replaces": "Type"}, "neither id nor type"),
    ({"type": "Language", "replaces": "Nothing"}, "replaces: Nothing is not a Linked Art class"),
    ({"type": "Lnguage"}, "type: Lnguage is not a Linked Art class"),
    ({"id": ""}, "is not a URI or null"),
    ({"id": None, "colour": "blue"}, "unknown keys colour"),
    ({"id": None, "origin": 3}, "origin 3 is not a dict"),
    ("x", "is not a dict"),
])
def test_judgment_problems(judgment, problem):
    assert problem in judgment_problem(judgment)


def test_good_judgments():
    for j in ({"id": None}, {"id": "http://x"}, {"type": "Type"},
              {"id": "http://x", "type": "Group", "replaces": "Person", "origin": {"row": 1}}):
        assert judgment_problem(j) is None


def test_a_bad_judgment_from_a_member_makes_nothing(tmp_path):
    cache = cache_for(tmp_path, judged("m", [[AAT + "1", {"type": "Lnguage"}]]), store(["m"]))
    cache.artifact("m").make()
    with pytest.raises(ArtifactError, match="member m: .*Lnguage is not a Linked Art class"):
        cache.artifact("entity_judgments").make()
    assert cache.artifact("entity_judgments").entry is None


def test_write_store_leaves_out_keys_lmdb_cannot_hold(tmp_path):
    path = str(tmp_path / "s.lmdb")
    written = write_store(path, b"judgments", {"a": {"id": None}, "x" * 600: {"id": None}},
                          {"store": "s"})
    assert written == {"entries": 1, "too long": 1}
    s = JudgmentStore(path)
    assert s.get("a") == {"id": None} and s.meta["too long"] == 1
    # one file, no lock file beside it
    assert sorted(p.name for p in tmp_path.iterdir()) == ["s.lmdb"]


# --- members: checked before, stale after ------------------------------------------------------


def test_a_store_refuses_a_member_never_made(tmp_path):
    cache = cache_for(tmp_path, judged("m", []), judged("n", []), store(["m", "n"]))
    cache.artifact("m").make()
    with pytest.raises(ArtifactError, match="member n: never made; make its members first: "
                                            "lux artifact --type m,n"):
        cache.artifact("entity_judgments").make()


def test_a_member_that_changed_makes_the_store_stale(tmp_path):
    cache = cache_for(tmp_path, judged("m", []), store(["m"]))
    cache.artifact("m").make()
    cache.artifact("entity_judgments").make()
    assert cache.artifact("entity_judgments").stale() is None
    # made again, the same: still current
    cache.artifact("m").make()
    assert cache.artifact("entity_judgments").stale() is None
    cache.records["m"]["judgments"] = [[AAT + "300000001", {"id": None}]]
    cache.artifact("m").make()
    assert cache.artifact("entity_judgments").stale() == \
        ("warning", "m changed since it was compiled")
    cache.artifact("entity_judgments").make()
    assert cache.artifact("entity_judgments").stale() is None


def test_a_member_not_configured_is_an_error(tmp_path):
    cache = cache_for(tmp_path, judged("m", []), store(["m"]))
    cache.artifact("m").make()
    cache.artifact("entity_judgments").make()
    del cache.configs.artifacts["m"]
    assert cache.artifact("entity_judgments").stale() == ("error", "member m is not configured")
    row = {r["name"]: r for r in cache.status()}["entity_judgments"]
    assert row["artifacts"] == ["m"] and row["level"] == "error"


def test_make_order_puts_members_first_and_adds_their_stores(tmp_path):
    cache = cache_for(tmp_path, judged("m", []), judged("n", []), store(["m", "n"]),
                      store(["entity_judgments"], name="z_outer"))
    # a store's members in its own order
    assert cache.make_order(["entity_judgments", "n", "m"]) == ["m", "n", "entity_judgments",
                                                                "z_outer"]
    assert cache.make_order(["m"]) == ["m", "entity_judgments", "z_outer"]
    assert cache.make_order(["n", "z_outer"]) == ["n", "entity_judgments", "z_outer"]


# --- lux artifact --------------------------------------------------------------------------------


def run(*argv):
    return entry.run(["artifact", "--no-ui", *argv])


def test_lux_artifact_makes_a_members_stores_after_it(tmp_path, monkeypatch, caplog):
    root = install(tmp_path, judged("m", [[AAT + "300000001", {"id": None}]]), store(["m"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert run("--type", "m") == 0
    assert "Also making entity_judgments" in caplog.text
    manifest = json.loads((root / "data/files/artifacts/manifest.json").read_text())
    assert set(manifest) == {"m", "entity_judgments"}
    assert JudgmentStore(str(root / "data/indexes/artifacts/entity_judgments.lmdb")).get(
        AAT + "300000001") == {"id": None, "origin": [{"artifact": "m"}]}


def test_lux_artifact_skips_a_store_whose_member_failed(tmp_path, monkeypatch, capsys, caplog):
    root = install(tmp_path, judged("m", [], generatorClass="artifact_fixtures.Lines", rows=1,
                                    fail=True), store(["m"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    assert run("--all") == 1
    assert "not made: m, entity_judgments" in capsys.readouterr().err
    assert "its member m was not made" in caplog.text


def test_a_store_is_made_with_the_old_files_of_a_member_that_failed(tmp_path, monkeypatch, capsys,
                                                                    caplog):
    """BnF unreachable from production kept `pairs` at its old version,
    without the new pairs of every other member."""
    a, b, c = (AAT + f"30000000{n}" for n in (1, 2, 3))
    down = judged("down", [], generatorClass="artifact_fixtures.JudgedDown")
    root = install(tmp_path, down, judged("m", [[b, {"id": None}]]), store(["down", "m"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    old = tmp_path / "down.json"
    old.write_text(json.dumps([[a, {"id": None}]]))
    assert run("--type", "down", "--from-file", str(old)) == run("--type", "m") == 0

    install(tmp_path, down, judged("m", [[c, {"id": None}]]), store(["down", "m"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    assert run("--stale") == 1                      # down's failure is still one
    assert "not made: down" in capsys.readouterr().err
    assert "artifact entity_judgments: its member down was not made again; using" in caplog.text
    s = JudgmentStore(str(root / "data/indexes/artifacts/entity_judgments.lmdb"))
    assert s.get(a) and s.get(c) and not s.get(b)
    s.close()


# --- stand-ins: published from files when the generator cannot make them -------------------------


def manifest_of(root):
    return json.loads((root / "data/files/artifacts/manifest.json").read_text())


def test_a_stand_in_is_published_compiled_and_replaced_when_the_generator_works(
        tmp_path, monkeypatch, caplog):
    a, b = AAT + "300000001", AAT + "300000002"
    root = install(tmp_path, judged("getty", [], generatorClass="artifact_fixtures.JudgedDown"),
                   judged("langs", [[b, {"type": "Language", "replaces": "Type"}]]),
                   store(["getty", "langs"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    old = tmp_path / "old" / "getty.json"
    old.parent.mkdir()
    old.write_text(json.dumps([[a, {"id": None}]]))
    assert run("--type", "getty") == 1                       # the service is down

    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert run("--type", "getty", "--from-file", str(old)) == 0
    # the store waits for its other member rather than failing
    assert "entity_judgments not made yet: langs" in caplog.text.replace("member ", "")
    entry = manifest_of(root)["getty"]
    assert entry["stand_in"] is True and entry["files"][0]["rows"] == 1
    given = entry["from"]["files"]["getty.json"]
    assert given["path"] == str(old) and given["md5"] == entry["files"][0]["md5"]
    assert given["modified"][:4].isdigit()
    assert old.exists()                                       # copied, not moved

    assert run("--type", "langs") == 0                        # ... and makes the store
    s = JudgmentStore(str(root / "data/indexes/artifacts/entity_judgments.lmdb"))
    assert s.get(a) == {"id": None, "origin": [{"artifact": "getty"}]}
    s.close()
    cache = make_configs(tmp_path, sources=SOURCES).artifacts_cache
    level, why = cache.artifact("getty").stale()
    assert level == "warning" and why.startswith(f"a stand-in, published from {old} (changed ")
    assert cache.artifact("entity_judgments").stale() is None

    # --stale tries the generator again; still down, the stand-in stays
    assert run("--stale") == 1
    assert manifest_of(root)["getty"] == entry

    # the service is back: made by its generator, no longer a stand-in
    (root / "config_cache" / "getty.json").write_text(json.dumps(
        judged("getty", [[a, {"id": b}]])))
    runtime.reset_configs()
    assert run("--stale") == 0
    made = manifest_of(root)["getty"]
    assert "stand_in" not in made and "from" not in made
    s = JudgmentStore(str(root / "data/indexes/artifacts/entity_judgments.lmdb"))
    assert s.get(a)["id"] == b
    s.close()


def test_what_a_stand_in_refuses(tmp_path, monkeypatch, capsys):
    root = install(tmp_path, judged("one", []),
                   dict(judged("two", []), files=["two.json", "also.json"]), store(["one"]))
    use_installation(monkeypatch, root, sources=SOURCES)
    f = tmp_path / "f.json"
    f.write_text(json.dumps([[AAT + "300000001", {"id": None}]] * 0))
    cache = make_configs(tmp_path, sources=SOURCES).artifacts_cache
    with pytest.raises(ArtifactError, match="is a store, compiled from one"):
        cache.artifact("entity_judgments").stand_in({"entity_judgments.lmdb": str(f)})
    with pytest.raises(ArtifactError, match="give a file for each"):
        cache.artifact("two").stand_in({"two.json": str(f)})
    with pytest.raises(ArtifactError, match="is not a file"):
        cache.artifact("one").stand_in({"one.json": str(tmp_path / "nothing.json")})

    assert run("--from-file", str(f)) == 1
    assert "--from-file needs --type naming the one artifact" in capsys.readouterr().err
    assert run("--type", "one,two", "--from-file", str(f)) == 1
    capsys.readouterr()
    assert run("--type", "two", "--from-file", str(f)) == 1
    assert "say which" in capsys.readouterr().err
    assert run("--type", "two", "--from-file", f"nope.json={f}") == 1
    assert "has no file nope.json" in capsys.readouterr().err
    assert run("--type", "two", "--from-file", f"two.json={f}", "--from-file", f"also.json={f}") == 0
    assert manifest_of(root)["two"]["stand_in"] is True

    # the shrink check as for a made artifact
    big = tmp_path / "big.json"
    big.write_text(json.dumps([[AAT + f"30000000{n}", {"id": None}] for n in range(4)]))
    assert run("--type", "one", "--from-file", str(big)) == 0
    assert run("--type", "one", "--from-file", str(f)) == 1
    assert "down from 4" in capsys.readouterr().err
    assert run("--type", "one", "--from-file", str(f), "--force") == 0


# --- the record checks -------------------------------------------------------------------------


def store_problems(tmp_path, key, data, *others):
    install(tmp_path, *others)
    return ArtifactCheck(key, data, make_configs(tmp_path, sources=SOURCES)).own_problems()


def test_a_good_store_record_has_no_problems(tmp_path):
    assert store_problems(tmp_path, "entity_judgments", store(["m"]), judged("m", [])) == []


def test_store_record_problems(tmp_path):
    lines = {"name": "lines", "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
             "files": ["lines.txt"], "rows": 1}
    rec = store(["m", "m", "lines", "nothing", "entity_judgments"])
    assert store_problems(tmp_path, "entity_judgments", rec, judged("m", []), lines) == [
        "artifacts: m listed more than once",
        "artifacts: a store cannot be compiled from itself",
        "artifacts: lines's generator Lines gives no judgments: it is not a member "
        "EntityJudgments can read",
        "artifacts: nothing is not an artifact of this configuration",
    ]


def test_a_cycle_of_stores_is_a_problem(tmp_path):
    outer = store(["entity_judgments"], name="outer")
    found = store_problems(tmp_path, "entity_judgments", store(["outer"]), outer)
    assert "artifacts: outer is compiled from entity_judgments: a cycle" in found


def test_artifacts_on_a_generator_that_compiles_nothing(tmp_path):
    rec = judged("m", [[AAT + "1", {"id": None}]], artifacts=["x"])
    assert store_problems(tmp_path, "m", rec) == [
        "artifacts: Judged is not a compiled store, so its members are not read"]


def test_a_store_without_members(tmp_path):
    rec = store([])
    del rec["artifacts"]
    assert store_problems(tmp_path, "entity_judgments", rec) == [
        "artifacts is required by EntityJudgments"]


# --- canonical URIs from a configuration that is not instantiated ------------------------------


def test_identifiers_are_fixed_by_the_mapper_class_without_building_it(tmp_path, caplog):
    cfgs = make_configs(tmp_path, sources=SOURCES)
    with caplog.at_level(logging.DEBUG, logger="lux_pipeline"):
        assert cfgs.canonicalize(ULAN + "500115493-agent") == ULAN + "500115493"
        assert cfgs.canonicalize("https://vocab.getty.edu/page/aat/300140808") == AAT + "300140808"
    assert "no mapper" not in caplog.text
    assert "mapper" not in cfgs.external["ulan"]
