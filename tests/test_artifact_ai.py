"""AI results as artifacts (docs/ai-artifacts.md; `lux_pipeline/artifacts/ai.py`):
`AiResults` pulling a task's current values from chai's ``lux_results``
view into one LMDB file, the contract's checks, updates (corrections,
retractions, rejections), staleness, the record checks, ``lux artifact
--full``, processors, and ``lux show``. On the W00 installation; chai is a
stub of `ChaiSource` (no database)."""

import datetime
import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts import ai
from lux_pipeline.artifacts import cache as artifact_cache
from lux_pipeline.artifacts.ai import AiResults, AiStore
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.cache import ArtifactCache
from lux_pipeline.cli import show
from lux_pipeline.cli.artifact import CommandHandler as ArtifactHandler
from webui_fixtures import make_configs, make_installation

LOGGER = logging.getLogger("lux_pipeline")
ILS = "https://linked-art.library.yale.edu/node/"
NAF = "http://id.loc.gov/authorities/names/"
T0 = datetime.datetime(2026, 12, 1, 12, 0, tzinfo=datetime.timezone.utc)
SCHEMA = {"type": "object", "required": ["relation", "other"],
          "properties": {"relation": {"enum": ["sameAs", "differentFrom"]},
                         "other": {"type": "string"}}}


def at(minutes):
    return T0 + datetime.timedelta(minutes=minutes)


class Chai:
    """chai's results and annotations, and its clock: what `StubSource`
    answers from. `add` a row, `reject` one."""

    def __init__(self):
        self.rows = []
        self.annotations = []
        self.clock = at(0)
        self.n = 0

    def add(self, subject, value, minutes, version=1, previous=None, ok=True, task="links"):
        self.n += 1
        row = {"id": f"00000000-0000-0000-0000-{self.n:012d}", "subject": subject,
               "task": task, "version": version, "value": value, "was_successful": ok,
               "previous_id": previous, "created": at(minutes)}
        self.rows.append(row)
        return row["id"]

    def reject(self, chai_id, minutes):
        self.annotations.append({"target": chai_id, "flag": "rejected", "at": at(minutes)})

    def view(self, task):
        """The ``lux_results`` view's rows of `task` (C1)."""
        out = []
        for r in self.rows:
            if r["task"] != task:
                continue
            rejections = [a["at"] for a in self.annotations
                          if a["target"] == r["id"] and a["flag"] == "rejected"]
            out.append({**r, "rejected_at": max(rejections) if rejections else None,
                        "superseded": any(c["previous_id"] == r["id"] for c in self.rows)})
        return out


class StubSource:
    """`ChaiSource` over a `Chai`."""

    def __init__(self, chai, task):
        self.chai = chai
        self.task = task
        self.clock = None

    def __enter__(self):
        self.clock = self.chai.clock
        return self

    def __exit__(self, *exc):
        return False

    def current(self):
        rows = [r for r in self.chai.view(self.task)
                if r["was_successful"] and not r["superseded"] and r["rejected_at"] is None]
        rows.sort(key=lambda r: (r["subject"].encode("utf-8"), r["created"], r["id"]))
        return iter(rows)

    def changes(self, since):
        rows = [r for r in self.chai.view(self.task) if r["created"] > since]
        return iter(sorted(rows, key=lambda r: (r["created"], r["id"])))

    def rejected(self, since):
        return [r["id"] for r in self.chai.view(self.task)
                if r["rejected_at"] is not None and r["rejected_at"] > since]

    def newer(self, since):
        return any(r["created"] > since or (r["rejected_at"] or since) > since
                   for r in self.chai.view(self.task))


def record(name="ai_links", **extra):
    return {"name": name, "type": "artifact", "generatorClass": "lux_pipeline.artifacts.ai.AiResults",
            "task": "links", "versions": [1], "files": [f"{name}.lmdb"], "valueSchema": SCHEMA,
            **extra}


@pytest.fixture
def chai(monkeypatch):
    state = Chai()
    monkeypatch.setenv("LUX_CHAI_DSN", "host=nowhere dbname=chai")
    monkeypatch.setattr(AiResults, "open_chai",
                        lambda self, connect_timeout=30: StubSource(state, self.task))
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield state
    LOGGER.handlers[:], LOGGER.level = saved


def install(tmp_path, *records, extra=None):
    root = make_installation(tmp_path, sources=("ils", "lcnaf", "aat"), extra=extra)
    for rec in records or (record(),):
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return make_configs(root)


def link(other, relation="sameAs"):
    return {"relation": relation, "other": other}


def held(cache, name="ai_links"):
    """``{subject: [chai id, ...]}`` of the made file."""
    store = AiStore(cache.artifact(name).path())
    try:
        return {s: [v["id"] for v in vals] for s, vals in store.items()}
    finally:
        store.close()


# --- the full pull ------------------------------------------------------------------------------

def test_a_full_pull_keeps_each_subjects_current_values_in_the_order_chai_made_them(tmp_path, chai):
    a, b = ILS + "a1", NAF + "n1"
    first = chai.add(a, link(NAF + "n2"), 1)
    second = chai.add(a, link(NAF + "n3"), 2)
    third = chai.add(b, link(ILS + "z9"), 3)
    chai.add(b, None, 4, ok=False)                         # an error row
    replaced = chai.add(b, link(ILS + "x"), 5)
    chai.add(b, link(ILS + "x", "differentFrom"), 6, previous=replaced)
    rejected = chai.add(a, link(NAF + "n4"), 7)
    chai.reject(rejected, 8)
    retracted = chai.add(a, link(NAF + "n5"), 9)
    chai.add(a, None, 10, previous=retracted)              # a retraction
    chai.add(a, link(NAF + "zz"), 11, task="other")        # another task
    chai.clock = at(20)
    cfgs = install(tmp_path)
    cache = ArtifactCache(cfgs)

    entry = cache.artifact("ai_links").make()

    got = held(cache)
    assert got == {a: [first, second], b: [third, chai.rows[5]["id"]]}
    store = AiStore(cache.artifact("ai_links").path())
    assert store.get(a)[0] == {"id": first, "value": link(NAF + "n2")}
    assert store.subject_of(third) == b
    assert store.get(ILS + "nothing") == []
    meta = store.meta
    store.close()
    assert meta["clock"] == at(20).isoformat()
    assert meta["basis"] == {"task": "links", "versions": [1], "valueSchema": SCHEMA}
    assert meta["values"] == 4
    made = entry["from"]
    assert made["pull"] == "full" and made["why_full"] == "never made"
    assert (made["subjects"], made["values"], made["left_out"]) == (2, 4, {})
    assert made["chai"] == "LUX_CHAI_DSN" and made["clock"] == at(20).isoformat()
    assert entry["files"][0]["rows"] == 4         # its values, not its subjects
    assert "left_out" not in entry


@pytest.mark.parametrize("subject, version, value, reason", [
    ("https://lux.collections.yale.edu/data/person/1", 1, link(NAF + "n1"), "subject_is_yuid"),
    ("https://manifests.collections.yale.edu/yuag/obj/1", 1, link(NAF + "n1"),
     "subject_not_a_record"),
    ("urn:x:1", 1, link(NAF + "n1"), "subject_not_a_record"),
    ("https://id.loc.gov/authorities/names/n1", 1, link(ILS + "a"), "subject_not_canonical"),
    (NAF + "n1", 2, link(ILS + "a"), "version"),
    (NAF + "n1", 1, None, "empty"),
    (NAF + "n1", 1, "relation: sameAs\nother: x", "schema"),
    (NAF + "n1", 1, {"relation": "maybe", "other": ILS + "a"}, "schema"),
])
def test_rows_breaking_the_contract_are_left_out_by_reason(tmp_path, chai, subject, version, value,
                                                         reason):
    good = chai.add(ILS + "a", link(NAF + "n1"), 1)
    bad = chai.add(subject, value, 2, version=version)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path))

    entry = cache.artifact("ai_links").make()

    assert held(cache) == {ILS + "a": [good]}
    assert entry["from"]["left_out"] == {reason: 1}
    assert entry["left_out"] == [{"origin": f"chai result {bad}",
                                  "problem": entry["left_out"][0]["problem"]}]
    assert entry["left_out"][0]["problem"].startswith(f"{reason}: ")
    level, why = cache.artifact("ai_links").stale()
    assert level == "warning" and "1 left out" in why


def test_without_a_value_schema_any_value_is_kept(tmp_path, chai):
    chai.add(ILS + "a", "a sentence", 1)
    cache = ArtifactCache(install(tmp_path, record(valueSchema=None)))
    cache.artifact("ai_links").make()
    assert len(held(cache)[ILS + "a"]) == 1


# --- updates -------------------------------------------------------------------------------------

def test_an_update_applies_corrections_retractions_and_rejections(tmp_path, chai):
    a, b, c = ILS + "a", NAF + "n1", ILS + "c"
    keep = chai.add(a, link(NAF + "n2"), 1)
    corrected = chai.add(a, link(NAF + "n3"), 2)
    retracted = chai.add(a, link(NAF + "n4"), 3)
    rejected = chai.add(b, link(ILS + "x"), 4)
    moved = chai.add(b, link(ILS + "y"), 5)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path))
    cache.artifact("ai_links").make()
    assert cache.artifact("ai_links").stale() is None

    # after the pull: a correction, a correction moving to another subject,
    # a retraction, a rejection, a new answer, an error row, a bad row
    correction = chai.add(a, link(NAF + "n3", "differentFrom"), 100, previous=corrected)
    elsewhere = chai.add(c, link(ILS + "y"), 101, previous=moved)
    chai.add(a, None, 102, previous=retracted)
    chai.reject(rejected, 103)
    new = chai.add(c, link(NAF + "n9"), 104)
    chai.add(a, None, 105, ok=False)
    bad = chai.add(a, link(NAF + "n5"), 106, version=7)
    chai.clock = at(110)
    level, why = cache.artifact("ai_links").stale()
    assert (level, why) == ("warning", "chai has results of task links since its last pull")

    entry = cache.artifact("ai_links").make()

    assert held(cache) == {a: [keep, correction], c: [elsewhere, new]}
    made = entry["from"]
    assert made["pull"] == "update" and made["why_full"] is None
    assert made["since"] == (at(10) - ai.OVERLAP).isoformat()
    assert (made["added"], made["dropped"], made["values"], made["subjects"]) == (3, 4, 4, 2)
    assert made["left_out"] == {"version": 1}
    assert entry["left_out"][0]["origin"] == f"chai result {bad}"
    store = AiStore(cache.artifact("ai_links").path())
    assert store.subject_of(moved) is None and store.subject_of(elsewhere) == c
    store.close()


def test_an_update_is_idempotent_over_the_overlap(tmp_path, chai):
    a = ILS + "a"
    first = chai.add(a, link(NAF + "n1"), 1)
    gone = chai.add(a, link(NAF + "n2"), 2)
    chai.reject(gone, 3)                                    # rejected before the pull
    bad = chai.add(a, link(NAF + "n3"), 4, version=9)      # left out by the pull
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path))
    cache.artifact("ai_links").make()
    late = chai.add(a, link(NAF + "n4"), 8)                # committed after the pull, made before
    chai.clock = at(20)

    entry = cache.artifact("ai_links").make()             # re-reads from 9 minutes before 0:10
    again = cache.artifact("ai_links").make()

    assert held(cache) == {a: [first, late]}
    assert (entry["from"]["added"], entry["from"]["dropped"]) == (1, 0)
    assert (again["from"]["added"], again["from"]["dropped"]) == (0, 0)
    # the row left out by the pull is counted once, not again for the overlap
    assert again["from"]["left_out"] == {"version": 1}
    assert [x["origin"] for x in again["left_out"]] == [f"chai result {bad}"]


def test_a_full_pull_again_when_the_basis_changes_or_on_request(tmp_path, chai):
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    chai.add(ILS + "a", link(NAF + "n2"), 2, version=2)
    chai.clock = at(10)
    cfgs = install(tmp_path)
    cache = ArtifactCache(cfgs)
    assert cache.artifact("ai_links").make()["from"]["pull"] == "full"
    assert cache.artifact("ai_links").make()["from"]["pull"] == "update"
    assert cache.artifact("ai_links").make(params={"full": True})["from"]["why_full"] == \
        "asked for (--full)"

    cfgs.artifacts["ai_links"]["versions"] = [1, 2]
    entry = cache.artifact("ai_links").make()

    assert entry["from"]["why_full"] == "its task, versions or valueSchema changed"
    assert len(held(cache)[ILS + "a"]) == 2


def test_a_value_emptied_subject_loses_its_key(tmp_path, chai):
    only = chai.add(ILS + "a", link(NAF + "n1"), 1)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path))
    cache.artifact("ai_links").make()
    chai.reject(only, 100)
    chai.clock = at(110)

    entry = cache.artifact("ai_links").make(force=True)   # one row to none: past maxShrink

    assert held(cache) == {}
    assert entry["from"]["subjects"] == 0


# --- chai unreachable, the setting, the record ---------------------------------------------------

def test_with_no_connection_string_making_it_is_blocked_and_staleness_says_nothing(tmp_path, chai,
                                                                                  monkeypatch):
    # the Config reads the machine setting when it is built
    monkeypatch.delenv("LUX_CHAI_DSN")
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache = ArtifactCache(install(tmp_path))
    cache.artifact("ai_links").make()                                 # the stub needs no setting

    gen = cache.artifact("ai_links").generator_class()(cache.record("ai_links"), cache.configs)
    [(why, do)] = gen.blocker_steps()
    assert why == "LUX_CHAI_DSN is not set"
    assert do.startswith("put chai's connection string in the .env as LUX_CHAI_DSN, or make it "
                         "from a dump") and "lux artifact --type ai_links --read FILE" in do
    assert gen.changed(cache.artifact("ai_links").entry) is None
    assert "LUX_CHAI_DSN is not set" in "; ".join(cache.artifact("ai_links").cannot_make())


def test_the_record_names_the_setting_and_a_machine_setting_is_read(tmp_path, chai, monkeypatch):
    cfgs = install(tmp_path, record(chai="LUX_CHAI_OTHER"))
    cls = ArtifactCache(cfgs).artifact("ai_links").generator_class()
    gen = cls(cfgs.artifacts["ai_links"], cfgs)
    assert gen.dsn() is None
    monkeypatch.setenv("LUX_CHAI_OTHER", " host=other ")
    assert gen.dsn() == "host=other"
    monkeypatch.delenv("LUX_CHAI_DSN")
    plain = AiResults(record(), SimpleNamespace(chai_dsn="host=machine"))
    assert plain.dsn() == "host=machine"


def test_changed_says_nothing_when_chai_cannot_be_asked(tmp_path, chai, monkeypatch):
    cache = ArtifactCache(install(tmp_path))
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache.artifact("ai_links").make()

    def down(self, connect_timeout=30):
        raise OSError("connection refused")

    monkeypatch.setattr(AiResults, "open_chai", down)
    assert cache.artifact("ai_links").stale() is None


def test_the_records_own_checks():
    assert AiResults.record_problems(record()) == []
    problems = AiResults.record_problems(record(task="Links!", versions=["1"], chai="CHAI_DSN",
                                                valueSchema={"type": "nonsense"},
                                                files=["a.json", "b.lmdb"]))
    assert len(problems) == 5
    assert any(p.startswith("task 'Links!'") for p in problems)
    assert any(p.startswith("versions:") for p in problems)
    assert any("only LUX_ variables" in p for p in problems)
    assert any(p.startswith("valueSchema is not a JSON Schema") for p in problems)
    assert "files: one .lmdb file" in problems
    assert AiResults.record_problems(record(versions=[])) == [
        "versions: a list of whole numbers, the value versions it takes"]


def test_lux_config_check_is_clean_for_an_ai_record(tmp_path, chai):
    cfgs = install(tmp_path, record(processorClass="artifact_fixtures.SameAsLinks"))
    assert ArtifactCheck("ai_links", cfgs.artifacts["ai_links"], cfgs).own_problems() == []
    rec = record()
    del rec["task"]
    assert "task is required by AiResults" in ArtifactCheck("ai_links", rec, cfgs).own_problems()


# --- lux artifact --full ------------------------------------------------------------------------

def test_full_needs_ai_artifacts_named_with_type(tmp_path, chai):
    cfgs = install(tmp_path, record(),
                   {"name": "lines", "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
                    "files": ["lines.txt"], "rows": 2})
    cache = ArtifactCache(cfgs)
    args = SimpleNamespace(type="ai_links", full=True)
    assert ArtifactHandler.full_params(cache, args, {}) == {"ai_links": {"full": True}}
    with pytest.raises(ArtifactError, match="not an AI artifact"):
        ArtifactHandler.full_params(cache, SimpleNamespace(type="lines", full=True), {})
    with pytest.raises(ArtifactError, match="--full needs --type"):
        ArtifactHandler.full_params(cache, SimpleNamespace(type=None, full=True), {})


# --- processors ---------------------------------------------------------------------------------

def test_a_processor_gives_a_stores_entries_from_the_values(tmp_path, chai):
    a = ILS + "a"
    yes = chai.add(a, link(NAF + "n1"), 1)
    chai.add(a, link(NAF + "n2", "differentFrom"), 2)
    cfgs = install(tmp_path, record(processorClass="artifact_fixtures.SameAsLinks"))
    cache = ArtifactCache(cfgs)
    cache.artifact("ai_links").make()
    gen = cache.artifact("ai_links").build_generator()
    files = {"ai_links.lmdb": cache.artifact("ai_links").path()}

    assert list(gen.pairs(files)) == [("equivs", a, NAF + "n1", {"artifact": "ai_links", "id": yes})]
    assert list(gen.judgments(files)) == []


def test_without_a_processor_nothing_is_given(tmp_path, chai):
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache = ArtifactCache(install(tmp_path))
    cache.artifact("ai_links").make()
    files = {"ai_links.lmdb": cache.artifact("ai_links").path()}
    assert list(cache.artifact("ai_links").build_generator().pairs(files)) == []


# --- lux show ------------------------------------------------------------------------------------

def test_values_for_and_lux_shows_lines(tmp_path, chai):
    a = ILS + "a"
    first = chai.add(a, link(NAF + "n1"), 1)
    cfgs = install(tmp_path)
    assert ai.ai_artifacts(cfgs) == {"ai_links": cfgs.artifacts["ai_links"]}
    assert ai.values_for(cfgs, [a]) == []                  # not made yet
    ArtifactCache(cfgs).artifact("ai_links").make()

    found = ai.values_for(cfgs, [a, NAF + "n9"])

    assert found == [{"artifact": "ai_links", "uri": a,
                      "values": [{"id": first, "value": link(NAF + "n1")}]}]
    ref = {"kind": "yuid", "text": "x", "uuid": "u"}
    j = {"ref": ref, "notes": [], "ai": found}
    lines = show.summary_lines(j)
    assert any(line.strip().startswith("ai") and "ai_links: 1 for " + a in line for line in lines)
    assert any(first in line and "sameAs" in line for line in lines)
    assert any(line.strip() == "ai           -" for line in show.summary_lines(
        {"ref": ref, "notes": [], "ai": []}))


def test_describe_cuts_a_long_value_short():
    text = ai.describe({"id": "x", "value": {"text": "word " * 100}}, width=40)
    assert text.startswith("x: ") and text.endswith("…") and len(text) == 3 + 40


# --- the links processor (lux_pipeline/artifacts/ai_links.py) --------------------------------------

LINKS = "lux_pipeline.artifacts.ai_links.Links"


def links_record(**extra):
    rec = record(processorClass=LINKS, **extra)
    del rec["valueSchema"]                                  # the processor's own
    return rec


def pairs_record(members):
    return {"name": "pairs", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.pairs.Pairs",
            "files": ["pairs.lmdb"], "artifacts": members}


def test_links_become_pairs_in_the_pairs_store(tmp_path, chai):
    from lux_pipeline.artifacts.stores.pairs import KIND_NAMES, PairsStore
    a = ILS + "a"
    same = chai.add(a, {"relation": "sameAs", "other": NAF + "n1", "label": "x"}, 1)
    diff = chai.add(a, link(ILS + "b", "differentFrom"), 2)
    chai.clock = at(10)
    cfgs = install(tmp_path, links_record(), pairs_record(["ai_links"]))
    cache = ArtifactCache(cfgs)

    cache.artifact("ai_links").make()
    cache.artifact("pairs").make()

    store = PairsStore.opened(cfgs)
    found = {(p["relation"], p["partner"]): p["origin"] for p in store.pairs_of([a])}
    assert found == {(KIND_NAMES["equivs"], NAF + "n1"): [{"artifact": "ai_links", "id": same}],
                     (KIND_NAMES["diffs"], ILS + "b"): [{"artifact": "ai_links", "id": diff}]}
    # a made member changed makes the store stale, as for any member
    chai.add(a, link(NAF + "n7"), 20)
    chai.clock = at(30)
    cache.artifact("ai_links").make()
    level, why = cache.artifact("pairs").stale()
    assert level == "warning" and "ai_links changed" in why


def test_links_check_values_with_their_own_schema(tmp_path, chai):
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    bad = chai.add(ILS + "a", {"relation": "relatedTo", "other": NAF + "n2"}, 2)
    chai.add(ILS + "a", {"relation": "sameAs", "other": "n3"}, 3)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, links_record()))

    entry = cache.artifact("ai_links").make()

    assert entry["from"]["left_out"] == {"schema": 2}
    assert entry["left_out"][0]["origin"] == f"chai result {bad}"
    store = AiStore(cache.artifact("ai_links").path())
    assert store.meta["basis"]["valueSchema"]["required"] == ["relation", "other"]
    store.close()


def test_links_combine_by_confidence_and_once_per_relation_and_record():
    from lux_pipeline.artifacts.ai_links import Links
    proc = Links({"name": "ai_links", "minConfidence": 0.8}, None)
    values = [{"id": "1", "value": {"relation": "sameAs", "other": "u1", "confidence": 0.9}},
              {"id": "2", "value": {"relation": "sameAs", "other": "u2", "confidence": 0.5}},
              {"id": "3", "value": {"relation": "sameAs", "other": "u3"}},
              {"id": "4", "value": {"relation": "sameAs", "other": "u1", "confidence": 0.95}},
              {"id": "5", "value": {"relation": "differentFrom", "other": "u1"}}]
    assert [v["id"] for v in proc.combine("s", values)] == ["1", "3", "5"]
    assert [v["id"] for v in Links({"name": "x"}, None).combine("s", values)] == ["1", "2", "3", "5"]


def test_a_same_as_to_no_canonical_record_is_left_out_where_it_is_pulled(tmp_path, chai):
    a = ILS + "a"
    kept = chai.add(a, link(NAF + "n1"), 1)
    chai.add(a, link("https://id.loc.gov/authorities/names/n2"), 2)        # not canonical
    chai.add(a, link("http://example.org/x"), 3)                           # no source's
    chai.add(a, link("https://lux.collections.yale.edu/data/person/x"), 4)  # LUX's own
    unchecked = chai.add(a, link("http://example.org/y", "differentFrom"), 5)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, links_record()))

    entry = cache.artifact("ai_links").make()

    assert entry["from"]["left_out"] == {"other_not_canonical": 1, "other_not_a_record": 2}
    problems = [r["problem"] for r in entry["left_out"]]
    assert ("other_not_canonical: https://id.loc.gov/authorities/names/n2 is not canonical: "
            "http://id.loc.gov/authorities/names/n2") in problems
    assert held(cache) == {a: [kept, unchecked]}
    # an update leaves one out the same way
    chai.add(a, link(NAF + "n3.html"), 20)
    chai.clock = at(30)
    entry = cache.artifact("ai_links").make()
    assert entry["from"]["left_out"]["other_not_canonical"] == 2 and held(cache) == {a: [kept, unchecked]}


# fragments as pipeline-configs lists them: canonicalize keeps a URI with
# one anywhere in it, though no source is configured for it
EXTERNAL = {"base": {"other_external_matches": ["orcid.org", "viaf.org/viaf/", "isni.org/isni"]}}


@pytest.mark.parametrize("other", ["http://example.org/x?orcid.org", "http://viaf.org/viaf/123",
                                   "https://isni.org/isni/0000000121032683"])
def test_a_same_as_needs_a_configured_source_not_only_a_known_fragment(tmp_path, chai, other):
    a = ILS + "a"
    kept = chai.add(a, link(NAF + "n1"), 1)
    chai.add(a, link(other), 2)
    chai.clock = at(10)
    cfgs = install(tmp_path, links_record(), extra=EXTERNAL)
    assert cfgs.canonicalize(other) == other            # what let it through before
    cache = ArtifactCache(cfgs)

    entry = cache.artifact("ai_links").make()

    assert entry["from"]["left_out"] == {"other_not_a_record": 1}
    assert entry["left_out"][0]["problem"] == (
        f"other_not_a_record: {other} is in no configured source's namespace")
    assert held(cache) == {a: [kept]}


def test_a_value_that_is_not_an_object_is_left_out_under_a_records_own_schema(tmp_path, chai):
    from lux_pipeline.artifacts.ai_links import Links
    assert Links({"name": "ai_links"}, None).value_problem("sameAs") == (
        "schema", "str, not an object")
    chai.add(ILS + "a", NAF + "n1", 1)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, links_record(valueSchema={"type": "string"})))
    assert cache.artifact("ai_links").make()["from"]["left_out"] == {"schema": 1}


@pytest.mark.parametrize("confidence, kept", [(0, True), (0.5, True), (1, True), (75, False),
                                              (-0.1, False)])
def test_a_confidence_is_a_share(tmp_path, chai, confidence, kept):
    chai.add(ILS + "a", {**link(NAF + "n1"), "confidence": confidence}, 1)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, links_record()))
    left_out = cache.artifact("ai_links").make()["from"]["left_out"]
    assert left_out == ({} if kept else {"schema": 1})


def test_max_growth_counts_an_ai_artifacts_pairs_not_its_subjects(tmp_path, chai):
    from lux_pipeline.artifacts import base
    if not hasattr(base, "GrowthError"):
        pytest.skip("maxGrowth comes with #723")
    a, b = ILS + "a", ILS + "b"
    chai.add(a, link(NAF + "n1"), 1)
    chai.add(b, link(NAF + "n2"), 2)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, links_record(maxGrowth=0.5)))
    assert cache.artifact("ai_links").make()["files"][0]["rows"] == 2
    before = held(cache)
    # two more pairs for the same two subjects: 4 rows, up from 2
    chai.add(a, link(NAF + "n3"), 20)
    chai.add(b, link(NAF + "n4"), 21)
    chai.clock = at(30)
    with pytest.raises(base.GrowthError, match="ai_links.lmdb has 4 rows, up from 2"):
        cache.artifact("ai_links").make()
    assert held(cache) == before
    assert cache.artifact("ai_links").make(force=True)["files"][0]["rows"] == 4


def test_canonical_links_give_the_same_pairs_and_the_floor_still_applies(tmp_path, chai):
    a, b = ILS + "a", ILS + "b"
    one = chai.add(a, {**link(NAF + "n1"), "confidence": 0.9}, 1)
    low = chai.add(a, {**link(NAF + "n2"), "confidence": 0.7}, 2)
    unsure = chai.add(b, link(NAF + "n3"), 3)
    diff = chai.add(b, link(ILS + "c", "differentFrom"), 4)
    chai.clock = at(10)
    for floor, want in ((None, [one, low, unsure, diff]), (0.8, [one, unsure, diff])):
        cache = ArtifactCache(install(tmp_path / str(floor), links_record(minConfidence=floor)))
        entry = cache.artifact("ai_links").make()
        assert not entry["from"]["left_out"]
        gen = cache.artifact("ai_links").build_generator()
        pairs = list(gen.pairs({"ai_links.lmdb": cache.artifact("ai_links").path()}))
        assert [p[3]["id"] for p in pairs] == want


def test_links_record_checks(tmp_path, chai):
    from lux_pipeline.artifacts.ai_links import Links
    cfgs = install(tmp_path, links_record(minConfidence=0.7))
    assert ArtifactCheck("ai_links", cfgs.artifacts["ai_links"], cfgs).own_problems() == []
    assert Links.record_problems({"minConfidence": "high"}) == ["minConfidence 'high': a number"]
    # a share: a floor on a 0-100 scale is an error, not a floor nothing reaches
    assert Links.record_problems({"minConfidence": 75}) == ["minConfidence 75: a share, 0 to 1"]
    assert Links.record_problems({"minConfidence": -0.5}) == [
        "minConfidence -0.5: a share, 0 to 1"]
    assert Links.record_problems({"minConfidence": 1}) == []
    assert AiResults.record_problems(links_record(minConfidence=True)) == [
        "minConfidence True: a number"]
    # without a processor naming it, minConfidence is a typo
    rec = record(minConfidence=0.7)
    assert any("minConfidence is not a key" in p
               for p in ArtifactCheck("ai_links", rec, cfgs).own_problems())


# --- made from a dump ---------------------------------------------------------------------------------

def write_dump(path, rows):
    with open(path, "w", encoding="utf-8") as fh:
        for r in rows:
            fh.write(json.dumps(r, default=str) + "\n")
        fh.write("\n")
    return str(path)


def dump_rows():
    a, b = ILS + "a", NAF + "n1"
    return [
        {"id": "r1", "subject": a, "task": "links", "version": 1, "value": link(NAF + "n2"),
         "was_successful": True, "previous_id": None, "created": at(1).isoformat()},
        {"id": "r2", "subject": a, "task": "links", "version": 1, "value": link(NAF + "n3"),
         "was_successful": True, "previous_id": None, "created": at(2).isoformat()},
        {"id": "r3", "subject": a, "task": "links", "version": 1,
         "value": link(NAF + "n3", "differentFrom"), "was_successful": True, "previous_id": "r2",
         "created": at(3).isoformat()},
        {"id": "r4", "subject": b, "task": "links", "version": 1, "value": link(ILS + "z"),
         "was_successful": True, "previous_id": None, "created": at(4).isoformat(),
         "rejected_at": at(5).isoformat()},
        {"id": "r5", "subject": b, "task": "links", "version": 1, "value": None,
         "was_successful": False, "previous_id": None, "created": at(6).isoformat()},
        {"id": "r6", "subject": b, "task": "other", "version": 1, "value": link(ILS + "y"),
         "was_successful": True, "previous_id": None, "created": at(7).isoformat()},
        {"id": "r7", "subject": b, "task": "links", "version": 1, "value": link(ILS + "y"),
         "was_successful": True, "previous_id": None, "created": at(8).isoformat()},
    ]


@pytest.fixture
def no_chai(monkeypatch):
    """chai unreachable and no connection string: only a dump can make it."""
    monkeypatch.delenv("LUX_CHAI_DSN", raising=False)

    def down(self, connect_timeout=30):
        raise AssertionError("chai was asked")

    monkeypatch.setattr(AiResults, "open_chai", down)


def test_made_from_a_dump_with_no_chai(tmp_path, no_chai):
    dump = write_dump(tmp_path / "links.jsonl", dump_rows())
    cfgs = install(tmp_path / "inst", record())
    cache = ArtifactCache(cfgs)
    gen = cache.artifact("ai_links").generator_class()(cfgs.artifacts["ai_links"], cfgs)
    assert gen.blocker_steps()                              # nothing to make it from yet

    entry = cache.artifact("ai_links").make(params={"file": dump})

    assert held(cache) == {ILS + "a": ["r1", "r3"], NAF + "n1": ["r7"]}
    made = entry["from"]
    assert made["why_full"] == "read from a dump (--read)" and made["chai"] is None
    assert made["file"] == dump and made["md5"] == artifact_cache.md5_file(dump)
    assert made["clock"] == at(8).isoformat()
    assert gen.blocker_steps() == []                        # the dump is still there
    assert cache.artifact("ai_links").stale() is None


def test_one_made_from_a_dump_reads_it_again_until_full(tmp_path, no_chai, monkeypatch):
    path = tmp_path / "links.jsonl"
    dump = write_dump(path, dump_rows())
    cache = ArtifactCache(install(tmp_path / "inst", record()))
    cache.artifact("ai_links").make(params={"file": dump})

    again = cache.artifact("ai_links").make()                          # no chai asked
    assert again["from"]["why_full"] == "made from a dump: read again"
    assert held(cache)[NAF + "n1"] == ["r7"]

    write_dump(path, dump_rows()[:2])
    assert cache.artifact("ai_links").stale() == \
        ("warning", f"{dump}, the dump it was made from, changed since")
    path.unlink()
    assert cache.artifact("ai_links").stale() == \
        ("warning", f"{dump}, the dump it was made from, is gone")
    with pytest.raises(ArtifactError, match="which is gone: --read another dump, or --full"):
        cache.artifact("ai_links").make()

    state = Chai()
    state.add(ILS + "q", link(NAF + "n9"), 1)
    state.clock = at(10)
    monkeypatch.setenv("LUX_CHAI_DSN", "host=x")
    monkeypatch.setattr(AiResults, "open_chai",
                        lambda self, connect_timeout=30: StubSource(state, self.task))
    full = cache.artifact("ai_links").make(params={"full": True}, force=True)
    assert full["from"]["why_full"] == "asked for (--full)" and "file" not in full["from"]
    assert list(held(cache)) == [ILS + "q"]
    assert cache.artifact("ai_links").make()["from"]["pull"] == "update"   # from chai from now on


def test_a_bad_dump_line_is_an_error(tmp_path, no_chai):
    path = tmp_path / "links.jsonl"
    path.write_text('{"id": "r1"}\nnot json\n')
    cache = ArtifactCache(install(tmp_path / "inst", record()))
    with pytest.raises(ArtifactError, match="a line is not JSON"):
        cache.artifact("ai_links").make(params={"file": str(path)})


def test_lux_artifact_read_takes_a_dump_for_an_ai_artifact(tmp_path, chai):
    dump = write_dump(tmp_path / "links.jsonl", dump_rows())
    cache = ArtifactCache(install(tmp_path / "inst", record()))
    args = SimpleNamespace(type="ai_links", read=dump)
    assert ArtifactHandler.read_params(cache, args) == {"ai_links": {"file": dump}}


# --- the class_override processor (lux_pipeline/artifacts/ai_classes.py) ------------------------

CLASSES = "lux_pipeline.artifacts.ai_classes.ClassOverride"


def classes_record(**extra):
    rec = record(name="ai_classes", task="class_override", processorClass=CLASSES, **extra)
    del rec["valueSchema"]                                  # the processor's own
    return rec


def judgments_record(members):
    return {"name": "entity_judgments", "type": "artifact",
            "generatorClass": "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments",
            "files": ["entity_judgments.lmdb"], "artifacts": members}


def override(cls, was, **extra):
    return {"class": cls, "was": was, **extra}


def test_class_overrides_retype_records_through_entity_judgments(tmp_path, chai):
    from lux_pipeline.artifacts.stores.entity_judgments import Judging, JudgmentStore
    place = chai.add(NAF + "sh1", override("Place", "Type", confidence=0.94), 1, task="class_override")
    chai.add(NAF + "n2", override("Group", "Person"), 2, task="class_override")
    chai.clock = at(10)
    cfgs = install(tmp_path, classes_record(), judgments_record(["ai_classes"]))
    cache = ArtifactCache(cfgs)

    cache.artifact("ai_classes").make()
    cache.artifact("entity_judgments").make()

    store = JudgmentStore(cache.artifact("entity_judgments").path())
    try:
        found = store.get_many([NAF + "sh1", NAF + "n2"])
    finally:
        store.close()
    assert found[NAF + "sh1"] == {"type": "Place", "replaces": "Type",
                                  "origin": [{"artifact": "ai_classes", "id": place}]}
    assert found[NAF + "n2"]["type"] == "Group"
    # the record is retyped while it is the class the model saw ...
    data = {"id": NAF + "sh1", "type": "Type", "_label": "Ohio"}
    assert Judging(data, {NAF + "sh1": found[NAF + "sh1"]}).apply()["record_class"] == ("Type", "Place")
    assert data["type"] == "Place"
    # ... and left alone once the source has made it something else
    data = {"id": NAF + "sh1", "type": "Group", "_label": "Ohio"}
    assert Judging(data, {NAF + "sh1": found[NAF + "sh1"]}).apply()["record_class"] is None
    assert data["type"] == "Group"


@pytest.mark.parametrize("value", [
    {"class": "Planet", "was": "Type"},                  # not a class LUX keeps records in
    {"class": "Place"},                                  # no was
    {"class": "Place", "was": "Type", "confidence": "high"},
])
def test_class_overrides_check_values_with_their_own_schema(tmp_path, chai, value):
    chai.add(NAF + "sh1", override("Place", "Type"), 1, task="class_override")
    chai.add(NAF + "sh2", value, 2, task="class_override")
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path, classes_record()))

    entry = cache.artifact("ai_classes").make()

    assert entry["from"]["left_out"] == {"schema": 1}
    assert list(held(cache, "ai_classes")) == [NAF + "sh1"]


def test_class_overrides_take_the_newest_confident_value():
    from lux_pipeline.artifacts.ai_classes import ClassOverride
    proc = ClassOverride({"name": "ai_classes", "minConfidence": 0.8}, None)
    values = [{"id": "1", "value": override("Place", "Type", confidence=0.9)},
              {"id": "2", "value": override("Group", "Type")},
              {"id": "3", "value": override("Person", "Type", confidence=0.5)}]
    assert [v["id"] for v in proc.combine("s", values)] == ["2"]
    assert [v["id"] for v in ClassOverride({"name": "x"}, None).combine("s", values)] == ["3"]
    assert proc.combine("s", values[2:]) == []
    # a value keeping the class it was changes nothing
    assert proc.combine("s", [{"id": "4", "value": override("Type", "Type")}]) == []


def test_class_override_record_checks(tmp_path, chai):
    from lux_pipeline.artifacts.ai_classes import ClassOverride
    cfgs = install(tmp_path, classes_record(minConfidence=0.7))
    assert ArtifactCheck("ai_classes", cfgs.artifacts["ai_classes"], cfgs).own_problems() == []
    assert ClassOverride.record_problems({"minConfidence": "high"}) == [
        "minConfidence 'high': a number"]
    assert ClassOverride.record_problems({"minConfidence": 0.5}) == []


def test_every_record_class_is_a_linked_art_class():
    # a value passing the schema must never be refused by the store's compile
    from lux_pipeline.artifacts.ai_classes import RECORD_CLASSES
    from lux_pipeline.artifacts.stores.base import class_problem
    assert [c for c in RECORD_CLASSES if class_problem(c)] == []
