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

from lux_pipeline import config_store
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
    monkeypatch.setattr(artifact_cache, "_warned", set())
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield state
    LOGGER.handlers[:], LOGGER.level = saved


def install(tmp_path, *records):
    root = make_installation(tmp_path, sources=("ils", "lcnaf", "aat"))
    for rec in records or (record(),):
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return make_configs(root)


def link(other, relation="sameAs"):
    return {"relation": relation, "other": other}


def held(cache, name="ai_links"):
    """``{subject: [chai id, ...]}`` of the made file."""
    store = AiStore(cache.path(name))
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

    entry = cache.make("ai_links")

    got = held(cache)
    assert got == {a: [first, second], b: [third, chai.rows[5]["id"]]}
    store = AiStore(cache.path("ai_links"))
    assert store.get(a)[0] == {"id": first, "value": link(NAF + "n2")}
    assert store.subject_of(third) == b
    assert store.get(ILS + "nothing") == []
    meta = store.meta()
    store.close()
    assert meta["clock"] == at(20).isoformat()
    assert meta["basis"] == {"task": "links", "versions": [1], "valueSchema": SCHEMA}
    assert meta["values"] == 4
    made = entry["from"]
    assert made["pull"] == "full" and made["why_full"] == "never made"
    assert (made["subjects"], made["values"], made["left_out"]) == (2, 4, {})
    assert made["chai"] == "LUX_CHAI_DSN" and made["clock"] == at(20).isoformat()
    assert entry["files"][0]["rows"] == 2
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

    entry = cache.make("ai_links")

    assert held(cache) == {ILS + "a": [good]}
    assert entry["from"]["left_out"] == {reason: 1}
    assert entry["left_out"] == [{"origin": f"chai result {bad}",
                                  "problem": entry["left_out"][0]["problem"]}]
    assert entry["left_out"][0]["problem"].startswith(f"{reason}: ")
    level, why = cache.stale("ai_links")
    assert level == "warning" and "1 left out" in why


def test_without_a_value_schema_any_value_is_kept(tmp_path, chai):
    chai.add(ILS + "a", "a sentence", 1)
    cache = ArtifactCache(install(tmp_path, record(valueSchema=None)))
    cache.make("ai_links")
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
    cache.make("ai_links")
    assert cache.stale("ai_links") is None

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
    level, why = cache.stale("ai_links")
    assert (level, why) == ("warning", "chai has results of task links since its last pull")

    entry = cache.make("ai_links")

    assert held(cache) == {a: [keep, correction], c: [elsewhere, new]}
    made = entry["from"]
    assert made["pull"] == "update" and made["why_full"] is None
    assert made["since"] == (at(10) - ai.OVERLAP).isoformat()
    assert (made["added"], made["dropped"], made["values"], made["subjects"]) == (3, 4, 4, 2)
    assert made["left_out"] == {"version": 1}
    assert entry["left_out"][0]["origin"] == f"chai result {bad}"
    store = AiStore(cache.path("ai_links"))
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
    cache.make("ai_links")
    late = chai.add(a, link(NAF + "n4"), 8)                # committed after the pull, made before
    chai.clock = at(20)

    entry = cache.make("ai_links")                         # re-reads from 9 minutes before 0:10
    again = cache.make("ai_links")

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
    assert cache.make("ai_links")["from"]["pull"] == "full"
    assert cache.make("ai_links")["from"]["pull"] == "update"
    assert cache.make("ai_links", params={"full": True})["from"]["why_full"] == "asked for (--full)"

    cfgs.artifacts["ai_links"]["versions"] = [1, 2]
    entry = cache.make("ai_links")

    assert entry["from"]["why_full"] == "its task, versions or valueSchema changed"
    assert len(held(cache)[ILS + "a"]) == 2


def test_a_value_emptied_subject_loses_its_key(tmp_path, chai):
    only = chai.add(ILS + "a", link(NAF + "n1"), 1)
    chai.clock = at(10)
    cache = ArtifactCache(install(tmp_path))
    cache.make("ai_links")
    chai.reject(only, 100)
    chai.clock = at(110)

    entry = cache.make("ai_links", force=True)             # one row to none: past maxShrink

    assert held(cache) == {}
    assert entry["from"]["subjects"] == 0


# --- chai unreachable, the setting, the record ---------------------------------------------------

def test_with_no_connection_string_making_it_is_blocked_and_staleness_says_nothing(tmp_path, chai,
                                                                                  monkeypatch):
    # the Config reads the machine setting when it is built
    monkeypatch.delenv("LUX_CHAI_DSN")
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache = ArtifactCache(install(tmp_path))
    cache.make("ai_links")                                 # the stub needs no setting

    gen = cache.generator_class("ai_links")(cache.record("ai_links"), cache.configs)
    assert gen.blocker_steps() == [("LUX_CHAI_DSN is not set",
                                    "put chai's connection string in the .env as LUX_CHAI_DSN")]
    assert gen.changed(cache.entry("ai_links")) is None
    assert "LUX_CHAI_DSN is not set" in "; ".join(cache.cannot_make("ai_links"))


def test_the_record_names_the_setting_and_a_machine_setting_is_read(tmp_path, chai, monkeypatch):
    cfgs = install(tmp_path, record(chai="LUX_CHAI_OTHER"))
    gen = ArtifactCache(cfgs).generator_class("ai_links")(cfgs.artifacts["ai_links"], cfgs)
    assert gen.dsn() is None
    monkeypatch.setenv("LUX_CHAI_OTHER", " host=other ")
    assert gen.dsn() == "host=other"
    monkeypatch.delenv("LUX_CHAI_DSN")
    plain = AiResults(record(), SimpleNamespace(chai_dsn="host=machine"))
    assert plain.dsn() == "host=machine"


def test_changed_says_nothing_when_chai_cannot_be_asked(tmp_path, chai, monkeypatch):
    cache = ArtifactCache(install(tmp_path))
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache.make("ai_links")

    def down(self, connect_timeout=30):
        raise OSError("connection refused")

    monkeypatch.setattr(AiResults, "open_chai", down)
    assert cache.stale("ai_links") is None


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
    assert config_store.artifact_problems("ai_links", cfgs.artifacts["ai_links"], cfgs) == []
    rec = record()
    del rec["task"]
    assert "task is required by AiResults" in config_store.artifact_problems("ai_links", rec, cfgs)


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
    cache.make("ai_links")
    gen = cache.generator("ai_links")
    files = {"ai_links.lmdb": cache.path("ai_links")}

    assert list(gen.pairs(files)) == [("equivs", a, NAF + "n1", {"artifact": "ai_links", "id": yes})]
    assert list(gen.judgments(files)) == []


def test_without_a_processor_nothing_is_given(tmp_path, chai):
    chai.add(ILS + "a", link(NAF + "n1"), 1)
    cache = ArtifactCache(install(tmp_path))
    cache.make("ai_links")
    files = {"ai_links.lmdb": cache.path("ai_links")}
    assert list(cache.generator("ai_links").pairs(files)) == []


# --- lux show ------------------------------------------------------------------------------------

def test_values_for_and_lux_shows_lines(tmp_path, chai):
    a = ILS + "a"
    first = chai.add(a, link(NAF + "n1"), 1)
    cfgs = install(tmp_path)
    assert ai.ai_artifacts(cfgs) == {"ai_links": cfgs.artifacts["ai_links"]}
    assert ai.values_for(cfgs, [a]) == []                  # not made yet
    ArtifactCache(cfgs).make("ai_links")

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
