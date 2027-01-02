"""Wikidata's Yale LUX IDs (lux_pipeline/sources/wikidata/uploader.py): the
plan (`lux upload --type wikidata_ids_plan`), published to S3, and its edits
(`lux upload --type wikidata_ids`). No network and no Postgres: the snapshot
is built from rows, the query service's answers are written as it gives
them, and S3 is a directory.
"""

import datetime
import gzip
import json
import logging
import os
import re
import shutil
from pathlib import Path
from types import SimpleNamespace

import pytest

from lux_pipeline.artifacts.wikidata import BotEdits
from lux_pipeline.config_checks import UploadCheck
from lux_pipeline.process.base import uploader as base_uploader
from lux_pipeline.process.base.uploader import NothingDue
from lux_pipeline.process.network.base import Transfer
from lux_pipeline.process.network.sparql import SparqlClient
from lux_pipeline.process.utils.io import md5_file
from lux_pipeline.sources.wikidata import uploader as wd_uploader
from lux_pipeline.sources.wikidata.uploader import LuxIdPlanner, LuxIdUploader, WikidataItem
from lux_pipeline.storage.idmap.snapshot import IdmapSnapshot
from test_idmap_snapshot import WD, Configs, make_map
from test_uploads import installation, run          # noqa: F401 (a fixture)


def lux(n, slug="person"):
    return f"{slug}/00000000-0000-4000-8000-{n:012d}"


A, B, C, D = (lux(n) for n in range(1, 5))
K = lux(8, "concept")


PLANS = "s3://yale-lux-data/wikidata/prod/"
RECORD = {"name": "wikidata_ids_plan", "type": "upload",
          "dest": "s3://yale-lux-data/wikidata/{machine}/",
          "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdPlanner"}
SEND = {"name": "wikidata_ids", "type": "upload", "dest": "https://www.wikidata.org/",
        "plans": PLANS, "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader"}


def settled(live=(A, B, C, K), linked=(A, B, C, K), remove_unlinked=False, shared=(), **groups):
    item = WikidataItem("Q1")
    for group, values in groups.items():
        for v in values:
            item.add(group, v)
    item.settle(set(live).__contains__, set(linked).__contains__, remove_unlinked,
                set(shared).__contains__)
    assert all(c[0] == "Q1" for c in item.changes)
    return [c[1:] for c in item.changes], item.review


# --- one item ---------------------------------------------------------------

@pytest.mark.parametrize("item, changes, kinds", [
    (dict(on_item={A}, wanted={A}), [], []),
    (dict(wanted={A}), [("add", "", A, "new")], []),
    # D is not a record LUX has
    (dict(on_item={D}, wanted={A}), [("replace", D, A, "dead")], []),
    (dict(on_item={D}), [("remove", D, "", "dead")], []),
    # the bot's own, naming another record
    (dict(on_item={B}, wanted={A}, uploaded={B}), [("replace", B, A, "other_record")], []),
    (dict(on_item={B}, uploaded={B}), [("remove", B, "", "other_record")], []),
    # somebody else's, naming a live record: left alone, and nothing added
    (dict(on_item={B}, wanted={A}), [], ["added_by_hand"]),
    (dict(on_item={B, D}, wanted={A}), [("remove", D, "", "dead")], ["added_by_hand"]),
    (dict(on_item={B}), [], ["added_by_hand"]),
    # taken off since it was uploaded: not put back, whichever record it is now
    (dict(wanted={A}, uploaded={A}), [], ["removed_since_upload"]),
    (dict(wanted={A}, uploaded={B}), [], ["removed_since_upload"]),
    (dict(wanted={A}, deprecated={A}), [], ["deprecated"]),
    # a record of each class: all of them
    (dict(wanted={A, K}), [("add", "", K, "new"), ("add", "", A, "new")], []),
    (dict(on_item={A}, wanted={A, K}, uploaded={A}), [("add", "", K, "new")], []),
    (dict(on_item={A, K}, wanted={A, K}), [], []),
    (dict(on_item={D}, wanted={A, K}), [("replace", D, A, "dead"), ("add", "", K, "new")], []),
    # each class settled by itself
    (dict(on_item={B}, wanted={A, K}), [("add", "", K, "new")], ["added_by_hand"]),
    (dict(wanted={A, K}, uploaded={A}), [("add", "", K, "new")], ["removed_since_upload"]),
    (dict(wanted={A, K}, deprecated={A}), [("add", "", K, "new")], ["deprecated"]),
    # two of one class: a bug in LUX, neither listed; another class is
    (dict(wanted={A, B}), [], ["same_class"]),
    (dict(wanted={A, B, K}), [("add", "", K, "new")], ["same_class"]),
    (dict(on_item={B}, wanted={A, B}, uploaded={B}), [("remove", B, "", "same_class")],
     ["same_class"]),
    (dict(on_item={B}, wanted={A, B}), [], ["added_by_hand", "same_class"]),
    # the right one and others
    (dict(on_item={A, B, D}, wanted={A}, uploaded={B}),
     [("remove", B, "", "other_record"), ("remove", D, "", "dead")], []),
    (dict(on_item={A, B}, wanted={A}), [], ["added_by_hand"]),
    # one statement is replaced, never two made alike
    (dict(on_item={D, lux(5)}, wanted={A}),
     [("replace", D, A, "dead"), ("remove", lux(5), "", "dead")], []),
    # not a LUX id: reported, and no second value put beside it
    (dict(malformed={"person/x"}, wanted={A}), [], ["malformed"]),
])
def test_settle(item, changes, kinds):
    assert settled(**item) == (changes, kinds)


@pytest.mark.parametrize("item, changes, removing", [
    # B is a record with no Wikidata item now, and nothing says it is wrong
    (dict(on_item={B}), [], [("remove", B, "", "unlinked")]),
    (dict(on_item={B}, wanted={K}), [("add", "", K, "new")], [("replace", B, K, "unlinked")]),
    # the item is another person: that says so
    (dict(on_item={B}, wanted={A}), [("replace", B, A, "other_record")], None),
    (dict(on_item={A, B}, wanted={A}), [("remove", B, "", "other_record")], None),
    # its record is gone
    (dict(on_item={D}), [("remove", D, "", "dead")], None),
])
def test_an_id_lux_lost_the_link_for_stays_unless_told(item, changes, removing):
    item["uploaded"] = item["on_item"]
    assert settled(linked=(A, K), **item) == (changes, [])
    assert settled(linked=(A, K), remove_unlinked=True, **item) == (
        changes if removing is None else removing, [])


@pytest.mark.parametrize("item, changes, kinds", [
    (dict(wanted={A}), [], ["shared_record"]),
    # nothing of its class changes: not taken off, nor what is beside it
    (dict(on_item={A}, wanted={A}, uploaded={A}), [], ["shared_record"]),
    (dict(on_item={D}, wanted={A}, uploaded={D}), [], ["shared_record"]),
    (dict(on_item={B}, wanted={A}), [], ["shared_record"]),
    # another class is settled as ever
    (dict(wanted={A, K}), [("add", "", K, "new")], ["shared_record"]),
    (dict(on_item={D, lux(5, "concept")}, wanted={A, K}, uploaded={D}),
     [("replace", lux(5, "concept"), K, "dead")], ["shared_record"]),
])
def test_a_record_other_items_are_in_too_is_held(item, changes, kinds):
    assert settled(shared={A}, **item) == (changes, kinds)


def test_a_held_record_is_held_as_the_class_it_was():
    moved = A.replace("person/", "group/")
    assert settled(on_item={A}, wanted={moved}, uploaded={A}, live={A, moved},
                   shared={moved}) == ([], ["shared_record"])


def test_a_record_that_changed_class_is_replaced():
    moved = A.replace("person/", "group/")
    assert settled(on_item={A}, wanted={moved}, uploaded={A}, live={A, moved}) == (
        [("replace", A, moved, "other_record")], [])


def test_a_merged_items_ids_go_to_the_one_it_is_now():
    old, new = WikidataItem("Q1"), WikidataItem("Q2")
    old.add("wanted", A), old.add("uploaded", B), new.add("uploaded", A)
    new.absorb(old)
    assert (new.wanted, new.uploaded) == ({A}, {A, B})
    assert not old.wanted and not old.uploaded


# --- the machine ------------------------------------------------------------

@pytest.fixture(autouse=True)
def keys(tmp_path, monkeypatch):
    """This test's own ~/.lux, where the signing keys are made: never the
    real one. The directory the keys go in."""
    home = tmp_path / "home"
    home.mkdir()
    monkeypatch.setenv("HOME", str(home))
    return home / ".lux" / "keys"


@pytest.fixture
def cfgs(tmp_path):
    c = Configs(tmp_path)
    c.canonical_idmap = "idmap"
    c.settings_from_env = {"canonical_idmap": "LUX_CANONICAL_IDMAP"}
    c.machine_alias = "prod"
    c.data_dir = str(tmp_path)
    c.log_dir = str(tmp_path / "log")
    c.uploads = {"wikidata_ids_plan": RECORD, "wikidata_ids": SEND}
    return c


def uploader(cfgs, idmap=None, published=(A, B, C), **record):
    """The planner, its idmap `idmap` and `published` in the merged records."""
    cfgs.get_idmap = lambda: idmap
    cfgs.instantiate = lambda *a: {"recordcache": Cache(*published)}
    u = LuxIdPlanner({**RECORD, **record}, cfgs)
    if idmap is not None:
        u.open_stores()
    return u


def sender(cfgs, record=None, **params):
    """The sender of `params` (``remove``, ``limit``)."""
    u = LuxIdUploader({**SEND, **(record or {})}, cfgs)
    u.params = params
    return u


EDITS = "wikidata_lux_id_edits"


def edited(cfgs, *edits):
    """The artifact of the bot's `edits`: ``(item, action, value)``."""
    path = Path(cfgs.data_dir) / "edits.tsv.gz"
    with gzip.open(path, "wt") as fh:
        fh.write("\t".join(BotEdits.COLS) + "\n")
        for n, edit in enumerate(edits):
            fh.write("\t".join((str(n), "2025-06-05T14:08:50Z", *edit)) + "\n")
    cfgs.artifacts = {EDITS: {}}
    cfgs.made = []
    cfgs.artifacts_cache = SimpleNamespace(artifact=lambda name: SimpleNamespace(
        path=lambda: str(path), make=lambda: cfgs.made.append(name)))


def test_only_the_machine_whose_env_says_so(cfgs):
    uploader(cfgs).check_canonical()
    cfgs.settings_from_env = {}              # from the shared system record
    with pytest.raises(RuntimeError, match="not set in this machine's .env"):
        uploader(cfgs).check_canonical()


def test_another_map_is_refused(cfgs):
    cfgs.idmap_name = "idmap_sam"
    with pytest.raises(RuntimeError, match="idmap_sam"):
        uploader(cfgs).check_canonical()


def test_the_setting_is_read_from_the_environment(monkeypatch, tmp_path):
    from webui_fixtures import make_configs
    assert getattr(make_configs(tmp_path / "a"), "canonical_idmap", None) is None
    monkeypatch.setenv("LUX_CANONICAL_IDMAP", "idmap")
    c = make_configs(tmp_path / "b")
    assert c.canonical_idmap == "idmap"
    assert c.settings_from_env["canonical_idmap"] == "LUX_CANONICAL_IDMAP"


# --- a whole plan -----------------------------------------------------------

class Cache:
    def __init__(self, *lux_ids):
        self.keys = {x.rpartition("/")[2] for x in lux_ids}

    def has_multi(self, keys):
        assert all(len(k) == 36 for k in keys)
        return self.keys & set(keys)


GONE = lux(9)
ROWS = [
    ("wikidata:Q1##quaPerson", f"yuid:{A}"),
    ("wikidata:Q2##quaPerson", f"yuid:{A}"),          # two items, one record
    ("aat:500000001##quaPerson", f"yuid:{A}"),
    ("wikidata:Q3##quaPerson", f"yuid:{B}"),
    ("wikidata:Q30##quaPerson", f"yuid:{B}", "__20261220__"),   # not a member now
    ("wikidata:Q4##quaPerson", f"yuid:{C}"),          # merged into Q40
    ("wikidata:Q5##quaPerson", f"yuid:{D}"),          # reconciled, not merged
    ("aat:500000002##quaPerson", f"yuid:{lux(6)}"),
]
RANK = "<http://wikiba.se/ontology#{}Rank>"


def answers(statements, merged=()):
    def tsv(client, query, path, **kw):
        with open(path, "w") as fh:
            if "owl:sameAs" in query:
                fh.write("?from\t?to\n")
                for a, b in merged:
                    fh.write(f"<{WD}{a}>\t<{WD}{b}>\n")
            else:
                fh.write("?item\t?lux\t?rank\n")
                for q, v, *rank in statements:
                    fh.write(f'<{WD}{q}>\t"{v}"\t{RANK.format(*(rank or ["Normal"]))}\n')
        return ["from", "to"] if "owl:sameAs" in query else ["item", "lux", "rank"]
    return tsv


@pytest.fixture
def idmap(cfgs):
    live = make_map(cfgs, ROWS)
    IdmapSnapshot(cfgs, live).build()
    return live


def planned(cfgs, idmap, uploads, **record):
    """The directory of a plan made with `uploads` the bot's edits."""
    edited(cfgs, *((q, "wbcreateclaim-create", v) for q, vals in uploads.items() for v in vals))
    (made,) = uploader(cfgs, idmap, **record).get_uploads()
    assert made["dest"] == f"{PLANS}{made['plan']}/" and made["last"] == ["plan.json"]
    return Path(made["src"])


def rows(path):
    return [tuple(line.split("\t")) for line in path.read_text().splitlines()]


def test_wanted_is_the_published_records_items(cfgs, idmap):
    u = uploader(cfgs, idmap)
    u.read_lux()
    assert {q: i.wanted for q, i in u.items.items()} == {
        "Q1": {A}, "Q2": {A}, "Q3": {B}, "Q4": {C}}


def test_an_id_mistyped_in_a_record_is_put_right_or_left_out(cfgs, caplog):
    live = make_map(cfgs, ROWS + [
        ("wikidata:q7##quaLinguisticObject", f"yuid:{A}"),          # Q7, in lower case
        ("wikidata:q107444961117.2##quaLinguisticObject", f"yuid:{A}"),
        ("wikidata:QQ742308##quaPerson", f"yuid:{B}")])
    IdmapSnapshot(cfgs, live).build()
    u = uploader(cfgs, live)
    u.read_lux()
    assert set(u.items) == {"Q1", "Q2", "Q3", "Q4", "Q7"} and u.items["Q7"].wanted == {A}
    assert "2 Wikidata identifiers" in caplog.text
    assert "QQ742308, q107444961117.2" in caplog.text
    u.settle()


def test_a_stale_snapshot_is_made_again_first(cfgs, idmap, caplog):
    idmap.update_token = "__20270101__"            # an update ran since
    assert IdmapSnapshot(cfgs, idmap).problem()
    u = uploader(cfgs, idmap)
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        u.read_lux()
    assert "making the idmap snapshot first" in caplog.text
    assert IdmapSnapshot(cfgs, idmap).problem() is None and u.items["Q1"].wanted == {A}


def test_a_plan(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(SparqlClient, "tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B), ("Q7", A, "Deprecated")],
        merged=[("Q4", "Q40")]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}, "Q4": {GONE}, "Q30": {B}}, maxChange=0.9)
    # A is Q1's and Q2's record: held, so Q2 is not given it
    assert rows(out / "plan.tsv") == [LuxIdPlanner.PLAN_COLS,
                    ("Q3", "replace", GONE, B, "dead"),
                    ("Q30", "remove", B, "", "other_record"),
                    ("Q40", "replace", GONE, C, "dead")]
    s = json.loads((out / "plan.json").read_text())
    assert s["changes"] == {"remove: other_record": 1, "replace: dead": 2}
    assert s["review"] == {"shared_record": 2}
    assert (s["items_unchanged"], s["items_to_edit"], s["over_limit"]) == (0, 3, False)
    assert (s["machine"], s["idmap"]) == ("prod", "idmap")
    assert s["files"] == {"plan.tsv": {"md5": md5_file(out / "plan.tsv"), "rows": 3,
                                       "bytes": (out / "plan.tsv").stat().st_size}}
    # the query service's answers are gone; the plan is signed
    assert sorted(os.listdir(out)) == ["plan.json", "plan.tsv", "review.tsv", "signature.json"]


@pytest.mark.parametrize("remove", [False, True])
def test_a_plan_counts_the_unlinked(cfgs, idmap, monkeypatch, remove):
    lost = lux(7)                               # a record with no Wikidata item
    monkeypatch.setattr(SparqlClient, "tsv", answers(
        [("Q1", A), ("Q2", A), ("Q3", B), ("Q4", C), ("Q9", lost)]))
    edited(cfgs, ("Q9", "wbcreateclaim-create", lost), ("Q1", "wbcreateclaim-create", A))
    u = uploader(cfgs, idmap, published=(A, B, C, lost))
    u.params = {"remove_unlinked": remove}
    (made,) = u.get_uploads()
    out = Path(made["src"])
    s = json.loads((out / "plan.json").read_text())
    assert (s["unlinked"], s["items_unchanged"], s["review"]) == (1, 2, {"shared_record": 2})
    assert rows(out / "plan.tsv")[1:] == ([("Q9", "remove", lost, "", "unlinked")] if remove
                                          else [])


def test_review_says_where_a_corrected_id_went(cfgs, idmap, monkeypatch):
    # B was uploaded to Q3; a person moved it to Q8
    monkeypatch.setattr(SparqlClient, "tsv", answers([("Q1", A), ("Q2", A), ("Q4", C), ("Q8", B)]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}, "Q3": {B}})
    assert rows(out / "review.tsv") == [LuxIdPlanner.REVIEW_COLS,
                    ("Q1", "shared_record", A, A, "Q2", "Q2"),
                    ("Q2", "shared_record", A, A, "Q1", "Q1"),
                    ("Q3", "removed_since_upload", "", B, "", "Q8"),
                    ("Q8", "added_by_hand", B, "", "Q3", "")]
    assert len(rows(out / "plan.tsv")) == 1


def test_items_merged_on_wikidata_show_two_records_of_one_class(cfgs, idmap, monkeypatch):
    # Q3 (record B) was merged into Q1 (record A): A and B are one person
    monkeypatch.setattr(SparqlClient, "tsv", answers([("Q1", A), ("Q2", A), ("Q4", C)],
                                                   merged=[("Q3", "Q1")]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}}, maxChange=0.5)
    assert rows(out / "review.tsv")[1][:4] == ("Q1", "same_class", A, f"{A} {B}")
    assert ("Q1", "remove", A, "", "same_class") in rows(out / "plan.tsv")


def test_an_answer_cut_short_is_no_plan(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(SparqlClient, "tsv", answers([("Q1", A)]))
    with pytest.raises(RuntimeError, match="incomplete"):
        planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q3": {B}})
    assert not list(Path(cfgs.data_dir).glob("wikidata_ids/plan-*/plan.*"))


def test_uploads_are_what_the_bot_gave_even_if_it_took_it_back(cfgs, idmap):
    edited(cfgs, ("Q1", "wbcreateclaim-create", A), ("Q1", "wbsetclaim-update", B),
           ("Q2", "wbcreateclaim-create", C), ("Q2", "wbremoveclaims-remove", C),
           ("Q3", "wbremoveclaims-remove", A), ("Q4", "wbcreateclaim-create", "nonsense"))
    u = uploader(cfgs, idmap)
    u.read_uploads()
    assert {q: i.uploaded for q, i in u.items.items() if i.uploaded} == {"Q1": {A, B}, "Q2": {C}}
    assert cfgs.made == [EDITS]                 # brought up to date


def test_no_plan_without_the_bots_edits(cfgs, idmap):
    u = uploader(cfgs, idmap)
    cfgs.artifacts = {}                         # disabled, as it is but on production
    cfgs.artifacts_cache = None
    with pytest.raises(RuntimeError, match="has not been made here"):
        u.read_uploads()
    edited(cfgs)
    with pytest.raises(RuntimeError, match="no LUX id the bot added"):
        u.read_uploads()
    # never the whole history by surprise
    cfgs.artifacts_cache = SimpleNamespace(artifact=lambda name: SimpleNamespace(path=lambda: None))
    with pytest.raises(RuntimeError, match="has not been made here"):
        u.read_uploads()


def test_a_lux_id_is_one_of_luxs_slugs_and_a_uuid(cfgs, idmap):
    check = uploader(cfgs, idmap).is_lux_id
    assert check(A) and check(K)
    assert not any(map(check, (A.replace("person", "people"), A[:-1], A + "m", "Nigeria", "",
                               f"https://lux.collections.yale.edu/data/{A}")))


def test_a_malformed_value_is_reported_and_nothing_put_beside_it(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(SparqlClient, "tsv", answers([("Q1", A), ("Q2", A), ("Q3", B + "m"),
                                                     ("Q4", C)]))
    out = planned(cfgs, idmap, {"Q1": {A}})
    assert rows(out / "review.tsv")[3:] == [("Q3", "malformed", B + "m", B, "", "")]
    assert len(rows(out / "plan.tsv")) == 1


def test_it_refuses_elsewhere_before_anything(cfgs):
    cfgs.settings_from_env = {}
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    with pytest.raises(RuntimeError, match="LUX_CANONICAL_IDMAP"):
        LuxIdPlanner(RECORD, cfgs).get_uploads()


def test_a_plan_over_the_limit_is_written_and_refused(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(SparqlClient, "tsv", answers([("Q1", A), ("Q3", GONE)]))
    with pytest.raises(RuntimeError, match="50%"):
        planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}})
    (made,) = Path(cfgs.data_dir).glob("wikidata_ids/plan-*/plan.json")
    assert json.loads(made.read_text())["over_limit"] is True


# --- the records and lux upload --------------------------------------------

def problems_of(record, name, **kw):
    return " ".join(UploadCheck(name, {**record, **kw}).own_problems())


def test_the_planners_record():
    def problems(**kw):
        return problems_of(RECORD, "wikidata_ids_plan", **kw)
    assert problems() == problems(maxChange=0.1) == problems(after="update") == ""
    assert "maxChange" in problems(maxChange=25)
    assert "dest should be s3://bucket/prefix/" in problems(dest="https://www.wikidata.org/")
    for bad in (0, 1.5, True):
        assert "keep should be a whole number" in problems(keep=bad)


def test_the_senders_record():
    def problems(**kw):
        return problems_of(SEND, "wikidata_ids", **kw)
    assert problems() == problems(perMinute=60) == ""
    for bad in (0, 500, 1.5, True, "60"):
        assert "perMinute should be a whole number" in problems(perMinute=bad)
    assert "dest should start https://www.wikidata.org/" in problems(dest="s3://b/x/")
    for bad in ("https://b/x/", "s3://b/x", 3):
        assert "plans should be the s3://bucket/prefix/" in problems(plans=bad)


@pytest.fixture
def machine(installation, monkeypatch, tmp_path):          # noqa: F811
    """An installation with the records beside another upload."""
    from lux_pipeline import runtime
    cfgs = runtime.get_configs(instantiate=False)
    cfgs.uploads["wikidata_ids_plan"] = RECORD
    cfgs.uploads["wikidata_ids"] = SEND
    cfgs.machine_alias = "prod"
    return cfgs


@pytest.fixture
def made(tmp_path, monkeypatch):
    """The planner's work, stood in for: what it asked, sent and finished."""
    seen = {"asked": [], "sent": [], "finished": []}
    plan = tmp_path / "plan-1"
    plan.mkdir()

    def get_uploads(self):
        seen["asked"].append(self.params)
        return [{"src": str(plan), "dest": f"{self.destination()}plan-1/", "plan": "plan-1"}]
    monkeypatch.setattr(LuxIdPlanner, "get_uploads", get_uploads)
    monkeypatch.setattr(LuxIdPlanner, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdPlanner, "process",
                        lambda self, u: seen["sent"].append(u["dest"]) or (1, 1))
    monkeypatch.setattr(LuxIdPlanner, "finish", lambda self, us: seen["finished"].append(us))
    return seen


def test_lux_upload_plans_and_publishes(machine, made):
    assert run("--type", "wikidata_ids_plan") == 0
    assert made["sent"] == [f"{PLANS}plan-1/"] and len(made["finished"]) == 1


def test_remove_unlinked_reaches_the_plan_and_only_it(machine, made, capsys):
    assert run("--type", "wikidata_ids_plan") == 0
    assert run("--type", "wikidata_ids_plan", "--remove-unlinked") == 0
    assert made["asked"] == [{}, {"remove_unlinked": True}]
    for name in ("ml", "wikidata_ids"):
        assert run("--type", name, "--remove-unlinked") != 0
        assert f"does not go with upload {name}" in capsys.readouterr().err
    assert run("--type", "wikidata_ids_plan", "--remove-unlinked", "--list") != 0
    assert run("--type", "wikidata_ids_plan", "--remove") != 0
    assert "does not go with upload wikidata_ids_plan" in capsys.readouterr().err


def test_sending_needs_the_bots_credentials_first(machine, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: pytest.fail("fetched"))
    assert run("--type", "wikidata_ids") != 0
    assert "no Wikidata credentials" in capsys.readouterr().err


def test_remove_and_limit_go_to_the_sender(machine, tmp_path, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr(LuxIdUploader, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: asked.append(self.params) or [])
    monkeypatch.setattr(LuxIdUploader, "uploads_from",
                        lambda self, path: asked.append((path, self.params)) or [])
    run("--type", "wikidata_ids", "--remove", "--limit", "30")
    run("--type", "wikidata_ids", "--file", str(tmp_path), "--limit", "3")
    assert asked == [{"remove": True, "limit": 30}, (str(tmp_path), {"limit": 3})]
    assert run("--type", "wikidata_ids", "--limit", "0") != 0
    assert "at least 1" in capsys.readouterr().err


def test_all_leaves_the_planner_out(machine, made, capsys):
    assert run("--all", "--list") == 0
    out = capsys.readouterr().out
    assert "ml:" in out and "wikidata_ids_plan" not in out and made["asked"] == []


def test_the_planner_refuses_while_a_build_runs(machine, made, monkeypatch):
    from lux_pipeline.progress import Runs
    asked = []
    monkeypatch.setattr(Runs, "refuse_while_building", lambda runs, cmd, force: asked.append(force))
    assert run("--type", "wikidata_ids_plan", "--force") == 0
    assert run("--type", "ml", "--list") == 0
    monkeypatch.setattr(LuxIdUploader, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: [])
    run("--type", "wikidata_ids")
    assert asked == [True]


def test_its_stores_open_with_no_component_built(tmp_path, monkeypatch):
    """`lux upload` reads the configuration and builds nothing."""
    from webui_fixtures import make_configs
    c = make_configs(tmp_path)
    monkeypatch.setattr(c, "get_idmap", lambda: make_map(c))
    u = LuxIdPlanner(RECORD, c)
    u.open_stores()
    assert u.published([A]) == set() and u.is_lux_id(A)


# --- publishing a plan -------------------------------------------------------

class Bucket:
    """S3, as the directory `root`: ``s3://b/k`` is ``root/b/k``."""

    def __init__(self, root):
        self.root = Path(root)
        self.sent = []

    def path(self, url):
        return self.root / url.removeprefix("s3://")

    def upload(self, src, dest, progress, label, last=(), region=None):
        files = sorted((p for p in Path(src).rglob("*") if p.is_file()),
                       key=lambda p: (p.name in last, p.name))
        for p in files:
            to = self.path(dest) / p.relative_to(src)
            to.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy(p, to)
            self.sent.append(p.name)
        return len(files), sum(p.stat().st_size for p in files)

    def write_object(self, url, body, region=None):
        self.path(url).parent.mkdir(parents=True, exist_ok=True)
        self.path(url).write_text(body)

    def read_object(self, url, region=None):
        return self.path(url).read_bytes() if self.path(url).exists() else None

    def download(self, spec, dest, progress, label, overwrite=True):
        shutil.copytree(self.path(spec["source"]), dest, dirs_exist_ok=True)
        return 0, 0


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    b = Bucket(tmp_path / "s3")
    for module in (wd_uploader, base_uploader):
        monkeypatch.setattr(module, "transfer_for", lambda url, cfgs=None: b)
    return b


def a_plan(cfgs, idmap, monkeypatch, **record):
    """A plan of an add (Q2... held: A is shared), a replace, a remove."""
    monkeypatch.setattr(SparqlClient, "tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B)], merged=[("Q4", "Q40")]))
    return planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}, "Q4": {GONE}, "Q30": {B}},
                   maxChange=0.9, **record)


def publish(cfgs, idmap, monkeypatch):
    """A plan made and published as `lux upload` does; its upload."""
    monkeypatch.setattr(SparqlClient, "tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B)], merged=[("Q4", "Q40")]))
    edited(cfgs, *((q, "wbcreateclaim-create", v) for q, v in
                   (("Q1", A), ("Q3", GONE), ("Q4", GONE), ("Q30", B))))
    u = uploader(cfgs, idmap, maxChange=0.9)
    (up,) = u.get_uploads()
    u.process(up)
    u.finish([up])
    return up


def test_a_plan_is_published_then_pointed_at(cfgs, idmap, monkeypatch, bucket):
    up = publish(cfgs, idmap, monkeypatch)
    there = bucket.path(f"{PLANS}{up['plan']}")
    assert sorted(os.listdir(there)) == ["plan.json", "plan.tsv", "review.tsv", "signature.json"]
    assert bucket.sent[-1] == "plan.json"          # last: the plan is whole once it is there
    latest = json.loads(bucket.path(f"{PLANS}latest-plan.json").read_text())
    assert (latest["plan"], latest["url"], latest["rows"]) == (
        up["plan"], f"{PLANS}{up['plan']}/", 3)
    assert (latest["token"], latest["machine"]) == (idmap.update_token, "prod")


def test_only_the_newest_plans_are_kept_here(cfgs):
    top = Path(cfgs.data_dir) / "wikidata_ids"
    for n in range(4):
        (top / f"plan-{n}").mkdir(parents=True)
        (top / f"plan-{n}" / "plan.json").write_text("{}")
    (top / "plan-9").mkdir()                       # being made: no plan.json yet
    assert uploader(cfgs, keep=2).prune() == ["plan-0", "plan-1"]
    assert sorted(os.listdir(top)) == ["plan-2", "plan-3", "plan-9"]


def test_a_plan_made_here_is_published_again_only_whole(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    (up,) = uploader(cfgs, idmap).uploads_from(str(out / "plan.tsv"))
    assert (up["src"], up["dest"], up["rows"]) == (str(out), f"{PLANS}{out.name}/", 3)
    with open(out / "plan.tsv", "a") as fh:
        fh.write("Q9\tremove\tx\t\tdead\n")
    with pytest.raises(RuntimeError, match="cut short or changed"):
        uploader(cfgs, idmap).uploads_from(str(out))
    summary = json.loads((out / "plan.json").read_text())
    del summary["files"]
    (out / "plan.json").write_text(json.dumps(summary))
    with pytest.raises(RuntimeError, match="made before plans were published"):
        uploader(cfgs, idmap).uploads_from(str(out))


# --- sending a plan ----------------------------------------------------------

@pytest.fixture
def elsewhere(cfgs):
    """The small machine the sender runs on: no idmap, not the canonical one."""
    def no_idmap():
        pytest.fail("opened the idmap")
    return lambda: (setattr(cfgs, "get_idmap", no_idmap),
                    setattr(cfgs, "settings_from_env", {}))


def test_the_latest_plan_is_fetched_and_sent(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                             caplog):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        (one,) = sender(cfgs).get_uploads()
    here = Path(cfgs.data_dir) / "wikidata_ids" / "fetched" / up["plan"]
    assert (one["src"], one["dest"], one["plan"]) == (
        str(here / "plan.tsv"), "https://www.wikidata.org/", up["plan"])
    assert one["rows"] == [("Q3", "replace", GONE, B, "dead"), ("Q40", "replace", GONE, C, "dead")]
    assert f"the latest plan is {up['plan']}" in caplog.text


@pytest.mark.parametrize("spoil, refusal", [
    (lambda plan, latest: open(plan / "plan.tsv", "a").write("Q9\tadd\t\tx\tnew\n"),
     "cut short or changed"),
    (lambda plan, latest: latest.write_text(json.dumps(
        {**json.loads(latest.read_text()), "token": "__20270101__"})), "is not the plan"),
    (lambda plan, latest: (plan / "plan.json").write_text(json.dumps(
        {**json.loads((plan / "plan.json").read_text()), "over_limit": True,
         "altered_share": 0.4})), "more than maxChange"),
])
def test_a_published_plan_is_sent_only_whole(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                             spoil, refusal):
    """Unsigned (as before plans were signed), so these checks are what
    refuses it; a signed plan so changed fails its signature first."""
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    bucket.path(f"{PLANS}{up['plan']}/signature.json").unlink()
    spoil(bucket.path(f"{PLANS}{up['plan']}"), bucket.path(f"{PLANS}latest-plan.json"))
    with pytest.raises(RuntimeError, match=refusal):
        sender(cfgs, allow_unsigned=True).get_uploads()
    # a plan refused is not kept
    assert not (Path(cfgs.data_dir) / "wikidata_ids" / "fetched" / up["plan"]).exists()


def test_no_plan_to_send(cfgs, bucket, elsewhere):
    elsewhere()
    with pytest.raises(FileNotFoundError, match="no plan in"):
        sender(cfgs).get_uploads()
    with pytest.raises(ValueError, match="no plans in the record"):
        sender(cfgs, {"plans": None}).get_uploads()


def test_only_the_last_fetched_plans_are_kept(cfgs, idmap, monkeypatch, bucket, elsewhere):
    fetched = Path(cfgs.data_dir) / "wikidata_ids" / "fetched"
    for n in range(3):
        (fetched / f"plan-0{n}").mkdir(parents=True)
        (fetched / f"plan-0{n}" / "plan.json").write_text("{}")
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    sender(cfgs).get_uploads()
    assert sorted(os.listdir(fetched)) == ["plan-02", up["plan"]]


def test_a_newer_plan_stops_the_sending(cfgs, idmap, monkeypatch, bucket, elsewhere, caplog):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    u = sender(cfgs)
    uploads = u.get_uploads()
    latest = bucket.path(f"{PLANS}latest-plan.json")
    latest.write_text(json.dumps({**json.loads(latest.read_text()), "plan": "plan-later"}))
    u.transfer = lambda: pytest.fail("sent")
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        assert [u.process(one) for one in uploads * 2] == [(0, 0), (0, 0)]
    assert caplog.text.count(f"a newer plan than {up['plan']}") == 1


def test_a_plan_all_sent_is_not_sent_again(cfgs, idmap, monkeypatch, bucket, elsewhere):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    state = Path(cfgs.data_dir) / "wikidata_ids" / "sender.json"
    part = sender(cfgs, limit=1)
    part.finish(part.get_uploads())
    assert json.loads(state.read_text())["sent"] is None       # only part of it
    u = sender(cfgs)
    u.finish(u.get_uploads())
    assert json.loads(state.read_text())["plan"] == up["plan"]
    assert json.loads(state.read_text())["sent"]["remove"] is False
    with pytest.raises(NothingDue, match=f"the latest plan, {up['plan']}, was sent"):
        sender(cfgs).get_uploads()
    # its removals were left out: --remove sends it again
    assert sender(cfgs, remove=True).get_uploads()


def test_a_plan_a_newer_one_replaced_is_not_marked_sent(cfgs, idmap, monkeypatch, bucket,
                                                         elsewhere):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    u = sender(cfgs)
    uploads = u.get_uploads()
    latest = bucket.path(f"{PLANS}latest-plan.json")
    latest.write_text(json.dumps({**json.loads(latest.read_text()), "plan": "plan-later"}))
    u.finish(uploads)
    assert not u.sent(up["plan"])


def test_lux_upload_with_nothing_due_succeeds(machine, monkeypatch, caplog):
    def nothing(self):
        raise NothingDue("the latest plan, plan-1, was sent by the run of today")
    monkeypatch.setattr(LuxIdUploader, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdUploader, "get_uploads", nothing)
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        assert run("--type", "wikidata_ids") == 0
    assert "upload wikidata_ids: nothing to send: the latest plan, plan-1" in caplog.text


def sending(cfgs, idmap, latest=None, **params):
    """The sender, on the machine that made the plan (``--file``), the
    latest plan published (`latest`: the pointer) made there too."""
    cfgs.get_idmap = lambda: idmap
    u = sender(cfgs, **params)
    u.latest = lambda: {"plan": "plan-20261225T000000Z", "machine": "prod"} \
        if latest is None else latest
    return u


def test_a_plan_is_sent_without_its_removals_unless_told(cfgs, idmap, monkeypatch, caplog):
    out = a_plan(cfgs, idmap, monkeypatch)
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        (one,) = sending(cfgs, idmap).uploads_from(str(out))
    assert one["rows"] == [("Q3", "replace", GONE, B, "dead"), ("Q40", "replace", GONE, C, "dead")]
    assert (one["src"], one["dest"]) == (str(out / "plan.tsv"), "https://www.wikidata.org/")
    assert one["plan"] is None                      # not published: never superseded
    assert "1 removal(s) left out (--remove makes them)" in caplog.text
    (one,) = sending(cfgs, idmap, remove=True).uploads_from(str(out / "plan.tsv"))
    assert ("Q30", "remove", B, "", "other_record") in one["rows"] and len(one["rows"]) == 3


def test_limit_takes_the_first_edits_whole_items(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    (one,) = sending(cfgs, idmap, remove=True, limit=2).uploads_from(str(out))
    assert [r[0] for r in one["rows"]] == ["Q3", "Q30"]
    rows = [("Q5", "remove", lux(5), "", "dead"), ("Q5", "add", "", K, "new"),
            ("Q6", "add", "", lux(6), "new")]
    u = sending(cfgs, idmap, remove=True, limit=1)
    u.read_plan = lambda plan: {"Q5": rows[:2], "Q6": rows[2:]}
    (one,) = u.uploads_from(str(out))
    assert one["rows"] == rows[:2]              # the first item, whole, however many


def test_an_upload_is_some_items_each_whole(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    monkeypatch.setattr(LuxIdUploader, "ITEMS_PER_UPLOAD", 1)
    uploads = sending(cfgs, idmap, remove=True).uploads_from(str(out))
    assert [u["label"] for u in uploads] == [
        "wikidata_ids/Q3-Q3", "wikidata_ids/Q30-Q30", "wikidata_ids/Q40-Q40"]


@pytest.mark.parametrize("change, refusal", [
    (dict(machine="dev"), "made on 'dev'"),
    (dict(idmap="idmap_sam"), "from idmap 'idmap_sam'"),
    (dict(over_limit=True, altered_share=0.4), "more than maxChange"),
    (dict(token="__20270101__"), "a build has run since"),
])
def test_a_plan_is_sent_only_as_it_was_made(cfgs, idmap, monkeypatch, change, refusal):
    out = a_plan(cfgs, idmap, monkeypatch)
    summary = json.loads((out / "plan.json").read_text())
    (out / "plan.json").write_text(json.dumps({**summary, **change}))
    with pytest.raises(RuntimeError, match=refusal):
        sending(cfgs, idmap).uploads_from(str(out))


def test_only_a_plan_and_only_here(cfgs, idmap, tmp_path):
    with pytest.raises(FileNotFoundError, match="is not a plan"):
        sending(cfgs, idmap).uploads_from(str(tmp_path / "nothing"))
    cfgs.settings_from_env = {}
    with pytest.raises(RuntimeError, match="LUX_CANONICAL_IDMAP"):
        sending(cfgs, idmap).uploads_from(str(tmp_path))


@pytest.mark.parametrize("latest, refusal", [
    ({"plan": "plan-20261225T000000Z", "machine": "dev"},
     "made on 'prod', and the latest plan published in s3://yale-lux-data/wikidata/prod/ on 'dev'"),
    ({}, "no plan has been published to compare with"),
])
def test_a_plan_sent_with_file_is_from_the_machine_whose_plans_are_published(
        cfgs, idmap, monkeypatch, latest, refusal):
    out = a_plan(cfgs, idmap, monkeypatch)
    assert sending(cfgs, idmap).uploads_from(str(out))           # prod's, like the latest
    with pytest.raises(RuntimeError, match=refusal):
        sending(cfgs, idmap, latest=latest).uploads_from(str(out))


def test_a_file_send_needs_plans_to_compare_with(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    cfgs.get_idmap = lambda: idmap
    with pytest.raises(RuntimeError, match="the record needs plans"):
        sender(cfgs, {"plans": None}).uploads_from(str(out))


def test_nothing_left_to_send_is_an_error(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    u = sending(cfgs, idmap)
    u.read_plan = lambda plan: {"Q30": [("Q30", "remove", B, "", "other_record")]}
    with pytest.raises(ValueError, match="nothing in .* to send"):
        u.uploads_from(str(out))


def test_each_worker_has_its_share_of_the_pace_and_a_log(cfgs, idmap, tmp_path):
    sent = []

    class Transfer:
        def upload(self, *args, **kw):
            sent.append(kw)
            return 2, 0
    u = sender(cfgs, {"perMinute": 60})
    u.transfer = lambda: Transfer()
    u.run_prefix = str(tmp_path / "upload-1")
    u.prepare(2, 4)
    rows = [("Q1", "add", "", A, "new")]
    assert u.process({"src": "p", "dest": "d", "label": "l", "rows": rows}) == (2, 0)
    (kw,) = sent
    assert (kw["rows"], kw["prop"], kw["per_minute"]) == (rows, "P13591", 15)
    assert kw["log_path"] == str(tmp_path / "upload-1" / "w2.edits")
    assert kw["kind"](A) == "person" and "#luxplan" in kw["summaries"]["remove"]


def test_what_a_plan_took_off_can_go_back(cfgs, idmap):
    edited(cfgs, ("Q1", "wbcreateclaim-create", A), ("Q1", "wbremoveclaims-remove#luxplan", A),
           ("Q2", "wbcreateclaim-create", B), ("Q2", "wbremoveclaims-remove", B),
           ("Q3", "wbcreateclaim-create", C))
    u = uploader(cfgs, idmap)
    u.read_uploads()
    assert {q: i.uploaded for q, i in u.items.items() if i.uploaded} == {"Q2": {B}, "Q3": {C}}


# --- what the sender trusts: the rows, the pointer, the signature -------------

def test_a_plan_the_planner_made_is_read_whole(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    raw = rows(out / "plan.tsv")[1:]
    items = sender(cfgs).read_plan(str(out / "plan.tsv"))
    assert items == {"Q3": [raw[0]], "Q30": [raw[1]], "Q40": [raw[2]]}


@pytest.mark.parametrize("row, problem", [
    (("Q1", "add", "", A), "4 cells, not 5"),
    (("Q0", "add", "", A, "new"), "'Q0' is not an item"),
    (("P31", "add", "", A, "new"), "'P31' is not an item"),
    (("Q1", "delete", A, "", "dead"), "'delete' is not one of add, replace, remove"),
    (("Q1", "add", "", "x y", "new"), "new 'x y' is not a LUX id"),
    (("Q1", "replace", "x", A, "dead"), "old 'x' is not a LUX id"),
    (("Q1", "add", B, A, "new"), "add has no old"),
    (("Q1", "remove", B, A, "dead"), "remove has no new"),
    (("Q1", "add", "", A.upper(), "new"), "is not a LUX id"),
    (("q1", "add", "", A, "new"), "'q1' is not an item (Q123)"),
])
def test_a_row_the_planner_would_not_write_stops_the_plan(cfgs, tmp_path, row, problem):
    plan = tmp_path / "plan.tsv"
    good = ("Q2", "add", "", B, "new")
    plan.write_text("\n".join("\t".join(r) for r in (LuxIdPlanner.PLAN_COLS, good, row)) + "\n")
    with pytest.raises(ValueError, match=f"line 3: .*{re.escape(problem)}"):
        sender(cfgs).read_plan(str(plan))


@pytest.mark.parametrize("change, refusal", [
    (dict(plan="../x"), "names the plan '../x'"),
    (dict(plan="plan-20261225T000000Z/../../x"), "is not a plan's directory"),
    (dict(url="s3://another-bucket/wikidata/prod/plan-20261225T000000Z/"), "puts the plan at"),
    (dict(url=f"{PLANS}plan-20261224T000000Z/"), "puts the plan at"),
])
def test_a_pointer_outside_plans_is_refused_before_anything_is_copied(cfgs, monkeypatch, change,
                                                                     refusal):
    pointer = {"plan": "plan-20261225T000000Z", "url": f"{PLANS}plan-20261225T000000Z/",
               "token": "__20261225__", **change}
    monkeypatch.setattr(wd_uploader, "transfer_for",
                        lambda url, cfgs=None: pytest.fail(f"a transfer for {url}"))
    u = sender(cfgs)
    u.latest = lambda: pointer
    with pytest.raises(ValueError, match=refusal):
        u.fetch_latest()


def test_a_published_plan_is_signed_with_a_private_key(cfgs, idmap, monkeypatch, bucket, keys,
                                                       caplog):
    with caplog.at_level(logging.WARNING, "lux_pipeline"):
        up = publish(cfgs, idmap, monkeypatch)
    key = keys / "wikidata_ids_plan.key"
    assert oct(key.stat().st_mode & 0o777) == "0o600" and len(key.read_text().strip()) == 64
    assert oct(keys.stat().st_mode & 0o777) == "0o700"
    assert f"made the signing key {key}" in caplog.text
    sig = json.loads(bucket.path(f"{PLANS}{up['plan']}/signature.json").read_text())
    assert (sig["key"], sig["directory"], sig["token"]) == (
        "wikidata_ids_plan", up["plan"], idmap.update_token)
    assert sorted(sig["files"]) == ["plan.json", "plan.tsv", "review.tsv"]
    # a key is never made again over one there
    from lux_pipeline.process.base.uploader import UploadSignature
    before = key.read_text()
    assert UploadSignature("wikidata_ids_plan").make_key() is False
    assert key.read_text() == before


def rewrite_plan(plan, row):
    """`plan` with `row` added, and its plan.json made to match: what one who
    can write to the bucket, and has no key, can do."""
    with open(plan / "plan.tsv", "a") as fh:
        fh.write("\t".join(row) + "\n")
    summary = json.loads((plan / "plan.json").read_text())
    summary["files"]["plan.tsv"].update(md5=md5_file(plan / "plan.tsv"),
                                        bytes=(plan / "plan.tsv").stat().st_size)
    (plan / "plan.json").write_text(json.dumps(summary))


def resign(plan, keys):
    """The signature made again over the plan as it is, with another key."""
    from lux_pipeline.process.base.uploader import UploadSignature
    sig = json.loads((plan / "signature.json").read_text())
    files = UploadSignature.digests(plan)
    sig.update(files=files, hmac=UploadSignature(sig["key"]).mac(
        b"\1" * 32, sig["directory"], sig["token"], files))
    (plan / "signature.json").write_text(json.dumps(sig))


def retoken(plan, latest):
    """The plan and its pointer given another token, consistently."""
    for path in (plan / "plan.json", latest):
        path.write_text(json.dumps({**json.loads(path.read_text()), "token": "__20270101__"}))


@pytest.mark.parametrize("spoil, refusal", [
    (lambda plan, latest, keys: rewrite_plan(plan, ("Q9", "add", "", D, "new")),
     "plan.json is not the file that was signed"),
    (lambda plan, latest, keys: (rewrite_plan(plan, ("Q9", "add", "", D, "new")),
                                 resign(plan, keys)), "the signature is wrong"),
    (lambda plan, latest, keys: retoken(plan, latest), "signed for token '__"),
    (lambda plan, latest, keys: (plan / "signature.json").unlink(), "is not signed"),
    (lambda plan, latest, keys: (plan / "signature.json").write_text("[]"), "not a signature"),
    (lambda plan, latest, keys: (keys / "wikidata_ids_plan.key").unlink(), "no signing key"),
    (lambda plan, latest, keys: (keys / "wikidata_ids_plan.key").write_text("ab" * 32),
     "the signature is wrong"),
    (lambda plan, latest, keys: (keys / "wikidata_ids_plan.key").chmod(0o644),
     "can be read by others"),
])
def test_a_plan_is_sent_only_as_its_key_signed_it(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                                  keys, spoil, refusal):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    spoil(bucket.path(f"{PLANS}{up['plan']}"), bucket.path(f"{PLANS}latest-plan.json"), keys)
    with pytest.raises(RuntimeError, match=refusal):
        sender(cfgs).get_uploads()


def test_an_unsigned_plan_is_sent_only_when_told(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                                 caplog):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    bucket.path(f"{PLANS}{up['plan']}/signature.json").unlink()
    with pytest.raises(RuntimeError, match="--allow-unsigned takes it anyway"):
        sender(cfgs).get_uploads()
    with caplog.at_level(logging.WARNING, "lux_pipeline"):
        assert sender(cfgs, allow_unsigned=True).get_uploads()
    assert "is not signed; going on, as --allow-unsigned says" in caplog.text


def test_allow_unsigned_never_passes_a_wrong_signature(cfgs, idmap, monkeypatch, bucket,
                                                       elsewhere, keys):
    publish(cfgs, idmap, monkeypatch)
    elsewhere()
    (keys / "wikidata_ids_plan.key").write_text("ab" * 32)
    with pytest.raises(RuntimeError, match="the signature is wrong"):
        sender(cfgs, allow_unsigned=True).get_uploads()


def test_a_plan_sent_with_file_is_signed_or_told(cfgs, idmap, monkeypatch):
    out = a_plan(cfgs, idmap, monkeypatch)
    assert sending(cfgs, idmap).uploads_from(str(out))
    (out / "signature.json").unlink()
    with pytest.raises(RuntimeError, match="is not signed"):
        sending(cfgs, idmap).uploads_from(str(out))
    assert sending(cfgs, idmap, allow_unsigned=True).uploads_from(str(out))


def test_a_plan_made_before_signing_is_signed_when_published_again(cfgs, idmap, monkeypatch,
                                                                   caplog):
    out = a_plan(cfgs, idmap, monkeypatch)
    (out / "signature.json").unlink()
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        uploader(cfgs, idmap).uploads_from(str(out))
    assert "made before plans were signed" in caplog.text
    sig = json.loads((out / "signature.json").read_text())
    assert sig["key"] == "wikidata_ids_plan"
    # one signed already is checked
    rewrite_plan(out, ("Q9", "add", "", D, "new"))
    with pytest.raises(RuntimeError, match="not the file that was signed"):
        uploader(cfgs, idmap).uploads_from(str(out))


def test_allow_unsigned_goes_to_the_sender_only(machine, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr(LuxIdUploader, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: asked.append(self.params) or [])
    run("--type", "wikidata_ids", "--allow-unsigned")
    assert asked == [{"allow_unsigned": True}]
    assert run("--type", "wikidata_ids_plan", "--allow-unsigned") == 1
    assert "--allow-unsigned does not go with upload wikidata_ids_plan" in capsys.readouterr().err


# --- what the sender keeps: the newest plan, its own state, nothing forged ----

def published_at(cfgs, idmap, monkeypatch, bucket, when):
    """A plan made at `when` (``plan-<when>``) and published; its name."""
    real = datetime.datetime

    class At(real):
        @classmethod
        def now(cls, tz=None):
            return real.strptime(when, "%Y%m%dT%H%M%SZ").replace(tzinfo=datetime.timezone.utc)
    monkeypatch.setattr(wd_uploader.datetime, "datetime", At)
    up = publish(cfgs, idmap, monkeypatch)
    monkeypatch.setattr(wd_uploader.datetime, "datetime", real)
    assert up["plan"] == f"plan-{when}"
    return up["plan"]


def point_at(bucket, plan):
    """The pointer turned back to `plan`, with that plan's own token: what one
    who can write to the bucket, and has no key, can do."""
    latest = bucket.path(f"{PLANS}latest-plan.json")
    token = json.loads(bucket.path(f"{PLANS}{plan}/plan.json").read_text())["token"]
    latest.write_text(json.dumps({**json.loads(latest.read_text()), "plan": plan,
                                  "url": f"{PLANS}{plan}/", "token": token}))


def test_an_older_signed_plan_put_back_is_never_sent_again(cfgs, idmap, monkeypatch, bucket,
                                                           keys):
    old = published_at(cfgs, idmap, monkeypatch, bucket, "20261201T000000Z")
    new = published_at(cfgs, idmap, monkeypatch, bucket, "20261208T000000Z")
    get_idmap = cfgs.get_idmap
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    u = sender(cfgs)
    u.finish(u.get_uploads())
    assert sender(cfgs).state()["plan"] == new
    point_at(bucket, old)
    with pytest.raises(RuntimeError, match=f"names {old}, older than {new}, which this machine "
                                           f"has checked already"):
        sender(cfgs).get_uploads()
    # the newest is still the one taken, and a newer one after it
    point_at(bucket, new)
    with pytest.raises(NothingDue):
        sender(cfgs).get_uploads()
    cfgs.get_idmap = get_idmap
    newer = published_at(cfgs, idmap, monkeypatch, bucket, "20261215T000000Z")
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    assert sender(cfgs).get_uploads()
    assert sender(cfgs).state() == {**sender(cfgs).state(), "plan": newer, "sent": None}


def test_a_forged_newer_plan_is_removed_and_never_pushes_out_the_real_one(
        cfgs, idmap, monkeypatch, bucket, elsewhere):
    real = publish(cfgs, idmap, monkeypatch)["plan"]
    elsewhere()
    fetched = Path(cfgs.data_dir) / "wikidata_ids" / "fetched"
    assert sender(cfgs).get_uploads()
    for n in (1, 2, 3):
        forged = f"plan-9999010{n}T000000Z"
        shutil.copytree(bucket.path(f"{PLANS}{real}"), bucket.path(f"{PLANS}{forged}"))
        point_at(bucket, forged)
        with pytest.raises(RuntimeError, match=f"signed as the directory '{real}'"):
            sender(cfgs).get_uploads()
        assert sorted(os.listdir(fetched)) == [real]
        assert not os.listdir(Path(cfgs.data_dir) / "wikidata_ids" / "incoming")
    # the bucket put right: the real plan is sent, as it would have been
    point_at(bucket, real)
    assert sender(cfgs).get_uploads()
    assert sender(cfgs).state()["plan"] == real


def test_a_file_put_in_a_plan_that_it_was_not_signed_with_stops_it(cfgs, idmap, monkeypatch,
                                                                    bucket, elsewhere):
    """A planted sent.json neither passes for the sender's own mark nor
    passes at all: a plan is used only as it was signed."""
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    planted = {"sent_at": "2026-12-25T00:00:00+00:00", "remove": True, "rows": 3}
    bucket.path(f"{PLANS}{up['plan']}/sent.json").write_text(json.dumps(planted))
    with pytest.raises(RuntimeError, match="sent.json is there and was not signed"):
        sender(cfgs).get_uploads()
    bucket.path(f"{PLANS}{up['plan']}/sent.json").unlink()
    assert sender(cfgs).get_uploads()


def test_a_plan_sent_already_is_neither_copied_nor_checked_again(cfgs, idmap, monkeypatch,
                                                                bucket, elsewhere):
    """The sender's own mark, of a name it checked, is enough: an hourly run
    with nothing new reads the pointer and nothing else."""
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    u = sender(cfgs)
    u.finish(u.get_uploads())
    monkeypatch.setattr(bucket, "download", lambda *a, **kw: pytest.fail("copied"))
    monkeypatch.setattr(base_uploader.UploadSignature, "verify",
                        classmethod(lambda cls, *a, **kw: pytest.fail("checked")))
    with pytest.raises(NothingDue, match=f"the latest plan, {up['plan']}, was sent"):
        sender(cfgs).get_uploads()


def test_an_unsigned_plan_taken_when_told_never_moves_the_freshness_mark(
        cfgs, idmap, monkeypatch, bucket, keys):
    """An unsigned plan under a forged future name, sent once with
    --allow-unsigned (what the flag allows), does not keep out the real plans
    after it."""
    real = published_at(cfgs, idmap, monkeypatch, bucket, "20261201T000000Z")
    get_idmap = cfgs.get_idmap
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    u = sender(cfgs)
    u.finish(u.get_uploads())
    forged = "plan-99991231T235959Z"
    shutil.copytree(bucket.path(f"{PLANS}{real}"), bucket.path(f"{PLANS}{forged}"))
    bucket.path(f"{PLANS}{forged}/signature.json").unlink()
    point_at(bucket, forged)
    u = sender(cfgs, allow_unsigned=True)
    u.finish(u.get_uploads())
    state = sender(cfgs).state()
    assert (state["newest"], state["plan"]) == (real, forged) and state["sent"]
    cfgs.get_idmap = get_idmap
    later = published_at(cfgs, idmap, monkeypatch, bucket, "20261208T000000Z")
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    assert sender(cfgs).get_uploads()
    state = sender(cfgs).state()
    assert (state["newest"], state["plan"], state["sent"]) == (later, later, None)


def test_a_sender_record_that_is_not_json_says_remove_it(cfgs, bucket, elsewhere):
    elsewhere()
    state = Path(cfgs.data_dir) / "wikidata_ids" / "sender.json"
    state.parent.mkdir(parents=True, exist_ok=True)
    state.write_text('{"plan": "plan-2026')
    with pytest.raises(RuntimeError, match="is not the sender's record: remove it"):
        sender(cfgs).state()


def test_each_run_copies_into_its_own_incoming_directory(cfgs, idmap, monkeypatch, bucket,
                                                         elsewhere):
    """A second run started beside the first never swaps in what the first is
    still copying; what a killed run left is removed by the next."""
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    incoming = Path(cfgs.data_dir) / "wikidata_ids" / "incoming"
    for pid in ("111", "222", "plan-20261201T000000Z"):
        (incoming / pid / up["plan"]).mkdir(parents=True)
    monkeypatch.setattr(wd_uploader, "pid_alive", lambda pid: pid == "222")
    copied = []
    download = bucket.download

    def watched(spec, dest, *a, **kw):
        copied.append(Path(dest).relative_to(incoming).parts)
        return download(spec, dest, *a, **kw)
    monkeypatch.setattr(bucket, "download", watched)
    assert sender(cfgs).get_uploads()
    assert copied == [(str(os.getpid()), up["plan"])]
    assert sorted(os.listdir(incoming)) == ["222"]      # a run still running: left alone


@pytest.mark.skipif(not hasattr(Transfer, "path_problem"),
                    reason="needs Transfer.path_problem, from PR #712 (SEC2)")
@pytest.mark.parametrize("bad", ["../../sender.json", "/ABSOLUTE"])
def test_an_s3_key_outside_the_plan_writes_nothing(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                                   tmp_path, bad):
    """The real S3 download, under a stub client: a key below the plan that
    names a file outside it (the sender's record, an absolute path) is
    refused before anything is written."""
    from lux_pipeline.process.network.s3 import S3Transfer
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    outside = tmp_path / "outside.txt"
    bad = bad.replace("/ABSOLUTE", "/" + str(outside).lstrip("/"))
    prefix = f"{PLANS}{up['plan']}/".removeprefix("s3://").split("/", 1)[1]
    planted = {prefix + bad: b'{"plan": "plan-20200101T000000Z", "sent": null}\n'}
    root = bucket.path(f"{PLANS}{up['plan']}")
    now = datetime.datetime.now(datetime.timezone.utc)

    class Client:
        def objects(self):
            real = {prefix + p.name: p.read_bytes() for p in root.iterdir() if p.is_file()}
            return {**real, **planted}

        def get_paginator(self, n):
            client = self

            class Pages:
                def paginate(self, Bucket, Prefix):
                    return [{"Contents": [{"Key": k, "Size": len(v), "LastModified": now}
                                          for k, v in client.objects().items()
                                          if k.startswith(Prefix)]}]
            return Pages()

        def download_file(self, bucket_name, key, part, Callback=None):
            with open(part, "wb") as fh:
                fh.write(self.objects()[key])

    class Stubbed(S3Transfer):
        read_object = staticmethod(bucket.read_object)
    s3 = Stubbed(client=Client())
    monkeypatch.setattr(wd_uploader, "transfer_for", lambda url, cfgs=None: s3)
    state = Path(cfgs.data_dir) / "wikidata_ids" / "sender.json"
    with pytest.raises(ValueError, match="would be written outside the download's directory"):
        sender(cfgs).get_uploads()
    assert not state.exists() and not outside.exists()
    assert not os.listdir(Path(cfgs.data_dir) / "wikidata_ids" / "incoming")
    # the planted key gone, the same plan is copied and checked by the real download
    planted.clear()
    (one,) = sender(cfgs).get_uploads()
    assert one["plan"] == up["plan"] and sender(cfgs).state()["plan"] == up["plan"]


def test_the_sender_takes_only_the_planners_key(cfgs, idmap, monkeypatch, bucket, elsewhere,
                                                keys):
    """Signed with another upload record's key, one this machine has, the plan
    is refused; with the planner's record disabled here it is still the key
    taken."""
    from lux_pipeline.process.base.uploader import UploadSignature
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    plan = bucket.path(f"{PLANS}{up['plan']}")
    sig = json.loads((plan / "signature.json").read_text())
    UploadSignature("idmap_backup").sign(str(plan), sig["token"])
    with pytest.raises(RuntimeError, match="signed with the key 'idmap_backup', and only "
                                           "'wikidata_ids_plan' is accepted here"):
        sender(cfgs).get_uploads()
    UploadSignature("wikidata_ids_plan").sign(str(plan), sig["token"])
    monkeypatch.setattr(LuxIdPlanner, "record_names", classmethod(lambda cls, c: set()))
    with pytest.raises(RuntimeError, match="no upload record here signs"):
        sender(cfgs).get_uploads()


def test_the_planner_reads_its_key_before_anything(cfgs, idmap, monkeypatch, keys):
    keys.mkdir(parents=True, mode=0o700)
    (keys / "wikidata_ids_plan.key").write_text("ab" * 32 + "\n")
    os.chmod(keys / "wikidata_ids_plan.key", 0o644)
    u = uploader(cfgs, idmap)
    u.open_stores = lambda: pytest.fail("read before the key")
    with pytest.raises(RuntimeError, match="can be read by others"):
        u.make_plan()


# --- a dry run ------------------------------------------------------------------

def test_dry_run_goes_to_the_sender_only_and_logs_in_to_nothing(machine, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr(wd_uploader.WikidataTransfer, "check_writable",
                        lambda *a, **kw: pytest.fail("a dry run logs in to nothing"))
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: asked.append(self.params) or [])
    run("--type", "wikidata_ids", "--dry-run")
    assert asked == [{"dry_run": True}]
    assert run("--type", "wikidata_ids_plan", "--dry-run") == 1
    assert "--dry-run does not go with upload wikidata_ids_plan" in capsys.readouterr().err


class Rehearsal:
    """The Wikidata transfer, recording what `process` asks of it."""

    def __init__(self):
        self.asked = []

    def upload(self, src, dest, progress, label, **kw):
        self.asked.append(kw)
        return 0, 0


def test_a_dry_run_rehearses_the_latest_plan_and_does_not_mark_it_sent(
        cfgs, idmap, monkeypatch, bucket, elsewhere, caplog):
    up = publish(cfgs, idmap, monkeypatch)
    elsewhere()
    u = sender(cfgs, dry_run=True)
    assert u.check_writable() is None
    rehearsal = Rehearsal()
    u.transfer = lambda: rehearsal
    uploads = u.get_uploads()
    assert [u.process(one) for one in uploads] == [(0, 0)]
    (kw,) = rehearsal.asked
    assert kw["dry_run"] is True and kw["rows"] == uploads[0]["rows"]
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        u.finish(uploads)
    assert "a dry run: nothing was sent" in caplog.text
    assert not u.sent(up["plan"])
    # a send after it sends the whole plan, as if there had been no dry run
    assert sender(cfgs).get_uploads()
    rehearsal.asked.clear()
    plain = sender(cfgs)
    plain.transfer = lambda: rehearsal
    plain.process(uploads[0])
    assert rehearsal.asked[0]["dry_run"] is False
