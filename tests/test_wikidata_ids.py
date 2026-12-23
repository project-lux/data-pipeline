"""The plan of what Wikidata's Yale LUX IDs should be
(lux_pipeline/sources/wikidata/uploader.py, `lux upload --type wikidata_ids`). No network and no Postgres: the snapshot
is built from rows, the query service's answers are written as it gives them.
"""

import gzip
import json
import logging
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from lux_pipeline.artifacts import base
from lux_pipeline.artifacts.wikidata import BotEdits
from lux_pipeline.config_checks import UploadCheck
from lux_pipeline.sources.wikidata.uploader import LuxIdUploader, WikidataItem
from lux_pipeline.storage.idmap import snapshot
from test_idmap_snapshot import WD, Configs, make_map
from test_uploads import installation, run          # noqa: F401 (a fixture)


def lux(n, slug="person"):
    return f"{slug}/00000000-0000-4000-8000-{n:012d}"


A, B, C, D = (lux(n) for n in range(1, 5))
K = lux(8, "concept")


RECORD = {"name": "wikidata_ids", "type": "upload", "dest": "https://www.wikidata.org/",
          "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader"}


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

@pytest.fixture
def cfgs(tmp_path):
    c = Configs(tmp_path)
    c.canonical_idmap = "idmap"
    c.settings_from_env = {"canonical_idmap": "LUX_CANONICAL_IDMAP"}
    c.machine_alias = "prod"
    c.data_dir = str(tmp_path)
    c.log_dir = str(tmp_path / "log")
    c.uploads = {"wikidata_ids": RECORD}
    return c


def uploader(cfgs, idmap=None, published=(A, B, C), **record):
    """The uploader, its idmap `idmap` and `published` in the merged records."""
    cfgs.get_idmap = lambda: idmap
    cfgs.instantiate = lambda *a: {"recordcache": Cache(*published)}
    u = LuxIdUploader({**RECORD, **record}, cfgs)
    if idmap is not None:
        u.open_stores()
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
    cfgs.artifacts_cache = SimpleNamespace(path=lambda name: str(path), make=cfgs.made.append)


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
    def tsv(endpoint, query, path, **kw):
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
    snapshot.build(cfgs, live)
    return live


def planned(cfgs, idmap, uploads, **record):
    """The directory of a plan made with `uploads` the bot's edits."""
    edited(cfgs, *((q, "wbcreateclaim-create", v) for q, vals in uploads.items() for v in vals))
    (made,) = uploader(cfgs, idmap, **record).get_uploads()
    assert made["dest"] == "https://www.wikidata.org/"
    return Path(made["src"]).parent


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
    snapshot.build(cfgs, live)
    u = uploader(cfgs, live)
    u.read_lux()
    assert set(u.items) == {"Q1", "Q2", "Q3", "Q4", "Q7"} and u.items["Q7"].wanted == {A}
    assert "2 Wikidata identifiers" in caplog.text
    assert "QQ742308, q107444961117.2" in caplog.text
    u.settle()


def test_no_plan_from_a_stale_snapshot(cfgs, idmap):
    idmap.update_token = "__20270101__"
    with pytest.raises(RuntimeError, match="made under token"):
        uploader(cfgs, idmap).read_lux()


def test_a_plan(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(base, "sparql_tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B), ("Q7", A, "Deprecated")],
        merged=[("Q4", "Q40")]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}, "Q4": {GONE}, "Q30": {B}}, maxChange=0.9)
    # A is Q1's and Q2's record: held, so Q2 is not given it
    assert rows(out / "plan.tsv") == [LuxIdUploader.PLAN_COLS,
                    ("Q3", "replace", GONE, B, "dead"),
                    ("Q30", "remove", B, "", "other_record"),
                    ("Q40", "replace", GONE, C, "dead")]
    s = json.loads((out / "plan.json").read_text())
    assert s["changes"] == {"remove: other_record": 1, "replace: dead": 2}
    assert s["review"] == {"shared_record": 2}
    assert (s["items_unchanged"], s["items_to_edit"], s["over_limit"]) == (0, 3, False)
    assert (s["machine"], s["idmap"]) == ("prod", "idmap")
    assert sorted(os.listdir(out)) == ["plan.json", "plan.tsv", "review.tsv"]


@pytest.mark.parametrize("remove", [False, True])
def test_a_plan_counts_the_unlinked(cfgs, idmap, monkeypatch, remove):
    lost = lux(7)                               # a record with no Wikidata item
    monkeypatch.setattr(base, "sparql_tsv", answers(
        [("Q1", A), ("Q2", A), ("Q3", B), ("Q4", C), ("Q9", lost)]))
    edited(cfgs, ("Q9", "wbcreateclaim-create", lost), ("Q1", "wbcreateclaim-create", A))
    u = uploader(cfgs, idmap, published=(A, B, C, lost))
    u.params = {"remove_unlinked": remove}
    (made,) = u.get_uploads()
    out = Path(made["src"]).parent
    s = json.loads((out / "plan.json").read_text())
    assert (s["unlinked"], s["items_unchanged"], s["review"]) == (1, 2, {"shared_record": 2})
    assert rows(out / "plan.tsv")[1:] == ([("Q9", "remove", lost, "", "unlinked")] if remove
                                          else [])


def test_review_says_where_a_corrected_id_went(cfgs, idmap, monkeypatch):
    # B was uploaded to Q3; a person moved it to Q8
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q4", C), ("Q8", B)]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}, "Q3": {B}})
    assert rows(out / "review.tsv") == [LuxIdUploader.REVIEW_COLS,
                    ("Q1", "shared_record", A, A, "Q2", "Q2"),
                    ("Q2", "shared_record", A, A, "Q1", "Q1"),
                    ("Q3", "removed_since_upload", "", B, "", "Q8"),
                    ("Q8", "added_by_hand", B, "", "Q3", "")]
    assert len(rows(out / "plan.tsv")) == 1


def test_items_merged_on_wikidata_show_two_records_of_one_class(cfgs, idmap, monkeypatch):
    # Q3 (record B) was merged into Q1 (record A): A and B are one person
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q4", C)],
                                                   merged=[("Q3", "Q1")]))
    out = planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}}, maxChange=0.5)
    assert rows(out / "review.tsv")[1][:4] == ("Q1", "same_class", A, f"{A} {B}")
    assert ("Q1", "remove", A, "", "same_class") in rows(out / "plan.tsv")


def test_an_answer_cut_short_is_no_plan(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A)]))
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
    cfgs.artifacts_cache.path = lambda name: None   # never the whole history by surprise
    with pytest.raises(RuntimeError, match="has not been made here"):
        u.read_uploads()


def test_a_lux_id_is_one_of_luxs_slugs_and_a_uuid(cfgs, idmap):
    check = uploader(cfgs, idmap).is_lux_id
    assert check(A) and check(K)
    assert not any(map(check, (A.replace("person", "people"), A[:-1], A + "m", "Nigeria", "",
                               f"https://lux.collections.yale.edu/data/{A}")))


def test_a_malformed_value_is_reported_and_nothing_put_beside_it(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q3", B + "m"),
                                                     ("Q4", C)]))
    out = planned(cfgs, idmap, {"Q1": {A}})
    assert rows(out / "review.tsv")[3:] == [("Q3", "malformed", B + "m", B, "", "")]
    assert len(rows(out / "plan.tsv")) == 1


def test_it_refuses_elsewhere_before_anything(cfgs):
    cfgs.settings_from_env = {}
    cfgs.get_idmap = lambda: pytest.fail("opened the idmap")
    with pytest.raises(RuntimeError, match="LUX_CANONICAL_IDMAP"):
        LuxIdUploader(RECORD, cfgs).get_uploads()


def test_a_plan_over_the_limit_is_written_and_refused(cfgs, idmap, monkeypatch):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q3", GONE)]))
    with pytest.raises(RuntimeError, match="50%"):
        planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}})
    (made,) = Path(cfgs.data_dir).glob("wikidata_ids/plan-*/plan.json")
    assert json.loads(made.read_text())["over_limit"] is True


# --- the record and lux upload ----------------------------------------------

def test_the_record():
    def problems(**kw):
        return " ".join(UploadCheck("wikidata_ids", {**RECORD, **kw}).own_problems())
    assert problems() == problems(maxChange=0.1) == ""
    assert "maxChange" in problems(maxChange=25)
    assert "dest should start https://www.wikidata.org/" in problems(dest="s3://b/x/")
    assert "checked before it is sent" in problems(after="merge")


@pytest.fixture
def machine(installation, monkeypatch, tmp_path):          # noqa: F811
    """An installation with the record beside another upload."""
    from lux_pipeline import runtime
    cfgs = runtime.get_configs(instantiate=False)
    cfgs.uploads["wikidata_ids"] = RECORD
    return cfgs


@pytest.fixture
def made(tmp_path, monkeypatch):
    plan = tmp_path / "plan.tsv"
    plan.write_text("item\n")
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: [
        {"src": str(plan), "dest": self.destination()}])
    return plan


def test_lux_upload_makes_the_plan_and_sends_nothing(machine, made, caplog):
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        assert run("--type", "wikidata_ids") == 0
    assert f"made {made}; nothing was sent" in caplog.text


def test_remove_unlinked_reaches_the_plan_and_only_it(machine, made, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr(LuxIdUploader, "get_uploads", lambda self: asked.append(self.params) or [
        {"src": str(made), "dest": self.destination()}])
    assert run("--type", "wikidata_ids") == run("--type", "wikidata_ids", "--remove-unlinked") == 0
    assert asked == [{}, {"remove_unlinked": True}]
    assert run("--type", "ml", "--remove-unlinked") != 0
    assert "does not go with upload ml" in capsys.readouterr().err
    assert run("--type", "wikidata_ids", "--remove-unlinked", "--list") != 0


def test_sending_needs_the_bots_credentials_first(machine, made, tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setattr(LuxIdUploader, "uploads_from", lambda self, path: pytest.fail("read"))
    assert run("--type", "wikidata_ids", "--file", str(made)) != 0
    assert "no Wikidata credentials" in capsys.readouterr().err


def test_remove_and_limit_go_with_a_plan(machine, made, monkeypatch, capsys):
    asked = []
    monkeypatch.setattr(LuxIdUploader, "check_writable", lambda self: None)
    monkeypatch.setattr(LuxIdUploader, "uploads_from",
                        lambda self, path: asked.append(self.params) or [])
    run("--type", "wikidata_ids", "--file", str(made), "--remove", "--limit", "30")
    assert asked == [{"remove": True, "limit": 30}]
    assert run("--type", "wikidata_ids", "--limit", "30") != 0
    assert "they go with --file" in capsys.readouterr().err
    assert run("--type", "wikidata_ids", "--file", str(made), "--limit", "0") != 0
    assert "at least 1" in capsys.readouterr().err


def test_all_leaves_it_out(machine, made, capsys):
    assert run("--all", "--list") == 0
    out = capsys.readouterr().out
    assert "ml:" in out and "wikidata_ids" not in out


def test_it_refuses_while_a_build_runs(machine, made, monkeypatch):
    from lux_pipeline.cli import upload
    asked = []
    monkeypatch.setattr(upload, "refuse_while_building", lambda c, cmd, force: asked.append(force))
    assert run("--type", "wikidata_ids", "--force") == 0
    assert run("--type", "ml", "--list") == 0
    assert asked == [True]


def test_its_stores_open_with_no_component_built(tmp_path, monkeypatch):
    """`lux upload` reads the configuration and builds nothing."""
    from webui_fixtures import make_configs
    c = make_configs(tmp_path)
    monkeypatch.setattr(c, "get_idmap", lambda: make_map(c))
    u = LuxIdUploader(RECORD, c)
    u.open_stores()
    assert u.published([A]) == set() and u.is_lux_id(A)


# --- sending a plan ----------------------------------------------------------

def a_plan(cfgs, idmap, monkeypatch, **record):
    """A plan of an add (Q2... held: A is shared), a replace, a remove."""
    monkeypatch.setattr(base, "sparql_tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B)], merged=[("Q4", "Q40")]))
    return planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}, "Q4": {GONE}, "Q30": {B}},
                   maxChange=0.9, **record)


def sending(cfgs, idmap, **params):
    u = uploader(cfgs, idmap, maxChange=0.9)
    u.params = params
    return u


def test_a_plan_is_sent_without_its_removals_unless_told(cfgs, idmap, monkeypatch, caplog):
    out = a_plan(cfgs, idmap, monkeypatch)
    with caplog.at_level(logging.INFO, "lux_pipeline"):
        (one,) = sending(cfgs, idmap).uploads_from(str(out))
    assert one["rows"] == [("Q3", "replace", GONE, B, "dead"), ("Q40", "replace", GONE, C, "dead")]
    assert (one["src"], one["dest"]) == (str(out / "plan.tsv"), "https://www.wikidata.org/")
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
    u = uploader(cfgs, idmap, perMinute=60)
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


def test_the_pace_in_the_record():
    def problems(**kw):
        return " ".join(UploadCheck("wikidata_ids", {**RECORD, **kw}).own_problems())
    assert problems(perMinute=60) == ""
    for bad in (0, 500, 1.5, True, "60"):
        assert "perMinute should be a whole number" in problems(perMinute=bad)
