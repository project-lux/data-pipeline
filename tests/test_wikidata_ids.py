"""`lux wikidata-ids` (lux_pipeline/process/wikidata_ids.py): the plan of what
Wikidata's Yale LUX IDs should be. No network and no Postgres: the snapshot
is built from rows, the query service's answers are written as it gives them.
"""

import json
import os
from argparse import Namespace

import pytest

from lux_pipeline.artifacts import base
from lux_pipeline.cli import wikidata_ids as cli
from lux_pipeline.process import wikidata_ids as ids
from lux_pipeline.storage.idmap import snapshot
from test_idmap_snapshot import WD, Configs, make_map


def lux(n, slug="person"):
    return f"{slug}/00000000-0000-4000-8000-{n:012d}"


A, B, C, D = (lux(n) for n in range(1, 5))
K = lux(8, "concept")
NONE = frozenset()


def settled(on_item=NONE, wanted=NONE, uploaded=NONE, deprecated=NONE, malformed=NONE,
            live=(A, B, C, K)):
    return ids.decide(set(on_item), set(deprecated), set(malformed), set(wanted), set(uploaded),
                      set(live).__contains__)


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
def test_decide(item, changes, kinds):
    assert settled(**item) == (changes, kinds)


def test_a_record_that_changed_class_is_replaced():
    moved = A.replace("person/", "group/")
    assert settled(on_item={A}, wanted={moved}, uploaded={A}, live={A, moved}) == (
        [("replace", A, moved, "other_record")], [])


# --- the machine ------------------------------------------------------------

@pytest.fixture
def cfgs(tmp_path):
    c = Configs(tmp_path)
    c.canonical_idmap = "idmap"
    c.settings_from_env = {"canonical_idmap": "LUX_CANONICAL_IDMAP"}
    c.machine_alias = "prod"
    c.data_dir = str(tmp_path)
    c.log_dir = str(tmp_path / "log")
    return c


def test_only_the_machine_whose_env_says_so(cfgs):
    ids.check_canonical(cfgs)
    cfgs.settings_from_env = {}              # from the shared system record
    with pytest.raises(RuntimeError, match="not set in this machine's .env"):
        ids.check_canonical(cfgs)


def test_another_map_is_refused(cfgs):
    cfgs.idmap_name = "idmap_sam"
    with pytest.raises(RuntimeError, match="idmap_sam"):
        ids.check_canonical(cfgs)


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


def planned(cfgs, idmap, uploads, out, **kw):
    """`ids.plan` with A, B and C published and `uploads` in the bot's log."""
    cfgs.get_idmap = lambda: idmap
    cfgs.results = {"merged": {"recordcache": Cache(A, B, C)}}
    log = out.parent / "uploads.csv"
    log.write_text("".join(f"{q},{v},added\n" for q, vals in uploads.items() for v in vals))
    return ids.plan(cfgs, log, str(out), **kw)


def test_wanted_is_the_published_records_items(cfgs, idmap):
    assert ids.wanted_ids(cfgs, idmap, Cache(A, B, C)) == {
        "Q1": {A}, "Q2": {A}, "Q3": {B}, "Q4": {C}}


def test_no_plan_from_a_stale_snapshot(cfgs, idmap):
    idmap.update_token = "__20270101__"
    with pytest.raises(RuntimeError, match="made under token"):
        ids.wanted_ids(cfgs, idmap, Cache(A))


def test_a_plan(cfgs, idmap, monkeypatch, tmp_path):
    monkeypatch.setattr(base, "sparql_tsv", answers(
        [("Q1", A), ("Q3", GONE), ("Q40", GONE), ("Q30", B), ("Q7", A, "Deprecated")],
        merged=[("Q4", "Q40")]))
    out = tmp_path / "out"
    s = planned(cfgs, idmap, {"Q1": {A}, "Q3": {GONE}, "Q4": {GONE}, "Q30": {B}}, out, max_change=0.9)
    rows = [tuple(line.split("\t")) for line in (out / "plan.tsv").read_text().splitlines()]
    assert rows == [ids.PLAN_COLS,
                    ("Q2", "add", "", A, "new"),
                    ("Q3", "replace", GONE, B, "dead"),
                    ("Q30", "remove", B, "", "other_record"),
                    ("Q40", "replace", GONE, C, "dead")]
    assert s == json.loads((out / "plan.json").read_text())
    assert s["changes"] == {"add: new": 1, "remove: other_record": 1, "replace: dead": 2}
    assert (s["items_unchanged"], s["items_to_edit"], s["over_limit"]) == (1, 4, False)
    assert (s["machine"], s["idmap"]) == ("prod", "idmap")
    assert sorted(os.listdir(out)) == ["plan.json", "plan.tsv", "review.tsv"]


def test_review_says_where_a_corrected_id_went(cfgs, idmap, monkeypatch, tmp_path):
    # B was uploaded to Q3; a person moved it to Q8
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q4", C), ("Q8", B)]))
    s = planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}, "Q3": {B}}, tmp_path / "o")
    rows = [line.split("\t") for line in (tmp_path / "o" / "review.tsv").read_text().splitlines()]
    assert rows == [list(ids.REVIEW_COLS),
                    ["Q3", "removed_since_upload", "", B, "", "Q8"],
                    ["Q8", "added_by_hand", B, "", "Q3", ""]]
    assert s["changes"] == {} and s["items_to_edit"] == 0


def test_items_merged_on_wikidata_show_two_records_of_one_class(cfgs, idmap, monkeypatch, tmp_path):
    # Q3 (record B) was merged into Q1 (record A): A and B are one person
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q4", C)],
                                                   merged=[("Q3", "Q1")]))
    planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q4": {C}}, tmp_path / "o")
    text = (tmp_path / "o" / "review.tsv").read_text()
    assert text.splitlines()[1].split("\t")[:4] == ["Q1", "same_class", A, f"{A} {B}"]
    assert f"Q1\tremove\t{A}\t\tsame_class" in (tmp_path / "o" / "plan.tsv").read_text()


def test_an_answer_cut_short_is_no_plan(cfgs, idmap, monkeypatch, tmp_path):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A)]))
    with pytest.raises(RuntimeError, match="incomplete"):
        planned(cfgs, idmap, {"Q1": {A}, "Q2": {A}, "Q3": {B}}, tmp_path / "o")
    assert not (tmp_path / "o" / "plan.json").exists()


def test_uploads_are_read_from_the_old_bots_log(idmap, tmp_path):
    log, check = tmp_path / "log.csv", ids.lux_id_check(idmap)
    log.write_text(f"Q1,{A},added,,\nQ1,{B},replaced,,\nitem,lux,what\nQ2,nonsense,added\n\n")
    assert ids.read_uploads(log, check) == {"Q1": {A, B}}
    log.write_text("nothing\n")
    with pytest.raises(RuntimeError, match="no uploads"):
        ids.read_uploads(log, check)


def test_a_lux_id_is_one_of_luxs_slugs_and_a_uuid(idmap):
    check = ids.lux_id_check(idmap)
    assert check(A) and check(K)
    assert not any(map(check, (A.replace("person", "people"), A[:-1], A + "m", "Nigeria", "",
                               f"https://lux.collections.yale.edu/data/{A}")))


def test_a_malformed_value_is_reported_and_nothing_put_beside_it(cfgs, idmap, monkeypatch, tmp_path):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q2", A), ("Q3", B + "m"),
                                                     ("Q4", C)]))
    planned(cfgs, idmap, {"Q1": {A}}, tmp_path / "o")
    rows = [line.split("\t") for line in (tmp_path / "o" / "review.tsv").read_text().splitlines()]
    assert rows[1:] == [["Q3", "malformed", B + "m", B, "", ""]]
    assert len((tmp_path / "o" / "plan.tsv").read_text().splitlines()) == 1


# --- the command ------------------------------------------------------------

def run(cfgs, idmap, tmp_path, *argv):
    cfgs.get_idmap = lambda: idmap
    cfgs.results = {"merged": {"recordcache": Cache(A, B, C)}}
    return cli.CommandHandler(cfgs).process(
        Namespace(command="wikidata-ids", prefix=str(tmp_path / "run")), list(argv))


def test_the_command_needs_the_log(cfgs, idmap, tmp_path):
    with pytest.raises(RuntimeError, match="no upload log"):
        run(cfgs, idmap, tmp_path)


def test_the_command_refuses_elsewhere_before_anything(cfgs, idmap, tmp_path, monkeypatch):
    cfgs.settings_from_env = {}
    monkeypatch.setattr(base, "sparql_tsv", lambda *a, **k: pytest.fail("asked Wikidata"))
    with pytest.raises(RuntimeError, match="LUX_CANONICAL_IDMAP"):
        run(cfgs, idmap, tmp_path)


def test_the_command_fails_over_the_limit(cfgs, idmap, tmp_path, monkeypatch):
    monkeypatch.setattr(base, "sparql_tsv", answers([("Q1", A), ("Q3", GONE)]))
    os.makedirs(os.path.dirname(cli.uploads_path(cfgs)))
    with open(cli.uploads_path(cfgs), "w") as fh:
        fh.write(f"Q1,{A},added\nQ3,{GONE},added\n")
    with pytest.raises(RuntimeError, match="50%"):
        run(cfgs, idmap, tmp_path)
    assert json.loads((tmp_path / "run" / "plan.json").read_text())["over_limit"] is True
    assert run(cfgs, idmap, tmp_path, "--max-change", "60")["over_limit"] is False
