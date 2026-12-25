"""A subsidiary identity map reported on through `lux`: one key's standing
(`IdMap.standing`, read from the tables, never copying from the master)
and its change trail; the standing in `records.journey`, `lux show` and
the web UI's record page; `lux counts` marking a subsidiary map; and
`lux idmap-report`, the summary and the --diff / --changes listings that
replaced scripts/idmap-subsidiary-report.py.

No live postgres: the store's SQL runs against dicts, as in
test_idmap_subsidiary."""

import datetime
import sys
from argparse import Namespace
from contextlib import contextmanager
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from test_idmap_subsidiary import (AAT, KEY, KEY_IN, OTHER, OTHER_IN, YUID,  # noqa: E402
                                   YUID_IN, pg_master, submap)

from lux_pipeline import records  # noqa: E402
from lux_pipeline.cli import counts, idmap_report, show  # noqa: E402
from lux_pipeline.storage.idmap.abstract import AbstractMap  # noqa: E402

T1 = datetime.datetime(2026, 12, 1, 10, 0, 0)
T2 = datetime.datetime(2026, 12, 2, 11, 30, 0)


# --- one key's standing ------------------------------------------------------------


class TableCursor:
    """The statements `standing` and `iter_changes` send, over the map's
    dicts: rows {uri: yuid}, origin {key: (key, kind, yuid, n)} and the
    change list."""

    def __init__(self, m):
        self.m = m
        self._out = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql, params=None):
        sql = " ".join(sql.split())
        st = self.m.state
        self.m.state["sql"].append((sql, params))
        if sql == "SELECT yuid FROM sub_origin WHERE key = %s AND kind = 'u'":
            o = st["origin"].get(params[0])
            self._out = [(o[2],)] if o and o[1] == "u" else []
        elif sql == "SELECT yuid FROM sub WHERE uri = %s":
            y = st["rows"].get(params[0])
            self._out = [(y,)] if y else []
        elif sql == "SELECT 1 FROM sub_origin WHERE key = %s AND kind = 'y'":
            o = st["origin"].get(params[0])
            self._out = [(1,)] if o and o[1] == "y" else []
        elif sql.startswith("SELECT id, ts, op, uri, old_yuid, new_yuid FROM sub_changes"):
            rows = st["changes"]
            if "uri = %s" in sql:
                rows = [r for r in rows if r[3] == params[-1]]
            self._out = rows
        else:
            raise AssertionError(f"unexpected statement: {sql}")

    def fetchone(self):
        return self._out[0] if self._out else None

    def __iter__(self):
        return iter(self._out)


def reportable(rows=None, origin=None, changes=()):
    m = submap(pg_master(), rows=rows, origin=origin)
    m.state["changes"] = list(changes)

    @contextmanager
    def cursor(*_):
        yield TableCursor(m)
    m._cursor = cursor
    m._streaming = cursor
    return m


def u(key, yuid):
    return (key, "u", yuid, None)


def y(yuid, n=1):
    return (yuid, "y", None, n)


@pytest.mark.parametrize("rows, origin, state, asked, master, local", [
    ({KEY_IN: YUID_IN}, {KEY_IN: u(KEY_IN, YUID_IN)}, "same", True, YUID, YUID),
    ({KEY_IN: OTHER_IN}, {KEY_IN: u(KEY_IN, YUID_IN)}, "swapped", True, YUID, OTHER),
    ({KEY_IN: OTHER_IN}, {KEY_IN: u(KEY_IN, None)}, "added", True, None, OTHER),
    ({}, {KEY_IN: u(KEY_IN, YUID_IN)}, "removed", True, YUID, None),
    ({KEY_IN: YUID_IN}, {}, "unseen", False, None, YUID),
    ({}, {}, "unknown", False, None, None),
    ({}, {KEY_IN: u(KEY_IN, None)}, "same", True, None, None),     # neither has it
])
def test_the_standing_of_one_key(rows, origin, state, asked, master, local):
    m = reportable(rows, origin)
    got = m.standing(KEY)
    assert (got["state"], got["asked"], got["master_yuid"], got["local_yuid"]) == \
        (state, asked, master, local)
    assert got["master"] == "master"


def test_a_yuid_minted_here_or_copied_from_the_master():
    copied = reportable({KEY_IN: YUID_IN}, {KEY_IN: u(KEY_IN, YUID_IN), YUID_IN: y(YUID_IN)})
    assert copied.standing(KEY)["minted_here"] is False
    minted = reportable({KEY_IN: OTHER_IN}, {KEY_IN: u(KEY_IN, None)})
    assert minted.standing(KEY)["minted_here"] is True
    assert reportable({}, {}).standing(KEY)["minted_here"] is None


def test_looking_never_asks_the_master_or_writes():
    m = reportable({}, {})
    m.standing(KEY)
    assert m.master.store.calls == []
    assert all(sql.startswith("SELECT") for sql, _ in m.state["sql"])
    assert m.state["origin"] == {} and m.state["rows"] == {}


def test_the_change_trail_of_one_key():
    trail = [(1, T1, "merge", KEY_IN, YUID_IN, OTHER_IN),
             (2, T1, "set", f"aat:300000001##quaPerson", None, YUID_IN),
             (3, T2, "remint", KEY_IN, OTHER_IN, YUID_IN)]
    m = reportable({KEY_IN: YUID_IN}, {KEY_IN: u(KEY_IN, YUID_IN)}, trail)
    got = m.standing(KEY)["changes"]
    assert [(c["id"], c["op"], c["uri"], c["old_yuid"], c["new_yuid"]) for c in got] == [
        (1, "merge", KEY, YUID, OTHER), (3, "remint", KEY, OTHER, YUID)]
    sql, params = m.state["sql"][-1]
    assert sql.endswith("WHERE uri = %s ORDER BY id") and params == [KEY_IN]


def test_iter_changes_still_takes_since_and_ops_with_the_uri():
    m = reportable(changes=[])
    list(m.iter_changes(since=T1, ops=["merge"], uri=KEY))
    sql, params = m.state["sql"][-1]
    assert "ts >= %s AND op = ANY(%s) AND uri = %s" in sql
    assert params == [T1, ["merge"], KEY_IN]


# --- in the journey, lux show and the web page --------------------------------------


class Subsidiary:
    """A real installation's idmap with a subsidiary's `standing`."""

    master_name = "idmap"

    def __init__(self, idmap, standing):
        self.idmap = idmap
        self.answers = standing
        self.asked = []

    def __getattr__(self, name):
        return getattr(self.idmap, name)

    def standing(self, key):
        self.asked.append(key)
        return dict(self.answers.get(key) or {"master": "idmap", "asked": False,
                                              "master_yuid": None, "local_yuid": None,
                                              "minted_here": None, "state": "unknown",
                                              "changes": []})


def standing_of(state="swapped", **kw):
    return {"master": "idmap", "asked": True, "master_yuid": YUID, "local_yuid": OTHER,
            "minted_here": True, "state": state,
            "changes": [{"id": 4, "ts": T2, "op": "merge", "uri": KEY,
                         "old_yuid": YUID, "new_yuid": OTHER}], **kw}


@pytest.fixture
def installation(tmp_path, monkeypatch):
    from webui_fixtures import make_configs, seed_records, use_installation
    use_installation(monkeypatch, tmp_path)
    cfgs = make_configs(tmp_path, instantiate=True)
    return cfgs, seed_records(cfgs)


def test_the_journey_has_the_identitys_standing(installation):
    cfgs, seeded = installation
    key = cfgs.make_qua(seeded["aat"]["uri"], "Type")
    sub = Subsidiary(cfgs.get_idmap(), {key: standing_of()})
    j = records.Journey(cfgs, records.resolve(cfgs, seeded["aat"]["uri"]), idmap=sub).look()
    assert j["identity"]["key"] == key
    assert sub.asked == [key]
    assert j["subsidiary"] == dict(standing_of(), key=key)


def test_a_removed_mapping_is_found_without_an_identity(installation):
    cfgs, seeded = installation
    uri = "http://vocab.getty.edu/aat/300999999"
    removed = cfgs.make_qua(uri, "Place")
    sub = Subsidiary(cfgs.get_idmap(), {removed: standing_of("removed", local_yuid=None)})
    j = records.Journey(cfgs, records.resolve(cfgs, uri), idmap=sub).look()
    assert j["identity"] is None
    assert (j["subsidiary"]["key"], j["subsidiary"]["state"]) == (removed, "removed")


def test_no_subsidiary_section_for_a_plain_idmap_or_a_yuid(installation):
    cfgs, seeded = installation
    j = records.Journey(cfgs, records.resolve(cfgs, seeded["aat"]["uri"])).look()
    assert j["subsidiary"] is None
    sub = Subsidiary(cfgs.get_idmap(), {})
    j = records.Journey(cfgs, records.resolve(cfgs, seeded["aat"]["yuid"]), idmap=sub).look()
    assert j["subsidiary"] is None and sub.asked == []


def test_lux_show_prints_the_standing_and_the_trail(installation):
    cfgs, seeded = installation
    key = cfgs.make_qua(seeded["aat"]["uri"], "Type")
    sub = Subsidiary(cfgs.get_idmap(), {key: standing_of()})
    lines = show.summary_lines(records.Journey(cfgs, records.resolve(cfgs, seeded["aat"]["uri"]),
                                               idmap=sub).look())
    at = next(i for i, line in enumerate(lines) if line.lstrip().startswith("subsidiary"))
    assert lines[at].split(None, 1)[1] == (f"swapped: idmap said {YUID}, this map says {OTHER} "
                                           f"(minted here)")
    assert lines[at + 1].strip() == f"key {key}"
    assert lines[at + 2].strip() == f"2026-12-02 11:30:00 merge: {YUID} -> {OTHER}"
    never = show.subsidiary_text(dict(standing_of("unseen"), asked=False, minted_here=False))
    assert never == f"unseen: idmap said never asked, this map says {OTHER}"


def test_the_record_page_shows_the_standing(tmp_path, monkeypatch):
    pytest.importorskip("fastapi")
    from urllib.parse import urlencode
    from web_client import make_client
    from webui_fixtures import make_configs, seed_records
    client, state = make_client(tmp_path, monkeypatch, seed=False)
    seeded = seed_records(make_configs(Path(state.configs().config_dir), instantiate=True))
    state.reset()
    key = state.configs().make_qua(seeded["aat"]["uri"], "Type")
    real = state.idmap
    monkeypatch.setattr(state, "idmap", lambda: Subsidiary(real(), {key: standing_of()}))
    page = client.get("/records/show?" + urlencode({"q": seeded["aat"]["uri"]})).text
    assert "Subsidiary identity map, against idmap" in page
    assert f"this map says {OTHER} (minted here)" in page
    assert f"merge: {YUID} -&gt; {OTHER}" in page


# --- lux counts ---------------------------------------------------------------------


class Plain(AbstractMap):
    def __len__(self):
        return 5


class Sub(Plain):
    master_name = "idmap"

    def standing(self, key):
        raise AssertionError("counts asks nothing of the map")


class MapConfigs:
    def __init__(self):
        self.map_stores = {"idmap": {"name": "idmap", "store": Plain()},
                           "idmap_sam": {"name": "idmap_sam", "store": Sub()}}


def test_counts_marks_a_subsidiary_map(capsys):
    cfgs = MapConfigs()
    data = counts.counts_data(cfgs, maps=["idmap", "idmap_sam"])
    assert [r["master"] for r in data["maps"]["rows"]] == [None, "idmap"]
    _, map_sec, _ = counts.sections(data)
    counts.render_plain(None, map_sec, None)
    assert capsys.readouterr().out.splitlines() == [
        "idmap: ~5", "idmap_sam (subsidiary of idmap): ~5", "Total map records: ~10"]


# --- lux idmap-report ---------------------------------------------------------------


class ReportStore:
    table = "idmap_sam"
    master_name = "idmap"

    def __init__(self):
        self.calls = []

    def divergence_summary(self):
        return {"swapped": 3, "added": 1, "removed": 0, "unseen": 0, "uris_asked": 1200,
                "master_misses": 40, "classes_copied": 300, "yuids_minted_here": 2,
                "logged": 9}

    def iter_divergence(self):
        yield {"kind": "swapped", "uri": KEY, "master_yuid": YUID, "local_yuid": OTHER}
        yield {"kind": "added", "uri": f"{AAT}1\t2", "master_yuid": None, "local_yuid": OTHER}

    def iter_changes(self, since=None, ops=None):
        self.calls.append((since, ops))
        yield {"id": 1, "ts": T1, "op": "merge", "uri": KEY, "old_yuid": YUID, "new_yuid": OTHER}

    def standing(self, key):
        pass


class ReportConfigs:
    idmap_name = "idmap_sam"

    def __init__(self, store=None):
        self.store = store or ReportStore()
        self.map_stores = {"idmap_sam": {"name": "idmap_sam", "store": self.store},
                           "idmap": {"name": "idmap", "store": Plain()}}


def report(cfgs, *rest):
    return idmap_report.CommandHandler(cfgs).process(Namespace(command="idmap-report"),
                                                     list(rest))


def test_the_summary_of_the_configured_idmap(capsys):
    s = report(ReportConfigs())
    assert s["swapped"] == 3
    assert capsys.readouterr().out.splitlines() == [
        "idmap_sam: subsidiary identity map in idmap_sam (master: idmap)",
        "  copied in : 1,200 URIs asked (40 unknown to the master), 300 classes",
        "  diverged  : 3 swapped, 1 added, 0 removed",
        "  new YUIDs : 2",
        "  logged    : 9 changes"]


def test_diff_as_tsv(capsys):
    assert report(ReportConfigs(), "--diff") == 2
    out = capsys.readouterr().out.splitlines()
    assert out[0] == "kind\turi\tmaster_yuid\tlocal_yuid"
    assert out[1] == f"swapped\t{KEY}\t{YUID}\t{OTHER}"
    # a tab in a value would shift the columns
    assert out[2] == f"added\t{AAT}1 2\t\t{OTHER}"
    assert report(ReportConfigs(), "--diff", "--kind", "added") == 1


def test_changes_to_a_file(tmp_path, capsys):
    cfgs = ReportConfigs()
    out = tmp_path / "trail.tsv"
    assert report(cfgs, "--changes", "--since", "2026-12-01", "--op", "merge", "--op", "remint",
                  "--out", str(out)) == 1
    assert cfgs.store.calls == [("2026-12-01", ["merge", "remint"])]
    assert out.read_text().splitlines() == [
        "id\tts\top\turi\told_yuid\tnew_yuid",
        f"1\t2026-12-01 10:00:00\tmerge\t{KEY}\t{YUID}\t{OTHER}"]
    assert capsys.readouterr().out.strip() == f"1 changes -> {out}"


@pytest.mark.parametrize("rest, match", [
    (["--map", "nope"], "No map called 'nope'"),
    (["--map", "idmap"], "'idmap' is not a subsidiary identity map"),
    (["--diff", "--changes"], "ask for one"),
    (["--kind", "added"], "--kind applies to --diff"),
    (["--since", "2026-01-01"], "apply to --changes"),
    (["--op", "merge", "--diff"], "apply to --changes"),
    (["--out", "x.tsv"], "--out writes --diff or --changes"),
])
def test_refused(rest, match):
    with pytest.raises(ValueError, match=match):
        report(ReportConfigs(), *rest)


def test_listed_with_the_stores_commands():
    from lux_pipeline.cli.help import list_commands
    from lux_pipeline.cli._introspect import groups
    assert "idmap-report" in groups()["stores"]
    assert dict(list_commands())["idmap-report"].startswith("Report on a subsidiary identity map")
