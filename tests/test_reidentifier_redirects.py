"""The reidentifier redirects references to replaced Getty ids, as
reconcile's reference walk does.

Reconcile redirects a reference to a replaced AAT / ULAN / TGN id
(`getty_replacement_uris`) only in its own copy of the record, so it fetches
and identifies the replacement. The recordcache, which merge reads, still
names the old id, which has no YUID: until 2026-12 `Reidentifier.redirects`
was an empty dict nothing filled, so such a reference lost its id at merge.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.process.reidentifier import Reidentifier

OLD = "http://vocab.getty.edu/aat/300281837"
NEW = "http://vocab.getty.edu/aat/300140808"
NEW_YUID = "https://lux.test/data/concept/new"
OLD_YUID = "https://lux.test/data/concept/old"
REC_YUID = "https://lux.test/data/object/o1"
TOKEN = "__20261201__"


class StubConfigs:
    internal_uri = "https://lux.test/data/"
    internal = {}
    globals = {}
    globals_cfg = {}
    do_not_reidentify = []
    debug_reconciliation = False
    ok_record_types = {"Type": "concept", "HumanMadeObject": "object"}

    def __init__(self, data_dir):
        self.data_dir = data_dir

    def make_qua(self, recid, typ):
        if "##qua" in recid:
            return recid
        if typ not in self.ok_record_types:
            raise ValueError(f"Unknown type: {typ}")
        return f"{recid}##qua{typ}"


class IdMap:
    def __init__(self, data):
        self.data = data
        self.gets = 0

    def __getitem__(self, key):
        self.gets += 1
        return self.data.get(key)

    def get_multi(self, keys, chunk=1000):
        return {k: self.data.get(k) for k in keys}


IDMAP = {
    "http://int/o1##quaHumanMadeObject": REC_YUID,
    REC_YUID: {"http://int/o1##quaHumanMadeObject", TOKEN},
    f"{NEW}##quaType": NEW_YUID,
}


def write_redirects(path, rows=((OLD, NEW),)):
    path.write_text(json.dumps({
        "head": {"vars": ["from", "to"]},
        "results": {"bindings": [{"from": {"type": "uri", "value": f}, "to": {"type": "uri", "value": t}}
                                 for f, t in rows]}}))


def a_record(ref=OLD):
    return {"data": {
        "id": "http://int/o1",
        "type": "HumanMadeObject",
        "classified_as": [{"id": ref, "type": "Type", "_label": "a concept"}],
    }, "identifier": "o1"}


def test_the_replaced_ids_are_read(tmp_path):
    write_redirects(tmp_path / "getty_replacement_uris.json")
    assert Reidentifier(StubConfigs(str(tmp_path)), IdMap(IDMAP)).redirects == {OLD: NEW}


def test_without_the_file_nothing_is_redirected(tmp_path):
    assert Reidentifier(StubConfigs(str(tmp_path)), IdMap(IDMAP)).redirects == {}


def test_a_configuration_without_a_data_directory_has_none():
    class NoDir(StubConfigs):
        def __init__(self):
            pass
    assert Reidentifier(NoDir(), IdMap(IDMAP)).redirects == {}


def test_a_reference_to_a_replaced_id_gets_the_replacement_yuid(tmp_path):
    write_redirects(tmp_path / "getty_replacement_uris.json")
    idmap = IdMap(IDMAP)
    r = Reidentifier(StubConfigs(str(tmp_path)), idmap)
    out = r.reidentify(a_record())
    ref = out["data"]["classified_as"][0]
    assert ref["id"] == NEW_YUID
    # an AAT reference keeps its Getty URI as an equivalent: the replacement's
    assert ref["equivalent"] == [{"id": NEW, "type": "Type", "_label": "a concept"}]
    # the prefetch asked for the redirected key, so nothing fell through
    assert r.batch_misses == 0 and idmap.gets == 0


def test_without_the_redirect_the_reference_loses_its_id(tmp_path):
    """What merge did before: the old id has no YUID."""
    r = Reidentifier(StubConfigs(str(tmp_path)), IdMap(IDMAP))
    ref = r.reidentify(a_record())["data"]["classified_as"][0]
    assert "id" not in ref


def test_the_record_itself_is_not_redirected(tmp_path):
    """Reconcile redirects references, never the record it walks; a record
    stored under a replaced id is identified under that id."""
    write_redirects(tmp_path / "getty_replacement_uris.json")
    idmap = IdMap({f"{OLD}##quaType": OLD_YUID, OLD_YUID: {f"{OLD}##quaType", TOKEN},
                   f"{NEW}##quaType": NEW_YUID})
    r = Reidentifier(StubConfigs(str(tmp_path)), idmap)
    out = r.reidentify({"data": {"id": OLD, "type": "Type"}, "identifier": "300281837"})
    assert out["data"]["id"] == OLD_YUID
    assert r.batch_misses == 0 and idmap.gets == 0
