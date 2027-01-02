"""`BotEdits` (lux_pipeline/artifacts/wikidata.py): a bot's edits to one
property, read whole once and then only what is new. Wikidata's API is a
stub that answers as it does: by time, 2 edits at once."""

import json

import pytest

from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.wikidata import BotEdits
from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.process.network import wikidata as wikidata_api
from webui_fixtures import make_configs

NAME = "wikidata_lux_id_edits"
RECORD = {"name": NAME, "type": "artifact",
          "generatorClass": "lux_pipeline.artifacts.wikidata.BotEdits",
          "files": [f"{NAME}.tsv.gz"], "users": ["YaleLuxBot"], "property": "P13591"}


def edit(n, second, item, comment):
    return {"revid": n, "timestamp": f"2025-06-05T14:08:{second:02d}Z", "title": item,
            "comment": comment}


def add(n, second, item, value):
    return edit(n, second, item, f"/* wbcreateclaim-create:1| */ [[Property:P13591]]: {value}")


FIRST = [add(1, 1, "Q1", "person/a"), add(2, 2, "Q2", "person/b"),
         edit(3, 3, "Q9", "/* wbsetlabel-set:1|en */ Sam Smith"), add(4, 5, "Q3", "place/c")]
LATER = [add(5, 5, "Q4", "place/d"),              # the same second as the last one read
         edit(6, 9, "Q1", "/* wbremoveclaims-remove:1| */ [[Property:P13591]]: person/a")]


class Answer:
    def __init__(self, js=None, status=200, headers=()):
        self.status_code, self.headers = status, dict(headers)
        self.js, self.text = js, json.dumps(js)

    def json(self):
        if self.js is None:
            raise ValueError("not JSON")
        return self.js


class Api:
    """Stands in for `requests.Session`."""

    def __init__(self, edits):
        self.edits, self.asked, self.refuse, self.headers = edits, [], [], {}

    def __call__(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def get(self, url, params, timeout, **kw):
        if self.refuse:
            return self.refuse.pop(0)
        self.asked.append(params)
        found = [e for e in self.edits if e.get("user", "YaleLuxBot") == params["ucuser"] and e["timestamp"] >= params.get("ucstart", "")]
        at = int(params.get("uccontinue", 0))
        js = {"query": {"usercontribs": found[at:at + 2]}}
        if at + 2 < len(found):
            js["continue"] = {"uccontinue": str(at + 2), "continue": "-||"}
        return Answer(js)


@pytest.fixture
def api(monkeypatch):
    api = Api(list(FIRST))
    api.waits = []
    monkeypatch.setattr(wikidata_api.requests, "Session", api)
    monkeypatch.setattr(wikidata_api.time, "sleep", api.waits.append)
    return api


@pytest.fixture
def cfgs(tmp_path):
    return make_configs(tmp_path)


def make(cfgs, **record):
    cfgs.artifacts[NAME] = {**RECORD, **record}
    entry = cfgs.artifacts_cache.artifact(NAME).make()
    return entry, [tuple(r) for r in BotEdits.read(cfgs.artifacts_cache.artifact(NAME).path())]


def test_the_first_make_reads_every_edit(cfgs, api):
    entry, rows = make(cfgs)
    assert rows == [("1", "2025-06-05T14:08:01Z", "Q1", "wbcreateclaim-create", "person/a"),
                    ("2", "2025-06-05T14:08:02Z", "Q2", "wbcreateclaim-create", "person/b"),
                    ("4", "2025-06-05T14:08:05Z", "Q3", "wbcreateclaim-create", "place/c")]
    assert entry["from"] == {"users": ["YaleLuxBot"], "property": "P13591",
                             "last": "2025-06-05T14:08:05Z", "added": 3, "other": 1}
    assert len(api.asked) == 2 and api.waits and 5 < api.waits[0] <= 6     # 10 a minute


def test_later_makes_ask_only_for_what_is_new(cfgs, api):
    _, before = make(cfgs)
    api.edits += LATER
    api.asked.clear()
    entry, rows = make(cfgs)
    assert [p["ucstart"] for p in api.asked] == ["2025-06-05T14:08:05Z"] * 2
    assert rows == before + [
        ("5", "2025-06-05T14:08:05Z", "Q4", "wbcreateclaim-create", "place/d"),
        ("6", "2025-06-05T14:08:09Z", "Q1", "wbremoveclaims-remove", "person/a")]
    assert entry["from"]["added"] == 2
    assert make(cfgs)[1] == rows                    # nothing new, nothing twice


def test_it_carries_on_from_a_file_made_on_another_machine(cfgs, api, tmp_path):
    _, before = make(cfgs)
    other = make_configs(tmp_path / "other")
    other.artifacts[NAME] = RECORD
    other.artifacts_cache.artifact(NAME).stand_in(
        {RECORD["files"][0]: cfgs.artifacts_cache.artifact(NAME).path()})
    api.edits += LATER
    api.asked.clear()
    entry, rows = make(other)
    assert all("ucstart" in p for p in api.asked)
    assert rows[:3] == before and len(rows) == 5
    assert not entry.get("stand_in")


def test_every_account_it_ran_as_in_the_order_things_happened(cfgs, api):
    make(cfgs)
    api.edits.append({**add(9, 2, "Q8", "person/z"), "user": "Operator"})
    _, rows = make(cfgs, users=["YaleLuxBot", "Operator"])      # another account: all again
    assert [r[0] for r in rows] == ["1", "2", "9", "4"]


def test_another_property_starts_again(cfgs, api):
    make(cfgs)
    api.edits.append(edit(7, 9, "Q1", "/* wbcreateclaim-create:1| */ [[Property:P1]]: x"))
    _, rows = make(cfgs, property="P1", maxShrink=1)
    assert [r[-1] for r in rows] == ["x"]


def test_it_waits_as_long_as_wikidata_asks(cfgs, api):
    api.refuse = [Answer(status=429, headers={"Retry-After": "40"}), Answer(status=200)]
    make(cfgs)
    assert [w for w in api.waits if w in (40, 10)] == [40, 10]


def test_giving_up_leaves_the_published_file(cfgs, api):
    _, before = make(cfgs)
    api.refuse = [Answer(status=429)] * wikidata_api.WikidataApi.ATTEMPTS
    with pytest.raises(ArtifactError, match="answered 429"):
        cfgs.artifacts_cache.artifact(NAME).make()
    assert [tuple(r) for r in BotEdits.read(cfgs.artifacts_cache.artifact(NAME).path())] == before


def test_a_summary_is_not_the_value_and_a_plans_edit_is_marked(cfgs, api):
    api.edits[:] = [add(1, 1, "Q1", "person/a, the Yale LUX record of this item #luxplan"),
                    edit(2, 2, "Q2", "/* wbremoveclaims-remove:1| */ [[Property:P13591]]: "
                                     "person/b, not this item's record #luxplan"),
                    add(3, 3, "Q3", "person/c, put in by hand")]
    _, rows = make(cfgs)
    assert [r[2:] for r in rows] == [("Q1", "wbcreateclaim-create#luxplan", "person/a"),
                                     ("Q2", "wbremoveclaims-remove#luxplan", "person/b"),
                                     ("Q3", "wbcreateclaim-create", "person/c")]
    assert [BotEdits.planned(r[3]) for r in rows] == [True, True, False]


def test_the_record():
    def problems(**kw):
        return " ".join(ArtifactCheck(NAME, {**RECORD, **kw}).own_problems())
    assert problems() == problems(perMinute=200, userAgent="x (https://example.org)") == ""
    assert "perMinute" in problems(perMinute=1000)
    assert "users should be a list" in problems(users="YaleLuxBot")
    assert "property should be" in problems(property="LUX")
    assert ".tsv.gz" in problems(files=["x.csv"])


@pytest.mark.parametrize("url, ok", [
    (None, True),
    ("https://www.wikidata.org/w/api.php", True),
    ("https://test.wikidata.org/w/api.php", True),
    ("https://wikidata.org/w/api.php", True),
    ("http://www.wikidata.org/w/api.php", False),
    ("https://evil.example/w/api.php", False),
    ("https://wikidata.org.evil.example/w/api.php", False),
    ("https://evilwikidata.org/w/api.php", False),
    ("https://user@www.wikidata.org/w/api.php", False),
    ("www.wikidata.org/w/api.php", False),
    (3, False),
])
def test_the_edits_come_only_from_wikidata(url, ok):
    found = " ".join(ArtifactCheck(NAME, {**RECORD, **({} if url is None else {"api": url})})
                     .own_problems())
    assert ("api should be Wikidata's API" not in found) is ok


def test_a_make_from_another_api_is_refused_before_asking(cfgs, api):
    with pytest.raises(ArtifactError, match="is not Wikidata's API"):
        make(cfgs, api="https://evil.example/w/api.php")
    assert not api.asked
