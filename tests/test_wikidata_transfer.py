"""`WikidataTransfer` and the writing half of `WikidataApi`
(lux_pipeline/process/network/wikidata.py). Nothing here reaches Wikidata:
the API is a stub that keeps items and answers edits as Wikibase does, and
the session under `WikidataApi` a stub of `requests.Session`."""

import json
import os

import pytest

from lux_pipeline.process.network import wikidata
from lux_pipeline.process.network.base import transfer_for
from lux_pipeline.process.network.wikidata import (WIKIDATA, WikidataApi, WikidataApiError,
                                                   WikidataTransfer)

P = "P13591"
A, B, C = "person/a", "person/b", "person/c"
K = "concept/k"
SUMMARIES = {"add": "added #luxplan", "replace": "replaced #luxplan", "remove": "removed #luxplan"}


def kind(value):
    return value.split("/")[0]


class Api:
    """Items as Wikibase keeps them; `edit` answers as it does."""

    def __init__(self, **items):
        self.items = {q: {"rev": 10, "values": {v: (f"{q}${v}", rank) for v, rank in vals}}
                      for q, vals in items.items()}
        self.deleted, self.redirects, self.edits, self.errors = set(), {}, [], {}

    def entities(self, ids, props=None):
        assert props == "info|claims" and len(ids) <= WikidataApi.BATCH
        out = {}
        for q in ids:
            if q in self.deleted:
                out[q] = None
            elif q in self.redirects:
                out[q] = {"id": self.redirects[q]}
            else:
                item = self.items.setdefault(q, {"rev": 10, "values": {}})
                out[q] = {"id": q, "lastrevid": item["rev"], "claims": {P: [
                    {"id": guid, "rank": rank,
                     "mainsnak": {"datavalue": {"value": v}}}
                    for v, (guid, rank) in item["values"].items()]}}
        return out

    def edit(self, params):
        self.edits.append(params)
        error = self.errors.pop(len(self.edits), None)
        if error:
            raise WikidataApiError(f"api: {error}", {"code": error})
        if params["action"] == "wbcreateclaim":
            q, value = params["entity"], json.loads(params["value"])
            item = self.items[q]
            assert params["baserevid"] == item["rev"]
            item["values"][value] = (f"{q}${value}", "normal")
        else:
            q = params["claim"].split("$")[0]
            item = self.items[q]
            old = next(v for v, (g, _) in item["values"].items() if g == params["claim"])
            del item["values"][old]
            if params["action"] == "wbsetclaimvalue":
                item["values"][json.loads(params["value"])] = (params["claim"], "normal")
        item["rev"] += 1
        return {"pageinfo": {"lastrevid": item["rev"]}, "claim": {"id": f"{q}$new"}}


def values(api, q):
    return set(api.items[q]["values"])


def transfer(api, tmp_path):
    t = WikidataTransfer(credentials=str(tmp_path / "none.json"))
    t.api = api
    t.paces = []
    t.connect = lambda per_minute=None: t.paces.append(per_minute) or api
    return t


def send(t, rows, tmp_path, **kw):
    log = tmp_path / "w0.edits"
    made = t.upload("plan.tsv", WIKIDATA, lambda **k: None, "test", rows=rows, prop=P,
                    summaries=SUMMARIES, kind=kind, per_minute=30, log_path=str(log), **kw)
    lines = [tuple(x.split("\t")) for x in log.read_text().splitlines()]
    log.unlink()
    return made, lines


# --- where it goes ------------------------------------------------------------

def test_wikidata_is_a_destination():
    assert isinstance(transfer_for("https://www.wikidata.org/"), WikidataTransfer)
    with pytest.raises(ValueError, match="only s3:// and https://www.wikidata.org/"):
        transfer_for("https://example.org/")


# --- the credentials ------------------------------------------------------------

def test_the_credentials_are_a_private_file_of_both(tmp_path):
    path = tmp_path / "wikidata-bot.json"
    t = WikidataTransfer(credentials=str(path))
    with pytest.raises(RuntimeError, match="no Wikidata credentials.*chmod 600"):
        t.credentials()
    path.write_text(json.dumps({"username": "Bot@lux", "password": "secret"}))
    os.chmod(path, 0o644)
    with pytest.raises(RuntimeError, match="can be read by others"):
        t.credentials()
    os.chmod(path, 0o600)
    assert t.credentials() == ("Bot@lux", "secret")
    path.write_text(json.dumps({"user": "Bot@lux"}))
    with pytest.raises(RuntimeError, match="not the Wikidata credentials") as e:
        t.credentials()
    assert "secret" not in str(e.value)


def test_they_are_in_lux_home_by_default(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    assert WikidataTransfer().credentials_path == str(tmp_path / ".lux" / "wikidata-bot.json")


def test_writable_is_a_bot_that_can_edit(tmp_path):
    t = WikidataTransfer(credentials=str(tmp_path / "none.json"))
    assert "no Wikidata credentials" in t.check_writable(WIKIDATA)
    rights = []

    class Info:
        def ask(self, params):
            assert params["meta"] == "userinfo"
            return {"query": {"userinfo": {"name": "Bot", "rights": rights}}}
    t.connect = lambda per_minute=None: Info()
    assert t.check_writable(WIKIDATA) == f"Bot has not the right to edit or bot on {wikidata.API}"
    rights += ["edit", "bot"]
    assert t.check_writable(WIKIDATA) is None


# --- what to do with a row ------------------------------------------------------------

LEAVING = frozenset()


@pytest.mark.parametrize("row, on_item, leaving, decision", [
    (("Q1", "add", "", A), {}, LEAVING, ("edit", None)),
    (("Q1", "add", "", A), {A: ("g", "normal")}, LEAVING, ("done", "there already")),
    (("Q1", "add", "", A), {B: ("g", "normal")}, LEAVING,
     ("skip", "the item has another person value now")),
    (("Q1", "add", "", A), {B: ("g", "normal")}, {B}, ("edit", None)),
    (("Q1", "add", "", A), {K: ("g", "normal")}, LEAVING, ("edit", None)),
    (("Q1", "replace", B, A), {B: ("g", "normal")}, LEAVING, ("edit", "g")),
    (("Q1", "replace", B, A), {A: ("g", "normal")}, LEAVING, ("done", "replaced already")),
    (("Q1", "replace", B, A), {B: ("g", "deprecated")}, LEAVING,
     ("skip", f"{B} has been deprecated since")),
    (("Q1", "replace", B, A), {}, LEAVING, ("skip", "changed since the plan")),
    (("Q1", "replace", B, A), {C: ("g", "normal")}, LEAVING, ("skip", "changed since the plan")),
    (("Q1", "remove", B, ""), {B: ("g", "normal")}, LEAVING, ("edit", "g")),
    (("Q1", "remove", B, ""), {}, LEAVING, ("done", "gone already")),
])
def test_decide(row, on_item, leaving, decision):
    assert WikidataTransfer.decide(row, on_item, leaving, kind) == decision


# --- editing ------------------------------------------------------------------------

def test_each_action_is_its_edit_and_sent_again_nothing(tmp_path):
    api = Api(Q2=[(B, "normal")], Q3=[(C, "normal")])
    t = transfer(api, tmp_path)
    rows = [("Q1", "add", "", A, "new"), ("Q2", "replace", B, A, "dead"),
            ("Q3", "remove", C, "", "dead")]
    made, log = send(t, rows, tmp_path)
    assert made == (3, 0) and t.paces == [30]
    assert (values(api, "Q1"), values(api, "Q2"), values(api, "Q3")) == ({A}, {A}, set())
    add, replace, remove = api.edits
    assert add == {"action": "wbcreateclaim", "entity": "Q1", "property": P, "snaktype": "value",
                   "value": json.dumps(A), "baserevid": 10, "summary": SUMMARIES["add"]}
    assert (replace["action"], replace["claim"], replace["value"]) == (
        "wbsetclaimvalue", f"Q2${B}", json.dumps(A))
    assert (remove["action"], remove["claim"], remove["summary"]) == (
        "wbremoveclaims", f"Q3${C}", SUMMARIES["remove"])
    assert [line[4:] for line in log] == [("made", "11")] * 3
    assert log[0][:4] == ("Q1", "add", "", A)
    # the same rows again: all made already
    assert send(t, rows, tmp_path)[0] == (0, 0) and len(api.edits) == 3


def test_one_items_rows_follow_each_other(tmp_path):
    # a record that changed class: its old value out, the new one in
    api = Api(Q1=[(B, "normal"), (K, "normal")])
    t = transfer(api, tmp_path)
    made, log = send(t, [("Q1", "remove", B, "", "other_record"),
                         ("Q1", "replace", K, A, "dead")], tmp_path)
    assert made == (2, 0) and values(api, "Q1") == {A}
    assert [e["baserevid"] for e in api.edits] == [10, 11]


def test_a_deleted_or_redirected_item_is_skipped(tmp_path):
    api = Api()
    api.deleted.add("Q1")
    api.redirects["Q2"] = "Q20"
    made, log = send(transfer(api, tmp_path), [("Q1", "add", "", A, "new"),
                                               ("Q2", "add", "", B, "new")], tmp_path)
    assert made == (0, 0) and not api.edits
    assert [line[4:] for line in log] == [("skipped", "deleted"), ("skipped", "redirected to Q20")]


def test_an_edit_conflict_skips_the_rest_of_the_item(tmp_path):
    api = Api(Q1=[(B, "normal"), (K, "normal")])
    api.errors[1] = "editconflict"
    made, log = send(transfer(api, tmp_path), [("Q1", "remove", B, "", "other_record"),
                                               ("Q1", "remove", K, "", "dead"),
                                               ("Q2", "add", "", A, "new")], tmp_path)
    assert made == (1, 0) and values(api, "Q2") == {A}
    assert [line[4] for line in log] == ["skipped", "skipped", "made"]


def test_a_failed_edit_is_counted_and_the_rest_go_on(tmp_path):
    api = Api()
    api.errors[1] = "modification-failed"
    with pytest.raises(RuntimeError, match="1 edit\\(s\\) failed; each is a line of"):
        send(transfer(api, tmp_path), [("Q1", "add", "", A, "new"),
                                       ("Q2", "add", "", B, "new")], tmp_path)
    assert values(api, "Q2") == {B}


def test_each_rows_outcome_is_tallied_even_when_an_edit_fails(tmp_path):
    api = Api(Q3=[(A, "normal")])
    api.deleted.add("Q4")
    api.errors[2] = "modification-failed"
    tally = {"edits made": 5}                            # an earlier upload's
    with pytest.raises(RuntimeError, match="1 edit\\(s\\) failed"):
        send(transfer(api, tmp_path), [("Q1", "add", "", A, "new"), ("Q2", "add", "", B, "new"),
                                       ("Q3", "add", "", A, "new"), ("Q4", "add", "", B, "new")],
             tmp_path, tally=tally)
    assert tally == {"edits made": 6, "edits done already": 1, "rows skipped": 1,
                     "edits failed": 1}


def test_a_dry_run_reads_and_decides_but_logs_in_to_nothing_and_edits_nothing(tmp_path):
    api = Api(Q2=[(B, "normal")], Q3=[(C, "normal")], Q5=[(A, "normal")],
              Q6=[(B, "normal"), (K, "normal")])
    api.deleted.add("Q4")
    t = transfer(api, tmp_path)
    t.connect = lambda per_minute=None: pytest.fail("a dry run logs in to nothing")
    api.edit = lambda params: pytest.fail("a dry run edits nothing")
    tally = {}
    rows = [("Q1", "add", "", A, "new"), ("Q2", "replace", B, A, "dead"),
            ("Q3", "remove", C, "", "dead"), ("Q4", "add", "", B, "new"),
            ("Q5", "add", "", A, "new"),
            # one item's rows follow each other, as if the first were made
            ("Q6", "remove", B, "", "other_record"), ("Q6", "replace", K, A, "dead"),
            ("Q6", "add", "", A, "new")]
    made, log = send(t, rows, tmp_path, tally=tally, dry_run=True)
    assert made == (0, 0)
    assert [line[4:] for line in log] == [
        ("would", ""), ("would", f"Q2${B}"), ("would", f"Q3${C}"), ("skipped", "deleted"),
        ("done", "there already"), ("would", f"Q6${B}"), ("would", f"Q6${K}"),
        ("done", "there already")]
    assert tally == {"edits it would make": 5, "edits done already": 2, "rows skipped": 1}
    assert (values(api, "Q2"), values(api, "Q3"), values(api, "Q6")) == ({B}, {C}, {B, K})


def test_a_dry_run_reads_with_a_client_that_never_logged_in(tmp_path, monkeypatch):
    t = WikidataTransfer(credentials=str(tmp_path / "none.json"))
    api = Api(Q1=[])
    made = []
    monkeypatch.setattr(wikidata, "WikidataApi",
                        lambda url, agent, per_minute: made.append(per_minute) or api)
    send(t, [("Q1", "add", "", A, "new")], tmp_path, dry_run=True)
    assert made == [30] and t.api is api and not api.edits


@pytest.mark.parametrize("code", ["assertbotfailed", "badtoken", "blocked"])
def test_a_login_that_will_not_do_stops_at_once(tmp_path, code):
    api = Api()
    api.errors[1] = code
    t = transfer(api, tmp_path)
    with pytest.raises(RuntimeError, match="nothing more is edited"):
        t.upload("plan.tsv", WIKIDATA, lambda **k: None, "test", prop=P, summaries=SUMMARIES,
                 kind=kind, rows=[("Q1", "add", "", A, "new"), ("Q2", "add", "", B, "new")])
    assert len(api.edits) == 1


def test_rows_of_another_action_are_refused(tmp_path):
    t = transfer(Api(), tmp_path)
    with pytest.raises(ValueError, match="actions merge"):
        t.upload("plan.tsv", WIKIDATA, lambda **k: None, "test", rows=[("Q1", "merge", "", A)],
                 prop=P, summaries=SUMMARIES)


def test_items_are_read_fifty_at_a_time(tmp_path):
    api, asked = Api(), []
    real = api.entities
    api.entities = lambda ids, props=None: asked.append(len(ids)) or real(ids, props)
    rows = [(f"Q{n}", "add", "", A, "new") for n in range(1, 121)]
    assert send(transfer(api, tmp_path), rows, tmp_path)[0] == (120, 0)
    assert asked == [50, 50, 20]


# --- the API's writing half -------------------------------------------------------------

class Answer:
    def __init__(self, js, status=200, headers=()):
        self.status_code, self.headers, self.js = status, dict(headers), js
        self.text = json.dumps(js)

    def json(self):
        return self.js


class Session:
    """Stands in for `requests.Session`: answers in turn, keeping what was asked."""

    def __init__(self, *answers):
        self.answers, self.asked, self.headers = list(answers), [], {}

    def get(self, url, params=None, timeout=None, **kw):
        self.asked.append(("GET", params))
        return self.answers.pop(0)

    def post(self, url, data=None, timeout=None, **kw):
        self.asked.append(("POST", data))
        return self.answers.pop(0)


@pytest.fixture
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(wikidata.time, "sleep", slept.append)
    return slept


def api_with(*answers):
    api = WikidataApi(per_minute=6000)
    api.session = Session(*answers)
    return api


def test_login_takes_the_edit_token_and_sends_the_password_in_the_body(no_sleep):
    api = api_with(Answer({"query": {"tokens": {"logintoken": "L"}}}),
                   Answer({"login": {"result": "Success"}}),
                   Answer({"query": {"tokens": {"csrftoken": "T"}}}))
    assert api.login("Bot@lux", "secret").csrf == "T"
    method, data = api.session.asked[1]
    assert method == "POST" and data["lgpassword"] == "secret" and data["lgtoken"] == "L"
    refused = api_with(Answer({"query": {"tokens": {"logintoken": "L"}}}),
                       Answer({"login": {"result": "Failed", "reason": "Incorrect password"}}))
    with pytest.raises(WikidataApiError, match="Incorrect password"):
        refused.login("Bot@lux", "wrong")


def test_an_edit_asserts_the_bot_and_needs_a_login(no_sleep):
    api = api_with(Answer({"success": 1}))
    with pytest.raises(WikidataApiError, match="not logged in"):
        api.edit({"action": "wbcreateclaim"})
    api.csrf = "T"
    assert api.edit({"action": "wbcreateclaim"}) == {"success": 1}
    sent = api.session.asked[0][1]
    assert (sent["token"], sent["assert"], sent["bot"], sent["maxlag"]) == ("T", "bot", 1, 5)


def test_post_asks_again_only_when_nothing_was_done(no_sleep):
    api = api_with(Answer({"error": {"code": "ratelimited", "info": "slow down"}},
                          headers={"Retry-After": "7"}),
                   Answer({}, status=503),
                   Answer({"success": 1}))
    assert api.post({"action": "x"}) == {"success": 1}
    assert [s for s in no_sleep if s >= 1] == [7, 10]       # the rest are its pace
    api = api_with(Answer({"error": {"code": "modification-failed", "info": "no"}}))
    with pytest.raises(WikidataApiError, match="modification-failed") as e:
        api.post({"action": "x"})
    assert e.value.error["code"] == "modification-failed" and len(api.session.asked) == 1


def lag(info="Waiting for wdqs1018: 12.4 seconds lagged."):
    return Answer({"error": {"code": "maxlag", "info": info}}, headers={"Retry-After": "5"})


def test_a_lag_is_waited_out_and_not_an_attempt(no_sleep, caplog):
    api = api_with(*[lag()] * (WikidataApi.ATTEMPTS * 3), Answer({"success": 1}))
    with caplog.at_level("INFO", logger="lux_pipeline"):
        assert api.post({"action": "x"}) == {"success": 1}
    assert no_sleep.count(5) >= WikidataApi.ATTEMPTS * 3
    assert "WARNING" not in [r.levelname for r in caplog.records]
    lines = [r.getMessage() for r in caplog.records]
    assert sum("lagged (Waiting for wdqs1018" in m for m in lines) == 1
    assert any("no longer lagged, after 1m 30s" in m for m in lines)
    # hours of query service lag are common: a run sits them out
    assert WikidataApi.LAG_WAIT == 6 * 3600 and any("up to 6 hour(s)" in m for m in lines)


def test_a_lag_that_comes_and_goes_is_said_once(no_sleep, caplog):
    api = api_with(*[lag(), Answer({"success": 1})] * 5)
    with caplog.at_level("INFO", logger="lux_pipeline"):
        for _ in range(5):
            api.post({"action": "x"})
    assert sum("lagged (" in r.getMessage() for r in caplog.records) == 1
    assert not any("no longer lagged" in r.getMessage() for r in caplog.records)


def test_an_hour_of_lag_stops_the_run(no_sleep, monkeypatch, tmp_path):
    monkeypatch.setattr(WikidataApi, "LAG_WAIT", 20)
    api = api_with(*[lag()] * 10)
    with pytest.raises(WikidataApiError, match="maxlag.*lagged for 0 minutes") as e:
        api.post({"action": "x"})
    assert e.value.error["code"] == "maxlag" and len(api.session.asked) == 5
    stub = Api()
    stub.errors[1] = "maxlag"
    with pytest.raises(RuntimeError, match="nothing more is edited"):
        send(transfer(stub, tmp_path), [("Q1", "add", "", A, "new"), ("Q2", "add", "", B, "new")],
             tmp_path)
    assert len(stub.edits) == 1


def test_retry_after_has_a_ceiling(no_sleep, monkeypatch):
    huge = {"Retry-After": "99999999"}
    api = api_with(Answer({"error": {"code": "ratelimited", "info": "slow down"}}, headers=huge),
                   Answer({"success": 1}))
    assert api.post({"action": "x"}) == {"success": 1}
    assert max(no_sleep) == WikidataApi.MAX_WAIT == 3600
    no_sleep.clear()
    api = api_with(Answer({}, status=429, headers=huge), Answer({"entities": {}}))
    assert api.ask({"action": "wbgetentities"}) == {"entities": {}}
    assert max(no_sleep) == WikidataApi.MAX_WAIT
    no_sleep.clear()
    api = api_with(Answer({"error": {"code": "maxlag", "info": "lagged"}}, headers=huge),
                   Answer({"success": 1}))
    assert api.post({"action": "x"}) == {"success": 1}
    assert max(no_sleep) == WikidataApi.MAX_WAIT
    # below the ceiling, as it says
    no_sleep.clear()
    api = api_with(Answer({}, status=429, headers={"Retry-After": "120"}), Answer({"x": 1}))
    api.ask({"action": "query"})
    assert max(no_sleep) == 120
