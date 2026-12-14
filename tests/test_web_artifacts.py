"""The artifacts pages (docs/artifacts.md): every artifact and its state as
`lux artifact` lists it, one artifact in full (files, members, the stores
compiled from it, sources, what was left out), checking its files against
the manifest, and the buttons that start `lux artifact` runs. On the W00
installation, with the generators of tests/artifact_fixtures.py; starting
a run is recorded, not run."""

import json
import os
import sys
import time
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
sys.path.insert(0, str(Path(__file__).parent))

from web_client import csrf, make_client  # noqa: E402
from webui_fixtures import make_configs, write_fake_run  # noqa: E402

from lux_pipeline.artifacts import cache as artifact_cache  # noqa: E402
from lux_pipeline.cli._introspect import command_spec  # noqa: E402
from lux_pipeline.web.runner import RunHandle  # noqa: E402


# what the unloaded artifact cannot be made for, with its step
UNLOADED = ("source nonesuch is not configured: configure source nonesuch, or take it out of "
            "the artifact's sources (lux config edit unloaded)")


def record(name, files=(), **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": list(files) or [f"{name}.txt"], "rows": 3, **extra}


@pytest.fixture
def web(tmp_path, monkeypatch):
    monkeypatch.setattr(artifact_cache, "_warned", set())
    client, state = make_client(tmp_path, monkeypatch)
    inst = Path(tmp_path) / "inst"
    for rec in (record("made", maxAgeDays=30), record("never"),
                record("unloaded", sources=["nonesuch"]),
                {"name": "store", "type": "artifact",
                 "generatorClass": "lux_pipeline.artifacts.stores.pairs.Pairs",
                 "files": ["store.lmdb"], "artifacts": ["made", "never"]}):
        (inst / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    make_configs(inst).artifacts_cache.make("made")
    state.reset()
    return client, state


@pytest.fixture
def started(web, monkeypatch):
    """The runner's start, recorded: its checks run (the build guard), the
    run gets a record, and nothing is started."""
    client, state = web
    calls = []
    runner = client.app.state.runner

    def start(command, tail, *, force=False, guarded=None):
        runner.check(command, command_spec(command), force, guarded)
        prefix = runner.new_prefix(state.configs(), command)
        from lux_pipeline.progress import RunRecord
        RunRecord(prefix, command, ["lux", command, *tail], extra={"web": True}).start()
        calls.append({"command": command, "tail": list(tail), "force": force, "guarded": guarded})
        return RunHandle(prefix, command, ["lux", command, *tail], 0, time.time(),
                         os.path.join(prefix, "stdout.log"))

    monkeypatch.setattr(runner, "start", start)
    return calls


def post(client, url, **data):
    return client.post(url, data={"_csrf": csrf(client), **data}, follow_redirects=False)


# --- the list ------------------------------------------------------------------------------------


def test_the_list_shows_each_artifact_and_its_state(web):
    client, _ = web
    html = client.get("/artifacts").text
    assert 'href="/artifacts" class="active"' in html              # in the navigation
    for name in ("made", "never", "unloaded", "store"):
        assert f'href="/artifacts/{name}"' in html
    assert "state-current" in html and "state-error" in html
    assert "never made" in html and "source nonesuch is not configured" in html
    # the members say which store they are compiled into
    assert html.count('href="/artifacts/store"') >= 3
    assert 'action="/artifacts/stale"' in html


def test_the_list_as_json(web):
    client, _ = web
    data = client.get("/api/artifacts").json()
    by = {r["name"]: r for r in data["rows"]}
    assert by["made"]["state"] == "current" and by["made"]["rows"] == 3
    assert by["never"]["state"] == "error" and by["never"]["stale"] == "never made"
    assert by["made"]["stores"] == ["store"] and by["store"]["artifacts"] == ["made", "never"]
    # never made, and making it would not help: what stops a build
    assert by["unloaded"]["cannot_make"] == [UNLOADED]
    # each row says what mends it: making it again, or what has to happen first
    assert by["never"]["do"] == "lux artifact --type never" and by["made"]["do"] is None
    assert by["unloaded"]["blocked"] == [{"why": "source nonesuch is not configured",
                                          "do": UNLOADED.split(": ", 1)[1], "via": None}]
    assert by["never"]["cannot_make"] == [] and by["made"]["cannot_make"] == []
    assert data["counts"] == {"current": 1, "warning": 0, "error": 3}


# --- one artifact --------------------------------------------------------------------------------


def test_a_made_artifact_in_full(web):
    client, _ = web
    a = client.get("/api/artifacts/made").json()
    assert a["state"] == "current" and a["generator"] == "artifact_fixtures.Lines"
    assert [(f["path"], f["rows"], f["exists"]) for f in a["files"]] == [("made.txt", 3, True)]
    assert a["files"][0]["md5"] and a["stores"] == ["store"] and a["max_age_days"] == 30
    html = client.get("/artifacts/made").text
    assert "made.txt" in html and a["files"][0]["md5"] in html
    assert 'action="/artifacts/made/make"' in html and 'action="/artifacts/made/check"' in html
    assert "making this artifact makes it again" in html


def test_a_store_lists_its_members(web):
    client, _ = web
    a = client.get("/api/artifacts/store").json()
    assert a["state"] == "error" and not a["made"]
    assert [(m["name"], m["state"]) for m in a["members"]] == [("made", "current"),
                                                               ("never", "error")]
    html = client.get("/artifacts/store").text
    assert "Compiled from" in html and 'href="/artifacts/never"' in html
    # nothing to check before it is made
    assert "/check" not in html


def test_what_making_again_cannot_mend_is_said(web):
    client, _ = web
    a = client.get("/api/artifacts/unloaded").json()
    assert a["cannot_make"] == [UNLOADED]
    assert a["sources"] == [{"name": "nonesuch", "latest": None, "level": "error",
                             "why": UNLOADED}]
    assert "Making it again cannot mend this" in client.get("/artifacts/unloaded").text


def test_an_unknown_artifact_is_not_found(web):
    client, _ = web
    assert client.get("/artifacts/nonesuch").status_code == 404
    assert client.get("/api/artifacts/nonesuch").status_code == 404


# --- checking the files --------------------------------------------------------------------------


def test_checking_the_files(web):
    client, state = web
    r = post(client, "/artifacts/made/check")
    assert r.status_code == 200 and "Every file matches the manifest" in r.text
    path = Path(state.configs().artifacts_dir) / "made.txt"
    path.write_text(path.read_text().replace("0", "9"))
    r = post(client, "/artifacts/made/check")
    assert "md5 differs from the manifest" in r.text
    r = client.post("/api/artifacts/made/check", headers={"X-CSRF-Token": csrf(client)})
    assert r.json() == {"name": "made",
                        "problems": [{"path": "made.txt", "problem": "md5 differs from the "
                                                                     "manifest's"}]}
    assert post(client, "/artifacts/nonesuch/check").status_code == 404


def test_one_check_at_a_time(web):
    client, state = web
    state.claim("artifact check")
    try:
        assert post(client, "/artifacts/made/check").status_code == 409
    finally:
        state.release("artifact check")


# --- making them again ---------------------------------------------------------------------------


def test_make_again_starts_lux_artifact(web, started):
    client, _ = web
    r = post(client, "/artifacts/never/make")
    assert r.status_code == 303 and r.headers["location"].startswith("/runs/artifact-")
    assert started == [{"command": "artifact", "tail": ["--type", "never"], "force": False,
                        "guarded": True}]
    post(client, "/artifacts/never/make", force="1")
    assert started[-1]["tail"] == ["--type", "never", "--force"] and started[-1]["force"]
    post(client, "/artifacts/stale")
    assert started[-1]["tail"] == ["--stale"]
    actions = client.get("/api/actions").json()
    assert [a["action"] for a in actions][:3] == ["artifact.make"] * 3


def test_only_a_configured_artifact_is_made(web, started):
    client, _ = web
    assert post(client, "/artifacts/nonesuch/make").status_code == 404
    assert post(client, "/artifacts/--all/make").status_code == 404
    assert started == []


def test_refused_while_a_build_runs(web, started):
    client, state = web
    prefix = write_fake_run(state.configs().log_dir, "merge", 2, updated=time.time())
    r = post(client, "/artifacts/never/make")
    assert r.status_code == 409 and Path(prefix).name in r.text and not started
    # --force starts it, as `lux artifact --force` would
    assert post(client, "/artifacts/never/make", force="1").status_code == 303
    assert started[-1]["tail"] == ["--type", "never", "--force"]


def test_a_stand_in_with_rows_left_out(web, tmp_path):
    client, state = web
    old = tmp_path / "old.txt"
    old.write_text("a\nb\n")
    cache = make_configs(Path(tmp_path) / "inst").artifacts_cache
    cache.stand_in("never", {"never.txt": str(old)})
    entry = json.loads(Path(cache.manifest_path).read_text())["never"]
    entry["left_out"] = [{"origin": f"line {n}", "problem": "not a URI"} for n in range(3)]
    entry["left_out_count"] = 250
    cache._write_entry("never", entry)
    a = client.get("/api/artifacts/never").json()
    assert a["stand_in"] and a["state"] == "warning" and a["left_out_count"] == 250
    html = client.get("/artifacts/never").text
    assert "Left out (250)" in html and "the first 3" in html and "line 2" in html
    assert "published from existing files" in html and str(old) in html


def test_an_artifact_lists_its_inputs_and_an_input_its_readers(web, tmp_path):
    client, state = web
    inst = Path(tmp_path) / "inst"
    rec = {"name": "reader", "type": "artifact", "generatorClass": "artifact_fixtures.Reader",
           "files": ["reader.txt"], "inputs": ["made", "never"]}
    (inst / "config_cache" / "reader.json").write_text(json.dumps(rec))
    state.reset()
    a = client.get("/api/artifacts/reader").json()
    assert [(m["name"], m["state"]) for m in a["inputs"]] == [("made", "current"),
                                                              ("never", "error")]
    assert a["cannot_make"] == [] and a["members"] == []
    html = client.get("/artifacts/reader").text
    assert "Reads" in html and 'href="/artifacts/never"' in html
    made = client.get("/api/artifacts/made").json()
    assert made["readers"] == ["reader"]
    assert "Read by" in client.get("/artifacts/made").text
