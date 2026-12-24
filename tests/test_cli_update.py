"""`lux update`: the steps and their order, each a `lux` process in its own
run directory, the record (the export's files, counts and change logs
done at the end), the refusals before the first step (a build running,
the reference graph, the update token), an empty change set ending the
run, a failed export failing the update, and `lux build` refusing while
an update runs -- with the steps stubbed, so nothing is started."""

import json
import logging
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.cli import _entry as entry
from lux_pipeline.cli import update
from lux_pipeline.progress import PARENT_RUN_ENV, Run, RunRecord, Runs
from lux_pipeline.storage.qlever import refgraph


class Cfgs:
    def __init__(self, tmp_path, token=True):
        self.data_dir = str(tmp_path / "data")
        self.log_dir = str(tmp_path / "logs")
        self.temp_dir = str(tmp_path / "temp")
        for d in (self.data_dir, self.log_dir, self.temp_dir):
            os.makedirs(d, exist_ok=True)
        if token:
            Path(self.data_dir, "idmap_update_token.txt").write_text("__20261220__\n")
        self.internal = {"ycba": {}}
        self.external = {"aat": {}}


class Graph:
    """`ReferenceGraph` as the refusals ask it."""
    problems = []
    answers = True
    url = "http://localhost:7019"

    def __init__(self, cfgs):
        pass

    def check(self):
        return list(Graph.problems)

    def available(self):
        return Graph.answers


@pytest.fixture(autouse=True)
def graph(monkeypatch):
    Graph.problems, Graph.answers = [], True
    monkeypatch.setattr(refgraph, "ReferenceGraph", Graph)
    return Graph


def parse(argv):
    args, rest = entry.build_parser().parse_known_args(["update", *argv])
    args.log = args.log or "INFO"
    return args, rest


def name_of(argv):
    assert argv[1:4] == ["-P", "-m", "lux_pipeline.cli._entry"], "every step is a lux command"
    return argv[4] if argv[4] != "update" else argv[argv.index("--step") + 1]


def make(tmp_path, results=None, changes=None, deleted=(), identity=None, token=True):
    """A handler whose steps are recorded, not run: the changes step writes
    `changes` (default: one changed record), the identify step `identity`,
    merge ``to_merge.txt`` and cascade ``cascade.json`` into the work
    directory, and export ``export.json``, as the real ones do."""
    hdlr = update.CommandHandler(Cfgs(tmp_path, token))
    hdlr.ran = []

    def run_step(argv):
        name = name_of(argv)
        hdlr.ran.append(argv)
        work = Path(argv[argv.index("--prefix") + 1]).parent / "work"
        if name == "changes":
            work.mkdir(parents=True, exist_ok=True)
            data = changes if changes is not None else {
                "changed": {"ycba": ["o/1", "o/2"]}, "deleted": {"ycba": [
                    {"identifier": "o/3", "uri": "u3", "type": "HumanMadeObject"}]},
                "taken": ["/x/ycba.T.jsonl"], "external": {"aat": 4}}
            (work / "changes.json").write_text(json.dumps(data))
            (work / "deleted.json").write_text(json.dumps(list(deleted)))
        if name == "identify":
            (work / "identity.json").write_text(json.dumps(identity or {
                "changed_clusters": {"y1": ["a"], "y2": ["b"]}, "absorbed": {"y3": "y1"},
                "deleted_members": {}, "new_yuids": ["y2"], "refused": 1}))
        if name == "merge":
            (work / "to_merge.txt").write_text("y1\ta\ny2\tb\ny4\t\n")
        if name == "cascade":
            (work / "cascade.json").write_text(json.dumps(
                {"deleted": ["y3", "y5"], "kept": 4, "iterations": 5}))
        if name == "export" and not (results or {}).get(name):
            (work / "export.json").write_text(json.dumps(
                {"files": {"marklogic": "/e/update_T.jsonl.gz", "deletes": "/e/update_T_deletes.txt",
                           "discovery": "/e/update_T.ru.gz", "refs": "/e/update_T_refs.ru.gz"},
                 "exported": 2, "export_failures": 1, "discovery_failures": 0, "deleted": 2,
                 "missing": 0, "change_logs_done": ["/x/done/ycba.T.jsonl"]}))
        return (results or {}).get(name, 0)

    hdlr.run_step = run_step
    return hdlr


def run(hdlr, argv):
    args, rest = parse(argv)
    return hdlr.process(args, rest)


# --- the plan ------------------------------------------------------------------


def test_the_steps_in_order(tmp_path):
    hdlr = make(tmp_path)
    steps = run(hdlr, ["--dry-run", "--prefix", str(tmp_path / "u"), "--max-workers", "6",
                       "--no-ui"])
    assert [s for s, _ in steps] == list(update.STEPS)
    work = str(tmp_path / "u" / "work")
    argv = dict(steps)
    assert argv["changes"][4:] == ["update", "--step", "changes", "--work-dir", work,
                                   "--log", "INFO", "--prefix", str(tmp_path / "u" / "changes")]
    rec = argv["reconcile"]
    assert rec[4:8] == ["reconcile", "--work-dir", work, "--no-finish"]
    assert rec[rec.index("--max-workers") + 1] == "6" and "--no-ui" in rec
    assert rec[rec.index("--prefix") + 1] == str(tmp_path / "u" / "reconcile")
    # merge is lux merge on the work directory, a worker step as reconcile is
    mrg = argv["merge"]
    assert mrg[4:8] == ["merge", "--work-dir", work, "--live-idmap"]
    assert mrg[mrg.index("--max-workers") + 1] == "6" and "--no-ui" in mrg
    assert mrg[mrg.index("--prefix") + 1] == str(tmp_path / "u" / "merge")
    # the one-shot steps take only the log level
    assert "--max-workers" not in argv["identify"]
    assert "--max-workers" not in argv["cascade"]
    for step in ("cascade", "export"):
        assert argv[step][4:9] == ["update", "--step", step, "--work-dir", work]


def test_to_identify_runs_the_three_steps_and_records_them(tmp_path):
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "u")
    run(hdlr, ["--to", "identify", "--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify"]
    rec = Run(prefix).record()
    assert rec["command"] == "update" and rec["exit"] == 0
    assert rec["phases"] == ["changes", "reconcile", "identify"]
    assert [s["phase"] for s in rec["steps"]] == ["changes", "reconcile", "identify"]
    assert all(s["exit"] == 0 for s in rec["steps"])
    assert rec["steps"][1]["prefix"] == os.path.join(prefix, "reconcile")
    assert rec["work_dir"] == os.path.join(prefix, "work")
    assert rec["changes"] == {"ycba": {"changed": 2, "deleted": 1}}
    assert rec["external_changes"] == {"aat": 4}
    assert rec["counts"] == {"changed": 2, "deleted": 1, "deleted_members": 0, "clusters": 2,
                             "touched": 0, "new_yuids": 1, "absorbed": 1, "refused": 1}
    # the change logs stay taken until the export step (5c)
    assert rec["change_logs"]["taken"] == ["/x/ycba.T.jsonl"]
    assert "export step" in rec["change_logs"]["note"]


def test_each_step_is_told_its_parent(tmp_path, monkeypatch):
    hdlr = make(tmp_path)
    seen = []
    plain = hdlr.run_step

    def run_step(argv):
        seen.append(hdlr.step_env().get(PARENT_RUN_ENV))
        return plain(argv)

    hdlr.run_step = run_step
    run(hdlr, ["--to", "reconcile", "--prefix", str(tmp_path / "u")])
    assert seen == [str(tmp_path / "u")] * 2


def test_an_empty_change_set_ends_the_run_at_once(tmp_path, capsys):
    hdlr = make(tmp_path, changes={"changed": {}, "deleted": {}, "taken": [], "external": {}})
    prefix = str(tmp_path / "u")
    run(hdlr, ["--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == ["changes"]
    rec = Run(prefix).record()
    assert rec["exit"] == 0 and rec["result"] == "nothing to do"
    assert "Nothing to do" in capsys.readouterr().out


def test_deletes_the_map_does_not_hold_are_nothing_to_do(tmp_path):
    hdlr = make(tmp_path, changes={"changed": {}, "deleted": {"ycba": [{"identifier": "o/9"}]},
                                   "taken": []})
    run(hdlr, ["--prefix", str(tmp_path / "u")])
    assert [name_of(a) for a in hdlr.ran] == ["changes"]
    assert Run(str(tmp_path / "u")).record()["result"] == "nothing to do"


def test_a_failed_step_stops_the_update(tmp_path):
    hdlr = make(tmp_path, results={"reconcile": 3})
    prefix = str(tmp_path / "u")
    with pytest.raises(RuntimeError, match="update stopped in reconcile"):
        run(hdlr, ["--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile"]
    rec = Run(prefix).record()
    assert rec["exit"] == 1 and rec["steps"][-1]["exit"] == 3


def test_a_whole_update_records_the_export(tmp_path):
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "u")
    run(hdlr, ["--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == list(update.STEPS)
    rec = Run(prefix).record()
    assert rec["exit"] == 0 and rec["phases"] == list(update.STEPS)
    assert rec["exports"] == {"marklogic": "/e/update_T.jsonl.gz",
                              "deletes": "/e/update_T_deletes.txt",
                              "discovery": "/e/update_T.ru.gz", "refs": "/e/update_T_refs.ru.gz"}
    counts = rec["counts"]
    # the spec's final counts
    assert {k: counts[k] for k in ("changed", "deleted_members", "clusters_built", "absorbed",
                                   "cascade_deleted", "exported", "files")} == \
        {"changed": 2, "deleted_members": 0, "clusters_built": 3, "absorbed": 1,
         "cascade_deleted": 2, "exported": 2, "files": 4}
    assert counts["export_failures"] == 1 and counts["discovery_failures"] == 0
    assert rec["change_logs"]["taken"] == ["/x/ycba.T.jsonl"]
    assert rec["change_logs"]["done"] == ["/x/done/ycba.T.jsonl"]


def test_a_failed_export_fails_the_update(tmp_path):
    hdlr = make(tmp_path, results={"export": 1})
    prefix = str(tmp_path / "u")
    with pytest.raises(RuntimeError, match="update stopped in export"):
        run(hdlr, ["--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == list(update.STEPS)
    rec = Run(prefix).record()
    assert rec["exit"] == 1 and "exports" not in rec
    assert "done" not in rec["change_logs"]


def test_to_cascade_records_the_clusters_built_and_the_cascade(tmp_path):
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "u")
    run(hdlr, ["--to", "cascade", "--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify", "merge",
                                              "cascade"]
    rec = Run(prefix).record()
    assert rec["exit"] == 0 and rec["phases"][-1] == "cascade"
    counts = rec["counts"]
    assert counts["clusters_built"] == 3
    assert (counts["cascade_deleted"], counts["cascade_kept"],
            counts["cascade_iterations"]) == (2, 4, 5)


def test_a_failed_merge_stops_before_the_cascade(tmp_path):
    hdlr = make(tmp_path, results={"merge": 1})
    with pytest.raises(RuntimeError, match="update stopped in merge"):
        run(hdlr, ["--prefix", str(tmp_path / "u")])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify", "merge"]


def test_from_takes_up_an_update_at_its_prefix(tmp_path):
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "u")
    with pytest.raises(ValueError, match="has no changes.json"):
        run(hdlr, ["--from", "reconcile", "--prefix", prefix])
    assert hdlr.ran == []
    run(hdlr, ["--to", "changes", "--prefix", prefix])
    run(hdlr, ["--from", "reconcile", "--to", "identify", "--prefix", prefix])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify"]


def test_bad_order_runs_nothing(tmp_path):
    hdlr = make(tmp_path)
    with pytest.raises(ValueError, match="comes after"):
        run(hdlr, ["--from", "identify", "--to", "changes"])
    assert hdlr.ran == []


def test_a_dry_run_runs_and_writes_nothing(tmp_path, capsys):
    hdlr = make(tmp_path)
    run(hdlr, ["--dry-run", "--prefix", str(tmp_path / "u")])
    out = capsys.readouterr().out
    assert hdlr.ran == [] and "[changes]" in out and "[export]" in out
    assert not (tmp_path / "u").exists()


# --- refusals ------------------------------------------------------------------------


@pytest.mark.parametrize("problems,answers,match", [
    ([], False, "does not answer"),
    ([("error", "stale, run lux refgraph build: x.nt.gz is newer than the index")], True,
     "stale"),
    ([("error", "never built: lux refgraph build")], True, "never built"),
])
def test_refuses_without_a_usable_reference_graph(tmp_path, graph, problems, answers, match):
    graph.problems, graph.answers = problems, answers
    hdlr = make(tmp_path)
    with pytest.raises(RuntimeError, match=match):
        run(hdlr, ["--prefix", str(tmp_path / "u")])
    assert hdlr.ran == [] and Run(str(tmp_path / "u")).record() is None


def test_a_server_not_running_is_one_refusal(tmp_path, graph):
    graph.problems = [("warning", f"the server is not running at {graph.url}: lux refgraph start")]
    graph.answers = False
    hdlr = make(tmp_path)
    with pytest.raises(RuntimeError) as e:
        run(hdlr, [])
    assert str(e.value).count("reference graph:") == 1 and "does not answer" in str(e.value)


QLEVER_MISSING = ("error", "qlever is not on PATH (apt install qlever; docs/refgraph.md)")


def test_qlever_not_on_path_does_not_refuse_a_graph_that_answers(tmp_path, graph):
    """The server may run on another host, or be started by hand: an
    update only queries it."""
    graph.problems, graph.answers = [QLEVER_MISSING], True
    hdlr = make(tmp_path)
    run(hdlr, ["--to", "changes", "--prefix", str(tmp_path / "u")])
    assert [name_of(a) for a in hdlr.ran] == ["changes"]


def test_qlever_not_on_path_refuses_when_the_graph_does_not_answer(tmp_path, graph):
    graph.problems, graph.answers = [QLEVER_MISSING], False
    hdlr = make(tmp_path)
    with pytest.raises(RuntimeError) as e:
        run(hdlr, [])
    assert "qlever is not on PATH" in str(e.value) and "does not answer" in str(e.value)
    assert hdlr.ran == []


def test_refuses_without_an_update_token(tmp_path):
    hdlr = make(tmp_path, token=False)
    with pytest.raises(RuntimeError, match="no usable update token"):
        run(hdlr, [])
    assert hdlr.ran == []


def other_process():
    """A live pid that is not this process: the one that started pytest."""
    return os.getppid()


def running(log_dir, command, name, pid=None):
    prefix = os.path.join(log_dir, name)
    rec = RunRecord(prefix, command, ["lux", command]).start()
    rec.update(pid=pid or other_process())
    return prefix


def test_refuses_while_a_build_runs_between_its_steps(tmp_path):
    hdlr = make(tmp_path)
    build = running(hdlr.configs.log_dir, "build", "build-2026-12-21-080000")
    with pytest.raises(RuntimeError, match="a build is running") as e:
        run(hdlr, [])
    assert build in str(e.value) and hdlr.ran == []


def test_force_updates_anyway(tmp_path, caplog):
    hdlr = make(tmp_path)
    running(hdlr.configs.log_dir, "build", "build-2026-12-21-080000")
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        run(hdlr, ["--to", "changes", "--force"])
    assert "running update anyway (--force)" in caplog.text


def test_a_build_refuses_while_an_update_runs(tmp_path):
    cfgs = Cfgs(tmp_path)
    upd = running(cfgs.log_dir, "update", "update-2026-12-21-080000")
    with pytest.raises(RuntimeError, match="an update is running") as e:
        Runs.of(cfgs).refuse_while_building("build")
    assert upd in str(e.value) and "not running build" in str(e.value)
    assert Runs.of(cfgs).refuse_while_building("build", force=True) == [upd]


def test_lux_build_refuses_to_start_while_an_update_runs(tmp_path, monkeypatch):
    import test_cli_build
    monkeypatch.chdir(tmp_path)
    hdlr = test_cli_build.make(tmp_path)
    upd = running(hdlr.configs.log_dir, "update", "update-2026-12-21-080000")
    with pytest.raises(RuntimeError, match="an update is running") as e:
        test_cli_build.run(hdlr, [])
    assert upd in str(e.value) and hdlr.ran == []


def test_a_finished_or_dead_driver_does_not_refuse(tmp_path):
    cfgs = Cfgs(tmp_path)
    done = running(cfgs.log_dir, "update", "update-1")
    rec = Run(done).record()
    RunRecord(done, "update", ["lux"]).finish(exit=0)
    from webui_fixtures import dead_pid
    running(cfgs.log_dir, "build", "build-2", pid=dead_pid())
    assert rec["exit"] is None
    assert Runs.of(cfgs).refuse_while_building("identify") == []


def test_a_step_does_not_refuse_its_own_run(tmp_path, monkeypatch):
    cfgs = Cfgs(tmp_path)
    upd = running(cfgs.log_dir, "update", "update-1")
    monkeypatch.setenv(PARENT_RUN_ENV, upd)
    assert Runs.of(cfgs).refuse_while_building("identify") == []
    # nor this process's own record
    monkeypatch.delenv(PARENT_RUN_ENV)
    mine = RunRecord(os.path.join(cfgs.log_dir, "build-9"), "build", ["lux", "build"]).start()
    with pytest.raises(RuntimeError, match="an update is running") as e:
        Runs.of(cfgs).refuse_while_building("identify")
    assert mine.data["prefix"] not in str(e.value)


# --- the steps run here ----------------------------------------------------------------


def test_the_export_step_fails_without_the_cascades_result(tmp_path, monkeypatch, capsys):
    from lux_pipeline import runtime
    monkeypatch.setattr(runtime, "get_configs", lambda *a, **kw: Cfgs(tmp_path))
    prefix = str(tmp_path / "u" / "export")
    work = tmp_path / "u" / "work"
    work.mkdir(parents=True)
    code = entry.run(["update", "--step", "export", "--work-dir", str(work), "--prefix", prefix])
    assert code == 1
    rec = Run(prefix).record()
    assert rec["step"] == "export" and rec["exit"] == 1
    assert "cascade.json" in capsys.readouterr().err
    assert not (work / "export.json").exists()


def test_step_needs_work_dir(tmp_path):
    hdlr = update.CommandHandler(Cfgs(tmp_path))
    with pytest.raises(ValueError, match="needs --work-dir"):
        run(hdlr, ["--step", "changes"])


def test_the_changes_step_writes_the_change_set_and_empties_the_queues(tmp_path):
    from lux_pipeline.process.change_log import ChangeLog
    from lux_pipeline.storage.idmap.memory import IdMap

    log = []

    class Store:
        def __init__(self, name):
            self.name = name

        def release_claims(self):
            log.append(("release", self.name))
            return 0

        def clear(self):
            log.append(("clear", self.name))

    class StepCfgs(Cfgs):
        ok_record_types = {"HumanMadeObject": "object"}
        max_workers = 2

        def __init__(self, tmp_path):
            super().__init__(tmp_path)
            self.internal = {"ycba": {"name": "ycba", "namespace": "https://ycba/"}}
            self.stores = {n: Store(n) for n in ("all_refs", "done_refs")}

        def get_idmap(self):
            return IdMap()

        def instantiate_map(self, name):
            return {"store": self.stores[name]}

        def make_qua(self, uri, typ):
            return f"{uri}##qua{typ}"

    cfgs = StepCfgs(tmp_path)
    ChangeLog(cfgs).record("ycba", {"change": "update", "identifier": "o/1",
                                    "uri": "https://ycba/o/1", "type": "HumanMadeObject",
                                    "time": "2026-12-20T10:00:00"})
    hdlr = update.CommandHandler(cfgs)
    work = tmp_path / "u" / "work"
    prefix = str(tmp_path / "u" / "changes")
    result = run(hdlr, ["--step", "changes", "--work-dir", str(work), "--prefix", prefix])
    assert result["changed"] == {"ycba": ["o/1"]}
    assert json.loads((work / "changes.json").read_text())["changed"] == {"ycba": ["o/1"]}
    assert log == [("release", "all_refs"), ("clear", "all_refs"), ("clear", "done_refs")]
    rec = Run(prefix).record()
    assert rec["command"] == "update" and rec["step"] == "changes" and rec["exit"] == 0


# --- registered --------------------------------------------------------------------------


def test_listed_by_help_and_a_phase():
    from lux_pipeline.cli._introspect import command_spec, groups
    from lux_pipeline.cli.help import list_commands
    assert "update" in dict(list_commands())
    assert "update" in groups()["phases"]
    spec = command_spec("update")
    dests = {o["dest"] for o in spec["options"]}
    assert {"start", "stop", "dry_run", "force", "step", "work_dir"} <= dests
    assert spec["confirms"]


def test_a_form_never_shows_the_step_options():
    from lux_pipeline.cli._introspect import hidden
    assert {"step", "work_dir"} <= hidden("update")
    # the steps it runs take --work-dir from it
    assert "work_dir" in hidden("reconcile") and "work_dir" in hidden("merge")


# --- the uploads ----------------------------------------------------------------


UPLOADER = "lux_pipeline.process.base.uploader"


def with_uploads(hdlr, **uploads):
    hdlr.configs.uploads = {k: {"name": k, "type": "upload", **v} for k, v in uploads.items()}
    hdlr.configs.idmap_name = "idmap"
    return hdlr


def test_the_uploads_run_after_identify_and_export(tmp_path):
    hdlr = with_uploads(
        make(tmp_path),
        idmap_backup={"uploaderClass": f"{UPLOADER}.IdmapBackupUploader", "after": "identify"},
        patch={"uploaderClass": f"{UPLOADER}.UpdatePatchUploader", "after": "update"},
        ml={"after": "export"},       # a build's, not an update's
        by_hand={})
    run(hdlr, ["--prefix", str(tmp_path / "u")])
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify", "upload",
                                              "merge", "cascade", "export", "upload"]
    first, second = [a for a in hdlr.ran if name_of(a) == "upload"]
    assert first[first.index("--type") + 1] == "idmap_backup"
    assert first[first.index("--prefix") + 1] == str(tmp_path / "u" / "upload-identify")
    assert second[second.index("--type") + 1] == "patch"
    assert second[second.index("--prefix") + 1] == str(tmp_path / "u" / "upload-export")
    rec = Run(str(tmp_path / "u")).record()
    assert [(s["phase"], s["command"]) for s in rec["steps"]][3] == ("identify", "upload")
    assert [(s["phase"], s["command"]) for s in rec["steps"]][-1] == ("export", "upload")
    assert rec["exit"] == 0 and rec["counts"]["exported"] == 2


def test_a_failed_upload_carries_on_and_fails_the_update(tmp_path):
    hdlr = with_uploads(
        make(tmp_path, results={"upload": 3}),
        idmap_backup={"uploaderClass": f"{UPLOADER}.IdmapBackupUploader", "after": "identify"},
        patch={"uploaderClass": f"{UPLOADER}.UpdatePatchUploader", "after": "update"})
    with pytest.raises(RuntimeError, match=r"uploads after identify, export failed"):
        run(hdlr, ["--prefix", str(tmp_path / "u")])
    # every step ran, the uploads included, and the export's counts are there
    assert [name_of(a) for a in hdlr.ran] == ["changes", "reconcile", "identify", "upload",
                                              "merge", "cascade", "export", "upload"]
    rec = Run(str(tmp_path / "u")).record()
    assert rec["exit"] == 1 and rec["counts"]["exported"] == 2
    assert [s["exit"] for s in rec["steps"] if s["command"] == "upload"] == [3, 3]


def test_the_upload_check_runs_first_and_refuses_unless_forced(tmp_path):
    hdlr = make(tmp_path)
    checks = []

    def run_check(argv):
        checks.append(argv)
        return 1

    hdlr.run_check = run_check
    with pytest.raises(RuntimeError, match=r"uploads are not ready .*--force"):
        run(hdlr, ["--prefix", str(tmp_path / "u")])
    assert hdlr.ran == [] and len(checks) == 1
    assert name_of(checks[0]) == "upload"
    assert checks[0][checks[0].index("--build-check") + 1:][:2] == ["--phases", "update"]
    assert checks[0][checks[0].index("--prefix") + 1] == str(tmp_path / "u" / "upload-check")
    run(hdlr, ["--prefix", str(tmp_path / "u2"), "--force"])
    assert [name_of(a) for a in hdlr.ran] == list(update.STEPS) and len(checks) == 2


def test_a_dry_run_lists_the_check_and_the_upload_steps(tmp_path, capsys):
    hdlr = with_uploads(make(tmp_path),
                        patch={"uploaderClass": f"{UPLOADER}.UpdatePatchUploader",
                               "after": "update"})
    run(hdlr, ["--dry-run", "--prefix", str(tmp_path / "u")])
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("[check] ") and "upload --build-check --phases update" in out[0]
    assert out[-1].startswith("[export] ") and "upload --type patch" in out[-1]
    assert hdlr.ran == []


def test_profile_goes_to_the_worker_steps(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    steps = run(hdlr, ["--profile", "--dry-run"])
    assert [s for s, argv in steps if "--profile" in argv] == ["reconcile", "merge"]
