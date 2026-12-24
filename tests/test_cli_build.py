"""`lux build`: the phases run-all.sh runs, in its order, each as its own
process. The plan from --clear / --from / --to / --skip, the global options
each step is given (every one a lux command), stopping at the first
failure and the status-file lines -- with the steps stubbed, so
nothing is started."""

import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from lux_pipeline.artifacts.cache import ArtifactCache
from lux_pipeline.cli import build, _entry as entry
from lux_pipeline.progress import Run, Runs
from lux_pipeline.cli._handler import BaseHandler


class Cfgs:
    def __init__(self, tmp_path):
        self.data_dir = str(tmp_path / "data")
        self.exports_dir = str(tmp_path / "exports")
        self.log_dir = str(tmp_path / "logs")
        os.makedirs(self.exports_dir)
        os.makedirs(self.log_dir, exist_ok=True)
        self.internal = {"ycba": {}, "ypm": {}}
        self.external = {"aat": {}}
        # no artifacts configured (test_artifact_levels covers the check)
        self.artifacts = {}
        self.artifacts_dir = str(tmp_path / "data" / "artifacts")
        self.artifacts_cache = ArtifactCache(self)


def parse(argv):
    """The args `_entry.run` hands the handler, and the handler's rest."""
    args, rest = entry.build_parser().parse_known_args(["build", *argv])
    if args.my_worker > -1:
        args.engine = "null"
    return args, rest


def make(tmp_path, results=None):
    """A handler whose steps are recorded rather than run; `results` maps a
    command name to its exit status."""
    hdlr = build.CommandHandler(Cfgs(tmp_path))
    hdlr.ran = []
    # the plan with the curators' sheet (test_artifact_sheets: without one,
    # the artifacts phase makes only what is stale); its record is not
    # needed for that
    hdlr.sheet_configured = lambda: True

    def run_step(argv):
        hdlr.ran.append(argv)
        return (results or {}).get(name_of(argv), 0)

    hdlr.run_step = run_step
    return hdlr


def name_of(argv):
    # -P: the step's sys.path does not begin with the current directory
    assert argv[1:4] == ["-P", "-m", "lux_pipeline.cli._entry"], "every step is a lux command"
    return argv[4]


def run(hdlr, argv):
    args, rest = parse(argv)
    return hdlr.process(args, rest)


# --- the plan ----------------------------------------------------------------


def test_default_plan_is_run_all_order(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, [])
    assert [name_of(a) for a in hdlr.ran] == ["artifact", "reconcile", "identify",
                                              "metatypes", "write-refs", "merge", "portal",
                                              "export", "export", "export"]
    # every stale artifact and the sheet, whether or not it is stale, in one
    # lux artifact: a store compiled from both is compiled once
    assert hdlr.ran[0][5:] == ["--stale", "--type", "google_sheets", "--prefix",
                               os.path.join(hdlr.own_prefix, "artifacts")]
    reconcile = next(a for a in hdlr.ran if name_of(a) == "reconcile")
    assert reconcile[5:7] == ["--source", "all"]
    # identify, metatypes and write-refs are the identify phase's, not
    # reconcile's tail
    assert "--no-finish" in reconcile
    export = next(a for a in hdlr.ran if name_of(a) == "export")
    assert "--source" not in export
    # plain lux export is the merged records as they are: the build wants MarkLogic's
    assert export[5:7] == ["--type", "marklogic"]
    # then the reference graph and the discovery QLever's triples, one run
    refs = [a for a in hdlr.ran if name_of(a) == "export"][1]
    assert "--source" not in refs
    assert refs[5:7] == ["--type", "refs,nt"]
    assert refs[refs.index("--prefix") + 1] == os.path.join(hdlr.own_prefix, "export-triples")


def test_clear_runs_first(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--clear", "--to", "reconcile", "--skip", "artifacts"])
    base = hdlr.own_prefix
    assert [a[4:] for a in hdlr.ran[:3]] == [
        ["clear", "--source", "all", "--force", "--prefix", os.path.join(base, "clear")],
        ["clear", "--refs", "--force", "--prefix", os.path.join(base, "clear-refs")],
        ["new-token", "--prefix", os.path.join(base, "new-token")]]
    assert [name_of(a) for a in hdlr.ran[3:]] == ["reconcile"]


@pytest.mark.parametrize("given,cleared", [
    ([], "all"), (["--source", "ycba"], "ycba"), (["--sources", "ycba,ypm"], "ycba,ypm"),
    (["--source", "internal"], "internal"),
])
def test_clear_clears_only_the_builds_sources(tmp_path, monkeypatch, given, cleared):
    """The build's --source narrows what its clear phase clears; the
    reference queues and the update token are the whole build's."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--clear", "--to", "clear", *given])
    assert [a[4:-2] for a in hdlr.ran] == [["clear", "--source", cleared, "--force"],
                                           ["clear", "--refs", "--force"], ["new-token"]]


@pytest.mark.parametrize("argv,phases", [
    (["--from", "merge"], ["merge", "portal", "export"]),
    (["--to", "reconcile"], ["artifacts", "reconcile"]),
    (["--from", "identify"], ["identify", "merge", "portal", "export"]),
    (["--from", "merge", "--to", "merge"], ["merge"]),
    (["--skip", "portal"], ["artifacts", "reconcile", "identify", "merge", "export"]),
    (["--skip", "artifacts"], ["reconcile", "identify", "merge", "portal", "export"]),
    (["--clear"], list(build.PHASES)),
])
def test_phase_selection(tmp_path, argv, phases):
    hdlr = make(tmp_path)
    args, rest = parse(argv)
    BaseHandler.process(hdlr, args, rest)  # the command's own options only
    assert hdlr.phases(args) == phases


@pytest.mark.parametrize("argv,msg", [
    (["--skip", "nonesuch"], "Unknown phase"),
    (["--from", "export", "--to", "merge"], "comes after"),
    (["--clear", "--from", "merge"], "--clear"),
    (["--source", "ycbx"], "Unknown source: ycbx"),
    (["--my-worker", "0", "--max-workers", "2"], "--my-worker"),
])
def test_bad_options_run_nothing(tmp_path, argv, msg):
    hdlr = make(tmp_path)
    with pytest.raises(ValueError, match=msg):
        run(hdlr, argv)
    assert hdlr.ran == []


def test_global_options_go_to_the_phases(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "logs" / "b1")
    run(hdlr, ["--clear", "--source", "ycba,aat", "--max-workers", "8", "--engine", "ray",
               "--no-ui", "--prefix", prefix, "--log", "DEBUG", "--profile",
               "--skip", "artifacts"])
    by = {}
    for a in hdlr.ran:
        by.setdefault(name_of(a), a)
    rec = by["reconcile"]
    assert rec[5:7] == ["--source", "ycba,aat"]
    for opt in (["--max-workers", "8"], ["--engine", "ray"], ["--prefix", f"{prefix}/reconcile"],
                ["--log", "DEBUG"]):
        i = rec.index(opt[0])
        assert rec[i:i + 2] == opt
    assert "--no-ui" in rec and "--profile" in rec
    assert by["merge"][by["merge"].index("--prefix") + 1] == f"{prefix}/merge"
    assert by["export"][by["export"].index("--prefix") + 1] == f"{prefix}/export"
    # the one-shot steps take no worker options, but a prefix of their own
    assert "--max-workers" not in by["clear"] and "--engine" not in by["new-token"]
    assert by["new-token"][by["new-token"].index("--prefix") + 1] == f"{prefix}/new-token"
    assert by["clear"][by["clear"].index("--log") + 1] == "DEBUG"
    # portal runs its own pool: the worker count and its prefix, nothing else
    assert by["portal"][5:] == ["--log", "DEBUG", "--max-workers", "8", "--prefix", f"{prefix}/portal"]



def test_the_artifacts_phase_gets_the_worker_count(tmp_path, monkeypatch):
    """lux artifact makes index artifacts over every worker (IndexManager):
    without the build's --max-workers it used the configured count."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "logs" / "b1")
    run(hdlr, ["--to", "artifacts", "--max-workers", "28", "--engine", "ray", "--no-ui",
               "--prefix", prefix])
    (art,) = [a for a in hdlr.ran if name_of(a) == "artifact"]
    i = art.index("--max-workers")
    assert art[i:i + 2] == ["--max-workers", "28"]
    assert art[art.index("--prefix") + 1] == f"{prefix}/artifacts"
    assert "--engine" not in art and "--no-ui" not in art

# --- housekeeping, failure, status -------------------------------------------


def test_skip_missing_indexes_goes_to_reconcile_only(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--skip-missing-indexes"])
    by = {name_of(a): a for a in hdlr.ran}
    assert "--skip-missing-indexes" in by["reconcile"]
    assert all("--skip-missing-indexes" not in a for n, a in by.items() if n != "reconcile")
    # and not without it
    (tmp_path / "again").mkdir()
    hdlr = make(tmp_path / "again")
    run(hdlr, [])
    assert all("--skip-missing-indexes" not in a for a in hdlr.ran)


@pytest.mark.parametrize("flag, step", [("--no-vacuum", "identify"), ("--resume", "merge")])
def test_a_step_flag_goes_to_its_step_only(tmp_path, monkeypatch, flag, step):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--clear", flag])
    for a in hdlr.ran:
        assert (flag in a) == (name_of(a) == step), a


def test_force_goes_only_where_it_means_a_running_build(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--clear", "--force"])
    forced = {name_of(a) for a in hdlr.ran if "--force" in a}
    # clear always has it; artifact's, metatypes' and write-refs' --force also
    # override checks on their own output, so they never get it
    assert forced == {"clear", "new-token", "identify", "portal"}
    (tmp_path / "again").mkdir()
    hdlr = make(tmp_path / "again")
    run(hdlr, ["--clear"])
    assert {name_of(a) for a in hdlr.ran if "--force" in a} == {"clear"}


def test_failure_stops_and_is_recorded(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path, {"merge": 3})
    with pytest.raises(RuntimeError, match=r"build stopped in merge: .* exited with 3"):
        run(hdlr, ["--skip", "artifacts"])
    assert [name_of(a) for a in hdlr.ran] == ["reconcile", "identify", "metatypes", "write-refs",
                                              "merge"]
    status = Path(hdlr.configs.log_dir, "pipeline_process_status.txt").read_text()
    assert status.strip().endswith("[Error] Error in merge")


def test_success_is_recorded_in_given_status_file(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    status = tmp_path / "status.txt"
    run(hdlr, ["--skip", "artifacts", "--status-file", str(status)])
    assert status.read_text().strip().endswith("[Success] Build was successful")


def test_dry_run_runs_nothing(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--dry-run", "--clear"])
    out = capsys.readouterr().out
    assert hdlr.ran == []
    assert "[clear]" in out and "new-token" in out and "[portal]" in out
    assert "export --type marklogic" in out and "export --type refs,nt" in out
    assert "export --format lmdb" in out
    assert not Path(hdlr.configs.log_dir, "pipeline_process_status.txt").exists()


# --- the build's run record (<prefix>/run.json) ----------------------------------


def test_the_build_records_its_phases_and_steps(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--skip", "artifacts,portal", "--prefix", str(tmp_path / "logs" / "b1")])
    rec = Run(str(tmp_path / "logs" / "b1")).record()
    assert rec["command"] == "build" and rec["exit"] == 0 and rec["workers"] == 0
    assert rec["phases"] == ["reconcile", "identify", "merge", "export"] and rec["current"] == "export"
    assert [(s["phase"], s["command"], s["exit"]) for s in rec["steps"]] == [
        ("reconcile", "reconcile", 0), ("identify", "identify", 0), ("identify", "metatypes", 0),
        ("identify", "write-refs", 0), ("merge", "merge", 0), ("export", "export", 0),
        ("export", "export", 0), ("export", "export", 0)]
    assert [s["prefix"] for s in rec["steps"][-3:]] == [
        str(tmp_path / "logs" / "b1" / "export"),
        str(tmp_path / "logs" / "b1" / "export-triples"), str(tmp_path / "logs" / "b1" / "export-lmdb")]
    assert rec["steps"][-2]["argv"][:4] == ["lux", "export", "--type", "refs,nt"]
    assert rec["steps"][-1]["argv"][:4] == ["lux", "export", "--format", "lmdb"]
    assert rec["steps"][4]["prefix"] == str(tmp_path / "logs" / "b1" / "merge")
    assert rec["steps"][4]["argv"][:2] == ["lux", "merge"]
    assert all(s["started"] <= s["finished"] for s in rec["steps"])


def test_a_failed_step_is_in_the_record(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path, {"merge": 3})
    with pytest.raises(RuntimeError):
        run(hdlr, ["--skip", "artifacts", "--prefix", str(tmp_path / "logs" / "b2")])
    rec = Run(str(tmp_path / "logs" / "b2")).record()
    assert rec["exit"] == 1 and "build stopped in merge" in rec["error"]
    assert [(s["phase"], s["exit"]) for s in rec["steps"]] == [
        ("reconcile", 0), ("identify", 0), ("identify", 0), ("identify", 0), ("merge", 3)]
    assert rec["current"] == "merge"


def test_every_worker_phase_gets_a_prefix_without_one_given(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--clear"])
    base = hdlr.own_prefix
    assert base.startswith(os.path.join(hdlr.configs.log_dir, "build-"))
    assert Run(base).record()["exit"] == 0
    by = {}
    for a in hdlr.ran:
        by.setdefault(name_of(a), a)
    for phase in ("reconcile", "merge", "export", "portal"):
        assert by[phase][by[phase].index("--prefix") + 1] == os.path.join(base, phase)
    [stale] = [a for a in hdlr.ran if name_of(a) == "artifact"]
    assert stale[stale.index("--prefix") + 1] == os.path.join(base, "artifacts")
    # every step has a prefix, so `lux watch <build>` can follow each in
    # turn; the clear phase's three steps each get their own
    clears = [s for s in Run(base).record()["steps"] if s["phase"] == "clear"]
    assert [s["command"] for s in clears] == ["clear", "clear", "new-token"]
    assert [s["prefix"] for s in clears] == [os.path.join(base, "clear"), os.path.join(base, "clear-refs"), os.path.join(base, "new-token")]
    assert all(s["prefix"] for s in Run(base).record()["steps"])
    # so do the identify phase's, and the build's record says identify
    # while they run, not reconcile
    idents = [s for s in Run(base).record()["steps"] if s["phase"] == "identify"]
    assert [s["command"] for s in idents] == ["identify", "metatypes", "write-refs"]
    assert [s["prefix"] for s in idents] == [os.path.join(base, "identify"), os.path.join(base, "metatypes"),
                                             os.path.join(base, "write-refs")]
    # and the build logs to its own file
    assert os.path.exists(os.path.join(base, "driver.log"))
    assert "running:" in Path(base, "driver.log").read_text()


def test_each_step_is_told_its_parent(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    seen = []
    hdlr.run_step = lambda argv: seen.append(hdlr.step_env().get("LUX_PARENT_RUN")) or 0
    run(hdlr, ["--to", "reconcile", "--prefix", str(tmp_path / "logs" / "b3")])
    assert seen == [str(tmp_path / "logs" / "b3")] * 2


def test_the_web_tags_the_build_not_its_phases(tmp_path, monkeypatch):
    """LUX_RUN_EXTRA (the web UI's runner) goes into the build's record;
    the phases are not given it, so only the build reads as web-started."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("LUX_RUN_EXTRA", '{"web": true, "stdout": "x.out"}')
    hdlr = make(tmp_path)
    seen = []
    hdlr.run_step = lambda argv: seen.append(hdlr.step_env().get("LUX_RUN_EXTRA")) or 0
    run(hdlr, ["--to", "reconcile", "--prefix", str(tmp_path / "logs" / "b4")])
    rec = Run(str(tmp_path / "logs" / "b4")).record()
    assert rec["web"] is True and rec["stdout"] == "x.out" and rec["phases"] == ["artifacts", "reconcile"]
    assert seen == [None, None]


def test_a_dry_run_writes_no_record(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, ["--dry-run"])
    assert list(Path(hdlr.configs.log_dir).rglob("run.json")) == []


def test_refuses_while_a_build_runs(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    monkeypatch.setattr(Runs, "refuse_while_building",
                        lambda runs, cmd, force: (_ for _ in ()).throw(RuntimeError("running")))
    with pytest.raises(RuntimeError, match="running"):
        run(hdlr, [])
    assert hdlr.ran == []


def test_listed_by_help():
    from lux_pipeline.cli.help import list_commands
    assert "build" in dict(list_commands())


def test_the_identify_phase_steps_are_one_shot(tmp_path, monkeypatch):
    """identify, metatypes and write-refs run in one process each: the log
    level and a prefix, no worker options."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    prefix = str(tmp_path / "logs" / "b1")
    run(hdlr, ["--from", "identify", "--to", "identify", "--max-workers", "8", "--engine", "mp",
               "--no-ui", "--prefix", prefix, "--log", "DEBUG"])
    assert [a[4:] for a in hdlr.ran] == [
        ["identify", "--log", "DEBUG", "--prefix", f"{prefix}/identify"],
        ["metatypes", "--log", "DEBUG", "--prefix", f"{prefix}/metatypes"],
        ["write-refs", "--log", "DEBUG", "--prefix", f"{prefix}/write-refs"]]


def test_a_failed_identify_stops_before_metatypes(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path, {"identify": 1})
    with pytest.raises(RuntimeError, match=r"build stopped in identify"):
        run(hdlr, ["--skip", "artifacts"])
    assert [name_of(a) for a in hdlr.ran] == ["reconcile", "identify"]


# --- the stores the recordcaches were mapped with -------------------------------

import json

V1 = {"entity_judgments": {"generated_at": "2026-12-01", "md5": ["a"], "content": "A"},
      "rule_tables": {"generated_at": "2026-12-01", "md5": ["b"], "content": "B"},
      "record_fixes": {"generated_at": "2026-12-01", "md5": ["c"], "content": "C"},
      "pairs": {"generated_at": "2026-12-01", "md5": ["d"]},
      "google_sheets": {"generated_at": "2026-12-01", "md5": ["e", "f"]}}


def versions(**changed):
    """V1 with each named artifact's content `changed` (None: gone); every
    file made again, so a new md5 and generated_at for each."""
    out = json.loads(json.dumps(V1))
    for name, content in changed.items():
        if content is None:
            del out[name]
        else:
            out[name] = {"generated_at": "2026-12-17", "md5": ["new"]}
            if name in build.MAPPING_STORES:
                out[name]["content"] = content
    return out


def earlier_build(tmp_path, name="build-2026-12-01-000000", artifacts=V1, reconciled=True,
                  started=100.0):
    """A build's record under the log directory, as `lux build` leaves it."""
    d = tmp_path / "logs" / name
    d.mkdir(parents=True)
    steps = [{"phase": "artifacts", "started": started - 1}]
    if reconciled:
        steps.append({"phase": "reconcile", "started": started})
    rec = {"command": "build", "steps": steps, "exit": 0}
    if artifacts is not None:
        rec["artifacts"] = artifacts
    (d / "run.json").write_text(json.dumps(rec))
    return str(d)


@pytest.fixture
def now_reads(monkeypatch):
    """What `artifact_versions` says: `now_reads.set(before, after)` -- the
    versions before the artifacts phase runs, and after it."""
    state = {"calls": [V1]}

    def fake(cfgs):
        calls = state["calls"]
        return calls.pop(0) if len(calls) > 1 else calls[0]
    monkeypatch.setattr(build, "artifact_versions", fake)

    class Setter:
        @staticmethod
        def set(*seq):
            state["calls"] = list(seq)
    return Setter


def test_the_same_stores_as_the_last_build(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    # the sheet fetched again and pairs changed: neither is applied as records
    # are mapped; record_fixes compiled again from the sheet with the same fixes
    now_reads.set(versions(google_sheets="new", pairs="new", record_fixes="C"))
    hdlr = make(tmp_path)
    run(hdlr, ["--to", "reconcile"])
    assert [name_of(a) for a in hdlr.ran] == ["artifact", "reconcile"]


def test_a_store_changed_since_the_last_build_mapped(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    prev = earlier_build(tmp_path)
    now_reads.set(versions(record_fixes="new", rule_tables=None))
    hdlr = make(tmp_path)
    with pytest.raises(ValueError) as e:
        run(hdlr, [])
    assert "rule_tables, record_fixes changed since the build" in str(e.value)
    assert prev in str(e.value) and "lux build --clear" in str(e.value)
    assert hdlr.ran == []               # before anything runs


def test_force_builds_with_the_records_as_they_are(tmp_path, monkeypatch, now_reads, caplog):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    now_reads.set(versions(entity_judgments="new"))
    hdlr = make(tmp_path)
    with caplog.at_level("WARNING", logger="lux_pipeline"):
        run(hdlr, ["--to", "reconcile", "--force"])
    assert [name_of(a) for a in hdlr.ran] == ["artifact", "reconcile"]
    assert "entity_judgments changed since the build" in caplog.text


def test_a_full_clear_maps_every_record_again(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    now_reads.set(versions(entity_judgments="new"))
    hdlr = make(tmp_path)
    run(hdlr, ["--clear", "--to", "reconcile"])
    assert name_of(hdlr.ran[-1]) == "reconcile"


def test_clearing_some_sources_is_not_enough(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    now_reads.set(versions(entity_judgments="new"))
    hdlr = make(tmp_path)
    with pytest.raises(ValueError, match="--clear with --source clears only those sources"):
        run(hdlr, ["--clear", "--source", "ycba", "--to", "reconcile"])


def test_the_artifacts_phase_changing_a_store(tmp_path, monkeypatch, now_reads):
    """The stores match before the build; the artifacts phase compiles
    record_fixes again from a changed sheet: refused before reconcile."""
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    now_reads.set(V1, V1, versions(record_fixes="new"))
    status = tmp_path / "status.txt"
    hdlr = make(tmp_path)
    with pytest.raises(ValueError, match="record_fixes changed"):
        run(hdlr, ["--status-file", str(status)])
    assert [name_of(a) for a in hdlr.ran] == ["artifact"]
    assert "[Error] Stores changed since the last build mapped the records" in status.read_text()
    assert Run(hdlr.own_prefix).record()["exit"] not in (None, 0)


NO_CONTENT = {n: {k: v for k, v in e.items() if k != "content"} for n, e in V1.items()}


@pytest.mark.parametrize("earlier", [
    dict(artifacts=None),            # a record from before builds named their versions
    dict(artifacts={}),              # the manifest could not be read
    dict(artifacts=NO_CONTENT),      # a record from before builds kept the stores' entries
    dict(reconciled=False),          # --from merge: mapped nothing
])
def test_nothing_to_compare_with(tmp_path, monkeypatch, now_reads, earlier):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path, **earlier)
    now_reads.set(versions(entity_judgments="new"))
    hdlr = make(tmp_path)
    run(hdlr, ["--to", "reconcile"])
    assert name_of(hdlr.ran[-1]) == "reconcile"


def test_the_last_build_that_reconciled_is_compared(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path, "build-old", artifacts=versions(entity_judgments="x"), started=50)
    earlier_build(tmp_path, "build-new", started=100)
    earlier_build(tmp_path, "build-merge-only", artifacts=versions(entity_judgments="y"),
                  reconciled=False, started=200)
    now_reads.set(V1)
    hdlr = make(tmp_path)
    run(hdlr, ["--to", "reconcile"])
    prev = build.previous_build(str(tmp_path / "logs"), exclude=hdlr.own_prefix)
    assert prev[0].endswith("build-new")


def test_a_build_without_reconcile_is_not_checked(tmp_path, monkeypatch, now_reads):
    monkeypatch.chdir(tmp_path)
    earlier_build(tmp_path)
    now_reads.set(versions(entity_judgments="new"))
    hdlr = make(tmp_path)
    run(hdlr, ["--from", "merge"])
    assert [name_of(a) for a in hdlr.ran] == ["merge", "portal", "export", "export", "export"]


def test_mapping_stores_are_the_stores_mapping_applies():
    from lux_pipeline.artifacts.stores import entity_judgments, record_fixes, rule_tables
    assert set(build.MAPPING_STORES) == {entity_judgments.JudgmentStore.artifact, rule_tables.TableStore.artifact,
                                         record_fixes.FixesStore.artifact}


@pytest.mark.parametrize("argv,fresh", [
    (["--clear"], True), (["--clear", "--source", "ycba"], True), ([], False),
    (["--from", "reconcile"], False),
])
def test_reconcile_is_fresh_after_this_builds_clear(tmp_path, monkeypatch, argv, fresh):
    """The clear phase emptied the recordcaches of the sources reconcile
    reads, so its lookups there could only miss (backlog §4.4); a build
    without it, or picking up after one, keeps them."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)
    run(hdlr, [*argv, "--to", "reconcile", "--skip", "artifacts"])
    reconcile = next(a for a in hdlr.ran if name_of(a) == "reconcile")
    assert ("--fresh" in reconcile) is fresh


def test_a_failed_refs_export_fails_the_build(tmp_path, monkeypatch):
    """The reference graph is part of every build: its step failing fails
    the build as any step's does."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path)

    def run_step(argv):
        hdlr.ran.append(argv)
        return 4 if argv[5:7] == ["--type", "refs,nt"] else 0

    hdlr.run_step = run_step
    with pytest.raises(RuntimeError, match=r"build stopped in export: .* exited with 4"):
        run(hdlr, ["--from", "export", "--prefix", str(tmp_path / "logs" / "b3")])
    rec = Run(str(tmp_path / "logs" / "b3")).record()
    assert [(s["phase"], s["prefix"].rsplit(os.sep, 1)[-1], s["exit"]) for s in rec["steps"]] == [
        ("export", "export", 0), ("export", "export-triples", 4)]


# --- the timing report ---------------------------------------------------------


def timed(hdlr):
    """The merge step leaves a timing file, as its workers do."""
    ran = hdlr.run_step

    def run_step(argv):
        if name_of(argv) == "merge":
            from test_cli_timing_report import write_timing
            d = Path(hdlr.step_prefix(argv))
            d.mkdir(parents=True)
            write_timing(d, "merge", 0, 1234, 60.0, 30.0, {"read": (1234, 20.0)})
        return ran(argv)
    hdlr.run_step = run_step
    return os.path.join(hdlr.configs.log_dir, "timing-report.txt")


def test_the_end_of_a_build_writes_the_timing_report(tmp_path, capsys):
    from lux_pipeline.process.utils.timing_report import TimingReport
    hdlr = make(tmp_path)
    path = timed(hdlr)
    run(hdlr, [])
    text = Path(path).read_text()
    assert "1,234" in text and "merge" in text
    assert text == "\n".join(TimingReport(hdlr.configs.log_dir).lines()) + "\n"


def test_a_failed_upload_still_gets_a_timing_report(tmp_path, monkeypatch):
    hdlr = make(tmp_path, results={"upload": 1})
    monkeypatch.setattr(hdlr, "uploads_after", lambda p: ["x"] if p == "export" else [])
    path = timed(hdlr)
    with pytest.raises(RuntimeError, match="the uploads after export failed"):
        run(hdlr, [])
    assert os.path.exists(path)


def test_a_build_that_stops_leaves_the_last_report(tmp_path):
    hdlr = make(tmp_path, results={"export": 1})
    path = timed(hdlr)
    Path(path).write_text("the last build's\n")
    with pytest.raises(RuntimeError, match="stopped in export"):
        run(hdlr, [])
    assert Path(path).read_text() == "the last build's\n"


def test_no_timing_to_report_is_only_a_warning(tmp_path, caplog):
    hdlr = make(tmp_path)
    run(hdlr, [])
    assert "could not write the timing report" in caplog.text
    assert Run(hdlr.own_prefix).record()["exit"] == 0


def test_an_upload_after_the_artifacts_that_fails_is_a_failed_upload(tmp_path, monkeypatch):
    """Not mistaken for artifacts that could not be made, which the build
    may carry on without."""
    monkeypatch.chdir(tmp_path)
    hdlr = make(tmp_path, {"upload": 1})
    hdlr.configs.uploads = {"a": {"name": "a", "type": "upload", "after": "artifacts"}}
    with pytest.raises(RuntimeError, match="uploads after artifacts failed"):
        run(hdlr, [])
    assert name_of(hdlr.ran[-1]) == "export"
