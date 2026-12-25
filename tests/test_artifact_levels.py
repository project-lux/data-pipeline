"""Artifacts' warning and error levels and the sources an artifact is made
from (docs/artifacts.md, "Stale: warnings and errors", "Sources an
artifact needs"): `Artifact.stale` as ``(level, why)``, the record's
``sources`` checked before a generator runs (configured, datacache not
empty) and handed to it, a source loaded since as a warning,
``errorAgeDays``, and where the levels count: ``lux artifact``,
``lux testinstall``, ``lux build`` and `Config.artifact_path`. On the W00
installation, whose sources have filesystem datacaches; no database."""

import datetime
import json
import logging
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.config_checks import ArtifactCheck
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.cli import build, _entry as entry, testinstall
from webui_fixtures import make_configs, make_installation, use_installation

LOGGER = logging.getLogger("lux_pipeline")
NOW = datetime.datetime.now(datetime.timezone.utc)


@pytest.fixture(autouse=True)
def _fresh(monkeypatch):
    saved = (list(LOGGER.handlers), LOGGER.level)
    yield
    LOGGER.handlers[:], LOGGER.level = saved


def record(name="lines", files=("lines.txt",), **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": list(files), "rows": 3, **extra}


def install(tmp_path, *records):
    root = make_installation(tmp_path)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return root


def load_aat(cfgs, ident="300033618", mtime=None):
    """A record in aat's datacache (written as lux load writes it); `mtime`
    backdates or postdates the file."""
    dc = cfgs.artifacts_cache.datacache("aat")
    dc[ident] = {"id": f"http://vocab.getty.edu/aat/{ident}", "type": "Type"}
    if mtime is not None:
        for f in Path(dc.directory).iterdir():
            if f.name.startswith(ident):
                os.utime(f, (mtime, mtime))


# --- levels --------------------------------------------------------------------------------


def test_age_is_a_warning_then_an_error(tmp_path):
    install(tmp_path, record(maxAgeDays=30, errorAgeDays=365))
    cache = make_configs(tmp_path).artifacts_cache
    cache.artifact("lines").make()
    assert cache.artifact("lines").stale() is None
    days = lambda n: NOW + datetime.timedelta(days=n)
    assert cache.artifact("lines", now=days(31)).stale() == \
        ("warning", "made 31 days ago, more than its maxAgeDays of 30")
    assert cache.artifact("lines", now=days(366)).stale() == \
        ("error", "made 366 days ago, more than its errorAgeDays of 365")


def test_an_error_is_reported_before_a_warning(tmp_path):
    install(tmp_path, record(maxAgeDays=1, errorAgeDays=10))
    cfgs = make_configs(tmp_path)
    cfgs.artifacts_cache.artifact("lines").make()
    cfgs.artifacts["lines"]["rows"] = 4      # the record changed: a warning
    later = NOW + datetime.timedelta(days=11)
    assert cfgs.artifacts_cache.artifact("lines", now=later).stale()[0] == "error"


def test_status_rows_carry_the_level(tmp_path):
    install(tmp_path, record("a", ["a.txt"]), record("b", ["b.txt"], maxAgeDays=0))
    cache = make_configs(tmp_path).artifacts_cache
    cache.artifact("b").make()
    time.sleep(0.01)
    rows = {r["name"]: r for r in cache.status()}
    assert (rows["a"]["level"], rows["a"]["stale"]) == ("error", "never made")
    assert rows["b"]["level"] == "warning" and "maxAgeDays of 0" in rows["b"]["stale"]


# --- sources ------------------------------------------------------------------------------------


def test_a_source_not_configured_is_an_error_everywhere(tmp_path):
    install(tmp_path, record(sources=["wikidata"]))
    cfgs = make_configs(tmp_path)
    cache = cfgs.artifacts_cache
    assert cache.artifact("lines").stale() == ("error", "never made")
    with pytest.raises(ArtifactError, match="lines is made from wikidata: source wikidata is "
                                            "not configured"):
        cache.artifact("lines").make()
    assert cache.entries() == {}
    assert "made from wikidata, which this configuration does not have: lux artifact will " \
           "refuse to make it" in ArtifactCheck("lines", cfgs.artifacts["lines"],
                                                                  cfgs).own_problems()


def test_an_empty_datacache_stops_the_artifact_being_made(tmp_path):
    install(tmp_path, record(sources=["aat"]))
    cfgs = make_configs(tmp_path)
    with pytest.raises(ArtifactError, match=r"source aat's datacache is empty: "
                                            r"lux load --source aat"):
        cfgs.artifacts_cache.artifact("lines").make()
    assert not os.path.exists(cfgs.artifacts_cache.manifest_path)


def test_a_loaded_source_is_handed_to_the_generator(tmp_path, monkeypatch):
    install(tmp_path, record(sources=["aat"]))
    cfgs = make_configs(tmp_path)
    load_aat(cfgs, mtime=time.time() - 60)
    seen = {}
    import artifact_fixtures
    real = artifact_fixtures.Lines.generate

    def generate(self, out_dir):
        seen.update(self.sources)
        return real(self, out_dir)
    monkeypatch.setattr(artifact_fixtures.Lines, "generate", generate)
    cfgs.artifacts_cache.artifact("lines").make()
    assert list(seen) == ["aat"] and seen["aat"] is cfgs.external["aat"]
    # building the datacache to check it did not build the source
    assert cfgs.external["aat"].get("datacache") is None
    assert cfgs.artifacts_cache.artifact("lines").stale() is None


def test_a_source_loaded_since_is_a_warning(tmp_path):
    install(tmp_path, record(sources=["aat"]))
    cfgs = make_configs(tmp_path)
    load_aat(cfgs, mtime=time.time() - 60)
    cfgs.artifacts_cache.artifact("lines").make()
    load_aat(cfgs, "300033619", mtime=time.time() + 60)
    cache = make_configs(tmp_path).artifacts_cache       # a new process reads it again
    assert cache.artifact("lines").stale() == ("warning", "aat loaded since it was made")
    # a worker reading the artifact does not open the datacache
    assert cache.artifact("lines", check_sources=False).stale() is None


def test_the_class_names_the_sources_when_the_record_does_not(tmp_path):
    install(tmp_path, record(generatorClass="artifact_fixtures.FromWikidata"),
            record("b", ["b.txt"], generatorClass="artifact_fixtures.FromWikidata",
                   sources=["aat"]))
    cache = make_configs(tmp_path).artifacts_cache
    assert cache.artifact("lines").sources == ["wikidata"]
    assert cache.artifact("b").sources == ["aat"]            # the record's own


def test_a_datacache_that_cannot_be_read_is_a_warning(tmp_path, monkeypatch):
    install(tmp_path, record(sources=["aat"]))
    cfgs = make_configs(tmp_path)
    load_aat(cfgs, mtime=time.time() - 60)
    cfgs.artifacts_cache.artifact("lines").make()
    cache = make_configs(tmp_path).artifacts_cache

    class Down:
        def latest(self):
            raise ConnectionError("no server")
    monkeypatch.setattr(cache, "datacache", lambda source: Down())
    level, why = cache.artifact("lines").stale()
    assert level == "warning" and "cannot be read: ConnectionError: no server" in why
    with pytest.raises(ArtifactError, match="cannot be read"):
        cache.artifact("lines").make()


def test_record_checks_for_sources_and_ages(tmp_path):
    install(tmp_path)
    cfgs = make_configs(tmp_path)
    found = ArtifactCheck(
        "lines", record(sources="aat", maxAgeDays=30, errorAgeDays=10), cfgs).own_problems()
    assert "sources should be a list of source names, not 'aat'" in found
    assert "warning: errorAgeDays (10) is less than maxAgeDays (30): it is an error before it " \
           "is a warning" in found
    assert ArtifactCheck("lines", record(sources=["aat"], errorAgeDays=-1),
                                          cfgs).own_problems() == ["errorAgeDays should not be negative, not -1"]


# --- where the levels count ---------------------------------------------------------------------


def test_lux_artifact_lists_levels_and_remakes_both(tmp_path, monkeypatch, capsys):
    use_installation(monkeypatch, install(tmp_path, record("a", ["a.txt"]),
                                          record("b", ["b.txt"], maxAgeDays=0)))
    assert entry.run(["artifact", "--no-ui", "--type", "b"]) == 0
    capsys.readouterr()
    time.sleep(0.01)
    assert entry.run(["artifact", "--no-ui"]) == 0
    out = capsys.readouterr().out
    assert "error: never made" in out and "warning: made 0 days ago" in out
    assert entry.run(["artifact", "--no-ui", "--stale"]) == 0
    made = json.loads(Path(tmp_path, "data/files/artifacts/manifest.json").read_text())
    assert sorted(made) == ["a", "b"]


def check(cfgs):
    h = testinstall.CommandHandler.__new__(testinstall.CommandHandler)
    h.cfgs = cfgs
    return h.check_artifacts()


def test_testinstall_fails_on_an_error_and_warns_on_a_warning(tmp_path):
    install(tmp_path, record(maxAgeDays=0))
    cfgs = make_configs(tmp_path)
    with pytest.raises(RuntimeError, match=r"1 of 1 not usable: lines \(never made\)"):
        check(cfgs)
    cfgs.artifacts_cache.artifact("lines").make()
    time.sleep(0.01)
    with pytest.raises(testinstall.Advice, match="1 of 1 stale: lines"):
        check(cfgs)
    cfgs.artifacts["lines"]["maxAgeDays"] = None
    cfgs.artifacts_cache.artifact("lines").make()
    assert check(cfgs).startswith("1 current in ")


def test_build_refuses_to_start_on_an_error(tmp_path, caplog):
    install(tmp_path, record(sources=["aat"]))
    cfgs = make_configs(tmp_path)
    with pytest.raises(ValueError, match=r"artifacts not usable: lines \(never made"):
        build.check_artifacts(cfgs)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        rows = build.check_artifacts(cfgs, force=True)
    assert [r["name"] for r in rows] == ["lines"]
    assert "building with --force although artifacts are not usable" in caplog.text
    # the datacache opened to check aat was closed again
    assert cfgs.artifacts_cache._datacaches == {}


def test_build_logs_a_warning_and_starts(tmp_path, caplog):
    install(tmp_path, record(maxAgeDays=0))
    cfgs = make_configs(tmp_path)
    cfgs.artifacts_cache.artifact("lines").make()
    time.sleep(0.01)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        build.check_artifacts(cfgs)
    assert "artifact lines is stale: made 0 days ago" in caplog.text


def test_the_build_command_stops_before_its_first_step(tmp_path, monkeypatch):
    use_installation(monkeypatch, install(tmp_path, record()))
    ran = []
    monkeypatch.setattr(build.CommandHandler, "run_step", lambda self, argv: ran.append(argv) or 0)
    # without the artifacts phase nothing makes it
    assert entry.run(["build", "--no-ui", "--skip", "artifacts"]) == 1
    assert ran == []
    # (no google_sheets record here: no sheets phase)
    assert entry.run(["build", "--no-ui", "--force", "--to", "artifacts"]) == 0
    assert ran


# --- lux build's artifacts phase ---------------------------------------------------------


def stub_steps(monkeypatch, artifact_exit=0, make=None):
    """Steps recorded, not run; the artifact step exits `artifact_exit`
    after `make()`."""
    ran = []

    def run_step(self, argv):
        command = argv[4]
        ran.append(command)
        if command == "artifact":
            assert argv[5] == "--stale" and "--force" not in argv
            if make:
                make()
            return artifact_exit
        return 0
    monkeypatch.setattr(build.CommandHandler, "run_step", run_step)
    return ran


def test_the_artifacts_phase_makes_them_before_they_are_read(tmp_path, monkeypatch, caplog):
    use_installation(monkeypatch, install(tmp_path, record()))
    ran = stub_steps(monkeypatch)
    # never made, but the artifacts phase makes it before anything reads it
    with caplog.at_level(logging.INFO, logger="lux_pipeline"):
        assert entry.run(["build", "--no-ui", "--to", "reconcile"]) == 0
    # no google_sheets record here: no sheets phase
    assert ran == ["artifact", "reconcile"]
    assert "artifact lines (never made) is made by this build before it is read" in caplog.text


def test_a_source_not_loaded_stops_the_build_before_its_first_step(tmp_path, monkeypatch):
    # making it again cannot mend that, so the artifacts phase is no help
    use_installation(monkeypatch, install(tmp_path, record(sources=["aat"])))
    ran = stub_steps(monkeypatch)
    assert entry.run(["build", "--no-ui"]) == 1
    assert ran == []


def test_a_store_whose_member_cannot_be_made_stops_it_too(tmp_path):
    install(tmp_path, record(sources=["aat"]),
            record("pairs", ["pairs.lmdb"], generatorClass="lux_pipeline.artifacts.stores.pairs.Pairs",
                   artifacts=["lines"]),
            record("other"))
    cfgs = make_configs(tmp_path)
    assert cfgs.artifacts_cache.artifact("pairs").cannot_make() == \
        ["member lines: source aat's datacache is empty: lux load --source aat"]
    assert build.made_by_phases(cfgs, ["artifacts"]) == ["other"]
    load_aat(cfgs)
    cfgs.artifacts_cache.close()
    assert build.made_by_phases(cfgs, ["artifacts"]) == ["lines", "other", "pairs"]


def test_an_artifact_left_unusable_stops_the_build(tmp_path, monkeypatch, caplog):
    use_installation(monkeypatch, install(tmp_path, record()))
    ran = stub_steps(monkeypatch, artifact_exit=1)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert entry.run(["build", "--no-ui", "--to", "reconcile"]) == 1
    assert ran == ["artifact"]
    assert "artifacts not usable: lines (never made)" in caplog.text
    assert "artifacts/driver.log says why" in caplog.text
    # --force carries on with what there is
    ran.clear()
    assert entry.run(["build", "--no-ui", "--to", "reconcile", "--force"]) == 0
    assert ran == ["artifact", "reconcile"]


def test_an_artifact_not_made_again_but_usable_does_not(tmp_path, monkeypatch, caplog):
    root = install(tmp_path, record(maxAgeDays=0))
    use_installation(monkeypatch, root)
    make_configs(tmp_path).artifacts_cache.artifact("lines").make()
    time.sleep(0.01)
    ran = stub_steps(monkeypatch, artifact_exit=1)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert entry.run(["build", "--no-ui", "--to", "reconcile"]) == 0
    assert ran == ["artifact", "reconcile"]
    assert "artifact lines is stale: made 0 days ago" in caplog.text
    assert "none is unusable, so the build carries on" in caplog.text
    run = json.loads(next(Path(tmp_path).rglob("build-*/run.json")).read_text())
    step = next(s for s in run["steps"] if s["phase"] == "artifacts")
    assert step["exit"] == 1 and step["prefix"].endswith("/artifacts")
    assert "lines" in run["artifacts"]


def test_what_the_artifacts_phase_made_is_what_the_build_records(tmp_path, monkeypatch):
    use_installation(monkeypatch, install(tmp_path, record()))
    stub_steps(monkeypatch,
               make=lambda: make_configs(tmp_path).artifacts_cache.artifact("lines").make())
    assert entry.run(["build", "--no-ui", "--to", "artifacts"]) == 0
    run = json.loads(next(Path(tmp_path).rglob("build-*/run.json")).read_text())
    assert list(run["artifacts"]) == ["lines"]


def test_artifact_path_logs_an_error_level_one_as_an_error(tmp_path, caplog, monkeypatch):
    install(tmp_path, record(errorAgeDays=0))
    cfgs = make_configs(tmp_path)
    cfgs.artifacts_cache.artifact("lines").make()
    time.sleep(0.01)
    with caplog.at_level(logging.WARNING, logger="lux_pipeline"):
        assert cfgs.artifact_path("lines") == os.path.join(cfgs.artifacts_dir, "lines.txt")
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "artifact lines is stale (error: made 0 days ago" in \
        errors[0].getMessage()
