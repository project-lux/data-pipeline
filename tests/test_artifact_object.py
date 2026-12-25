"""`Artifact` (`artifacts/artifact.py`): one artifact of an `ArtifactCache`,
its record, `ArtifactRecord` and manifest entry, each read once.
`ArtifactCache.status` reads the manifest once and builds each artifact's
`ArtifactRecord` once, however many members, inputs and stale artifacts
there are. On the W00 installation, with tests/artifact_fixtures.py's
generators; no database."""

import datetime
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))

from lux_pipeline.artifacts import record as record_module
from lux_pipeline.artifacts.artifact import Artifact
from lux_pipeline.artifacts.base import ArtifactError
from lux_pipeline.artifacts.cache import ArtifactCache
from lux_pipeline.artifacts.record import ArtifactRecord
from webui_fixtures import make_configs, make_installation

EJ = "lux_pipeline.artifacts.stores.entity_judgments.EntityJudgments"
AAT = "http://vocab.getty.edu/aat/"
ROW_KEYS = {"name", "configured", "files", "rows", "generated_at", "age_days", "max_age_days",
            "error_age_days", "sources", "artifacts", "inputs", "level", "stale", "do",
            "blocked", "derived_from", "load_rows", "note"}


def lines(name, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Lines",
            "files": [f"{name}.txt"], "rows": 2, **extra}


def judged(name, n, **extra):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Judged",
            "files": [f"{name}.json"], "judgments": [[f"{AAT}{n}", {"id": None}]], **extra}


def store(name, members):
    return {"name": name, "type": "artifact", "generatorClass": EJ,
            "files": [f"{name}.lmdb"], "artifacts": members}


def reader(name, inputs):
    return {"name": name, "type": "artifact", "generatorClass": "artifact_fixtures.Reader",
            "files": [f"{name}.txt"], "inputs": inputs}


def install(tmp_path, *records):
    root = make_installation(tmp_path)
    for rec in records:
        (root / "config_cache" / f"{rec['name']}.json").write_text(json.dumps(rec, indent=2))
    return root


def cache_for(tmp_path, *records):
    return make_configs(install(tmp_path, *records)).artifacts_cache


def several(tmp_path):
    """Two stores sharing members (one never made, one a member with a
    source not loaded), an artifact reading inputs, one made and current,
    and a manifest entry with no record."""
    cache = cache_for(tmp_path, judged("ja", 1), judged("jb", 2), judged("jc", 3, sources=["aat"]),
                      store("ej_one", ["ja", "jb"]), store("ej_two", ["ja", "jb", "jc"]),
                      lines("plain"), reader("reads", ["plain", "jc"]))
    for name in ("ja", "jb", "ej_one", "plain"):
        cache.artifact(name).make()
    manifest = json.loads(Path(cache.manifest_path).read_text())
    manifest["gone"] = manifest["plain"]
    Path(cache.manifest_path).write_text(json.dumps(manifest))
    return cache


def count_calls(monkeypatch, cls, method):
    calls = []
    real = getattr(cls, method)

    def counted(self, *a, **kw):
        calls.append(self)
        return real(self, *a, **kw)
    monkeypatch.setattr(cls, method, counted)
    return calls


# --- read once ------------------------------------------------------------------------------------


def test_status_reads_the_manifest_once(tmp_path, monkeypatch):
    cache = several(tmp_path)
    parses = count_calls(monkeypatch, ArtifactCache, "entries")
    rows = cache.status()
    # stale ones (their members and inputs asked about too) and a current one
    assert {r["level"] for r in rows} == {None, "warning", "error"}
    assert len(parses) == 1


def test_status_builds_one_artifact_record_per_artifact(tmp_path, monkeypatch):
    cache = several(tmp_path)
    built = count_calls(monkeypatch, record_module.ArtifactRecord, "__init__")
    rows = cache.status()
    assert len(rows) == 8
    assert len(built) == len(rows)


def test_an_artifact_reads_the_manifest_once_for_every_question(tmp_path, monkeypatch):
    cache = several(tmp_path)
    parses = count_calls(monkeypatch, ArtifactCache, "entries")
    two = cache.artifact("ej_two")
    assert parses == []                     # nothing read when built
    assert two.stale_step()[0] == "error"
    two.needed_problems()
    two.cannot_make_steps()
    two.member_versions()
    assert len(parses) == 1


def test_making_reads_the_manifest_again(tmp_path):
    cache = cache_for(tmp_path, judged("ja", 1), store("ej", ["ja"]))
    ej = cache.artifact("ej")
    assert ej.needed_problems() == ["member ja: never made"]
    cache.artifact("ja").make()
    # the member made since this one first read the manifest: make sees it
    entry = ej.make()
    assert entry["artifacts"]["ja"]["md5"] == [cache.artifact("ja").entry["files"][0]["md5"]]
    assert ej.entry == entry and ej.stale() is None


# --- the object -------------------------------------------------------------------------------


def test_an_artifact_holds_its_record_and_entry(tmp_path):
    cache = cache_for(tmp_path, judged("ja", 1), judged("off", 2, disabled=True),
                      judged("jb", 3), store("ej", ["ja", "jb"]), lines("loaded", sources="aat"),
                      reader("reads", ["loaded"]))
    ej = cache.artifact("ej")
    assert isinstance(ej, Artifact) and ej.name == "ej" and ej.cache is cache
    assert ej.record is cache.record("ej") and ej.configured
    assert ej.artifact_record.data is ej.record
    assert ej.files == ["ej.lmdb"]
    assert ej.members == ["ja", "jb"] and ej.disabled_members == []
    assert ej.generator == EJ and ej.sha256 == ArtifactRecord(ej.record).sha256
    assert ej.entry is None and ej.path() is None
    assert ej.check_sources and ej.now is None
    assert cache.artifact("loaded").sources == ["aat"]
    assert cache.artifact("reads").inputs == ["loaded"]
    assert not ej.is_index
    # a disabled record is not configured
    with pytest.raises(ArtifactError, match="no artifact record 'off'"):
        cache.artifact("off")
    with pytest.raises(ArtifactError, match="no artifact record 'nonesuch'"):
        cache.artifact("nonesuch")
    entry = cache.artifact("ja").make()
    ja = cache.artifact("ja")
    assert ja.entry == entry and ja.path() == cache.file_path("ja.json")
    assert ja.file_name() == "ja.json"
    with pytest.raises(ArtifactError, match="not one of artifact ja's files"):
        ja.file_name("other.json")


def test_the_factory_sets_the_entry_now_and_check_sources(tmp_path):
    cache = cache_for(tmp_path, lines("loaded", sources=["aat"], maxAgeDays=30))
    made = {"generated_at": "2026-12-01T00:00:00+00:00", "files": []}
    later = datetime.datetime(2026, 12, 20, tzinfo=datetime.timezone.utc)
    a = cache.artifact("loaded", entry=made, check_sources=False, now=later)
    assert a.entry is made and not a.check_sources and a.now == later
    # an entry given is not read from the manifest; a file missing is the error
    assert a.stale() == ("error", "loaded.txt missing")
    assert cache.artifact("loaded", entry={}).stale() == ("error", "never made")


def test_status_rows_are_the_artifacts_rows(tmp_path):
    cache = several(tmp_path)
    now = datetime.datetime(2026, 12, 25, tzinfo=datetime.timezone.utc)
    rows = {r["name"]: r for r in cache.status(now=now)}
    assert all(set(r) == ROW_KEYS for r in rows.values())
    for name in cache.records:
        assert cache.artifact(name, now=now).status_row() == rows[name]
    assert rows["gone"]["configured"] is False
    assert rows["gone"]["stale"] == "no configuration record"
