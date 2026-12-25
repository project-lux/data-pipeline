"""`lux pg-maintain`: which tables each action reaches, the order the
actions run in, the guards on --rewrite, the build-in-progress refusal,
and non-Postgres stores being skipped -- against stub configurations whose
stores record what was asked of them."""

import logging
import re
import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from lux_pipeline.cli import pg_maintain
from lux_pipeline.cli.pg_maintain import CommandHandler
from lux_pipeline.progress import Runs
from lux_pipeline.storage.cache.postgres import PooledCache
from lux_pipeline.storage.idmap import postgres


class PgCache(PooledCache):
    """A Postgres cache (a `PostgresStorage`), with no connection."""

    def __init__(self, label, log):
        self.label, self.log = label, log

    def optimize(self):
        self.log.append(("vacuum", self.label))

    def bloat_line(self):
        self.log.append(("bloat", self.label))
        return f"{self.label}: 1 live rows"

    def drop_time_index(self):
        self.log.append(("drop_time_index", self.label))
        return self.label.endswith("recordcache")

    def rewrite(self):
        self.log.append(("rewrite", self.label))

    def identifier_to_text(self):
        self.log.append(("identifier_text", self.label))
        return self.label != "merged.datacache"


class LmdbCache:
    """Not Postgres: none of the maintenance methods."""


class IdMap(postgres.IdMap):
    """The Postgres idmap, with no connection."""

    def __init__(self, log):
        self.log = log
        self.keep_missing = []

    def optimize(self):
        self.log.append(("vacuum", "idmap"))

    def index_sizes(self):
        return {"idmap_pkey": 5 * 1024 ** 3, "idmap_yuid_idx": 3 * 1024 ** 3}

    def ensure_covering_indexes(self, drop_old=True):
        self.log.append(("covering", drop_old))

    def missing_summary(self):
        return 12, "__20260901__"

    def missing_member_summary(self):
        return 30, "__20260801__"

    @staticmethod
    def expiry_token(days, now=None):
        return f"__days{days}__"

    def expire_yuids(self, cutoff, dry_run=False, **scope):
        self.log.append(("expire", cutoff, dry_run, *([scope] if scope else [])))
        return {"yuids": 5, "members": 9, "uris": 3, "cutoff": cutoff}

    # what expiry_report says: missing = outside + recent + kept + expiring
    report = {"yuids": {"missing": 12, "oldest": "__20260901__", "outside": 0, "recent": 4,
                        "kept": 3, "expiring": 5, "members": 9},
              "uris": {"missing": 30, "oldest": "__20260801b__", "outside": 0, "recent": 20,
                       "kept": 7, "expiring": 3}}

    def expiry_report(self, cutoff, **scope):
        self.log.append(("report", cutoff, *([scope] if scope else [])))
        return {**self.report, "cutoff": cutoff}

    def expiry_prefixes(self, entries):
        if "nonsense" in entries:
            raise ValueError("'nonsense' is neither a source")
        return [f"{e}:" for e in entries]


class StubConfigs:
    def __init__(self):
        self.log = []

        def caches(name, types):
            return {"name": name, **{t: PgCache(f"{name}.{t}", self.log) for t in types}}
        self.internal = {"ycba": caches("ycba", ("datacache", "recordcache"))}
        self.external = {"aat": caches("aat", ("datacache", "recordcache")),
                         "lcnaf": {"name": "lcnaf", "datacache": LmdbCache(),
                                   "recordcache": PgCache("lcnaf.recordcache", self.log)}}
        self.results = {"merged": caches("merged", ("recordcache", "datacache"))}
        self.idmap = IdMap(self.log)
        self.map_stores = {"idmap": {"name": "idmap", "store": self.idmap},
                           "all_refs": {"name": "all_refs", "store": object()}}

    def get_idmap(self):
        return self.idmap


@pytest.fixture(autouse=True)
def _info(caplog):
    # what the command reports is logged, so it is in the run's driver.log
    caplog.set_level(logging.INFO, logger="lux_pipeline")


@pytest.fixture
def run(monkeypatch):
    refused = []
    monkeypatch.setattr(Runs, "refuse_while_building",
                        lambda runs, cmd, force=False: refused.append((cmd, force)))

    def run(*rest, source=None, cfgs=None):
        cfgs = cfgs or StubConfigs()
        out = CommandHandler(cfgs).process(Namespace(command="pg-maintain", source=source),
                                           list(rest))
        return cfgs, out, refused
    return run


def test_vacuum_walks_the_tables_manage_data_did(run, caplog):
    cfgs, out, refused = run("--vacuum")
    # every source's datacache / recordcache, the results' recordcache;
    # the merged datacache is not among them
    assert [x[1] for x in cfgs.log] == [
        "ycba.datacache", "ycba.recordcache",
        "aat.datacache", "aat.recordcache", "lcnaf.recordcache",
        "merged.recordcache"]
    assert all(x[0] == "vacuum" for x in cfgs.log)
    assert "skipped, not Postgres tables: lcnaf datacache" in caplog.text
    assert out["skipped"] == ["lcnaf datacache"]
    assert refused == [("pg-maintain", False)]


def test_optimize_is_vacuum(run):
    cfgs, out, _ = run("--optimize", source="aat")
    assert out["actions"] == ["vacuum"]
    assert cfgs.log == [("vacuum", "aat.datacache"), ("vacuum", "aat.recordcache")]


def test_source_and_cache_narrow_it(run):
    cfgs, _, _ = run("--vacuum", "--cache", "recordcache", source="internal")
    assert cfgs.log == [("vacuum", "ycba.recordcache")]
    cfgs, _, _ = run("--vacuum", "--cache", "datacache", source="ycba")
    assert cfgs.log == [("vacuum", "ycba.datacache")]


def test_maps_join_vacuum_and_bloat(run, caplog):
    cfgs, out, _ = run("--vacuum", "--bloat", "--map", "idmap,all_refs", "--cache", "datacache",
                       source="aat")
    assert cfgs.log == [("bloat", "aat.datacache"), ("vacuum", "aat.datacache"),
                        ("vacuum", "idmap")]
    text = caplog.text
    assert "map idmap: idmap_pkey 5.0GB, idmap_yuid_idx 3.0GB" in text
    assert out["skipped"] == ["map all_refs"]


def test_actions_run_in_order(run):
    cfgs, out, _ = run("--vacuum", "--rewrite", "--bloat", "--drop-time-indexes",
                       "--identifier-text", "--idmap-indexes", "--expire-yuids", "180",
                       "--cache", "recordcache", source="aat")
    assert out["actions"] == ["bloat", "drop_time_indexes", "identifier_text", "idmap_indexes",
                              "rewrite", "expire_yuids", "vacuum"]
    assert [x[0] for x in cfgs.log] == ["bloat", "drop_time_index", "identifier_text",
                                        "covering", "rewrite", "report", "expire",
                                        "vacuum"]


def test_expire_yuids_reports_and_deletes(run, caplog):
    cfgs, out, refused = run("--expire-yuids", "180")
    assert cfgs.log == [("report", "__days180__"), ("expire", "__days180__", False)]
    assert out["expired"] == {"yuids": 5, "members": 9, "uris": 3, "cutoff": "__days180__"}
    lines = [r.getMessage() for r in caplog.records]
    start = lines.index("Expiring what has been missing since before __days180__ (180 days)")
    assert lines[start + 1:start + 10] == [
        "YUIDs no cluster took: 12, the first missing since 2026-09-01",
        "  missing since __days180__ or later, kept for now: 4",
        "  missing longer, kept by keepMissing:              3",
        "  missing longer, to delete:                        5, with their 9 member rows",
        "Member URIs no cluster took, under a YUID that stays: 30, "
        "the first missing since 2026-08-01",
        "  missing since __days180__ or later, kept for now: 20",
        "  missing longer, kept by keepMissing:               7",
        "  missing longer, to delete:                         3",
        "Deleted 5 YUIDs and their 9 member rows, and 3 member URIs"]
    assert refused == [("pg-maintain", False)]


def test_expire_yuids_dry_run_only_reports(run, caplog):
    cfgs, out, _ = run("--expire-yuids", "0", "--dry-run")
    assert cfgs.log == [("report", "__days0__")]
    assert out["expired"] == {"yuids": 5, "members": 9, "uris": 3, "cutoff": "__days0__"}
    text = caplog.text
    assert "(0 days): a dry run, nothing is deleted" in text
    assert "missing longer, would be deleted: 5, with their 9 member rows" in squeezed(text)
    assert "Deleted" not in text


def test_nothing_expiring_deletes_nothing(run, caplog):
    """Everything missing long enough is kept: the counts say why, and
    the deletes' scans are not run at all."""
    cfgs = StubConfigs()
    cfgs.idmap.report = {"yuids": {"missing": 274117, "oldest": "__20261112__", "outside": 0,
                                   "recent": 1000, "kept": 273117, "expiring": 0, "members": 0},
                         "uris": {"missing": 0, "oldest": None, "outside": 0, "recent": 0,
                                  "kept": 0, "expiring": 0}}
    _, out, _ = run("--expire-yuids", "14", cfgs=cfgs)
    assert cfgs.log == [("report", "__days14__")]
    assert out["expired"]["yuids"] == out["expired"]["uris"] == 0
    text = caplog.text
    assert "missing longer, kept by keepMissing: 273,117" in squeezed(text)
    assert "Member URIs no cluster took, under a YUID that stays: none" in text
    assert "Nothing to delete" in text


def squeezed(text):
    """The report's lines with their alignment taken out."""
    return re.sub(r" {2,}", " ", text)


def test_expire_yuids_needs_the_postgres_idmap_and_a_sane_number(run):
    cfgs = StubConfigs()
    cfgs.idmap = object()
    with pytest.raises(ValueError, match="not the Postgres one"):
        run("--expire-yuids", "30", cfgs=cfgs)
    with pytest.raises(ValueError, match="0 or more"):
        run("--expire-yuids", "-1")
    with pytest.raises(ValueError, match="--dry-run goes with --expire-yuids"):
        run("--vacuum", "--dry-run")


def test_bloat_alone_never_refuses(run, caplog):
    _, _, refused = run("--bloat")
    assert refused == []
    assert "ycba.datacache: 1 live rows" in caplog.text


def test_force_reaches_the_refusal(run):
    _, _, refused = run("--vacuum", "--force", source="aat")
    assert refused == [("pg-maintain", True)]


def test_a_running_build_stops_it_before_anything(monkeypatch):
    def refuse(runs, cmd, force=False):
        raise RuntimeError("a build is running")
    monkeypatch.setattr(Runs, "refuse_while_building", refuse)
    cfgs = StubConfigs()
    with pytest.raises(RuntimeError, match="a build is running"):
        CommandHandler(cfgs).process(Namespace(command="pg-maintain", source=None), ["--vacuum"])
    assert cfgs.log == []


@pytest.mark.parametrize("source,rest,match", [
    (None, ["--rewrite", "--cache", "datacache"], "name the sources"),
    ("all", ["--rewrite", "--cache", "datacache"], "name the sources"),
    ("external", ["--rewrite", "--cache", "datacache"], "name the sources"),
    ("aat", ["--rewrite"], "--rewrite needs --cache"),
])
def test_rewrite_only_takes_named_tables(run, source, rest, match):
    with pytest.raises(ValueError, match=match):
        run(*rest, source=source)


def test_rewrite_named(run):
    cfgs, _, _ = run("--rewrite", "--cache", "datacache", source="aat,ycba")
    # in the order named
    assert cfgs.log == [("rewrite", "aat.datacache"), ("rewrite", "ycba.datacache")]


def test_drop_time_indexes(run, caplog):
    cfgs, _, _ = run("--drop-time-indexes", source="aat")
    assert [x[0] for x in cfgs.log] == ["drop_time_index", "drop_time_index"]
    assert "dropped 1 insert_time index(es)" in caplog.text


def test_idmap_indexes_and_keep_old(run):
    cfgs, _, _ = run("--idmap-indexes")
    assert cfgs.log == [("covering", True)]
    cfgs, _, _ = run("--idmap-indexes", "--keep-old-index")
    assert cfgs.log == [("covering", False)]


def test_idmap_indexes_need_the_postgres_idmap(run):
    cfgs = StubConfigs()
    cfgs.idmap = object()
    with pytest.raises(ValueError, match="not the Postgres one"):
        run("--idmap-indexes", cfgs=cfgs)


def test_nothing_to_do_and_stray_options(run):
    with pytest.raises(ValueError, match="Nothing to do"):
        run()
    with pytest.raises(ValueError, match="--keep-old-index goes with --idmap-indexes"):
        run("--vacuum", "--keep-old-index")


def test_unknown_names_fail_before_anything_runs(run):
    with pytest.raises(ValueError, match="Unknown source: nope"):
        run("--vacuum", source="aat,nope")
    with pytest.raises(ValueError, match="Unknown map: nomap"):
        run("--vacuum", "--map", "nomap")


def test_listed():
    from lux_pipeline.cli.help import list_commands
    assert dict(list_commands())["pg-maintain"].startswith("Maintain the Postgres tables")


def test_identifier_text_reaches_every_cache_with_an_identifier(run, caplog):
    cfgs, _, refused = run("--identifier-text")
    # unlike --vacuum's list: the results' datacache has an identifier
    # column too
    assert cfgs.log == [("identifier_text", t) for t in (
        "ycba.datacache", "ycba.recordcache",
        "aat.datacache", "aat.recordcache", "lcnaf.recordcache",
        "merged.datacache", "merged.recordcache")]
    text = caplog.text
    assert "made 6 identifier column(s) text" in text
    assert "skipped, not Postgres tables: lcnaf datacache" in text
    assert refused == [("pg-maintain", False)]


def test_identifier_text_with_other_actions_keeps_their_tables(run):
    cfgs, _, _ = run("--identifier-text", "--vacuum", source="ycba")
    assert [x[1] for x in cfgs.log if x[0] == "identifier_text"] == [
        "ycba.datacache", "ycba.recordcache"]
    assert [x[1] for x in cfgs.log if x[0] == "vacuum"] == ["ycba.datacache", "ycba.recordcache"]


def test_identifier_text_narrowed_by_cache(run):
    cfgs, _, _ = run("--identifier-text", "--cache", "datacache", source="aat")
    assert cfgs.log == [("identifier_text", "aat.datacache")]


def test_expiring_yuids_says_the_idmap_needs_backing_up_again(run, caplog):
    cfgs = StubConfigs()
    cfgs.idmap_name = "idmap"
    cfgs.uploads = {"idmap_backup": {"name": "idmap_backup", "type": "upload",
                                     "uploaderClass": "lux_pipeline.process.base.uploader."
                                                      "IdmapBackupUploader",
                                     "dest": "s3://yale-lux-data/backup/{machine}/idmap/"}}
    run("--expire-yuids", "0", "--dry-run", cfgs=cfgs)
    assert "lux upload --type idmap_backup" not in caplog.text
    run("--expire-yuids", "180", cfgs=cfgs)
    assert "idmap has changed and its off-machine backup is now behind: lux upload --type " \
           "idmap_backup" in caplog.text


def test_expire_yuids_narrowed_to_namespaces(run, caplog):
    cfgs = StubConfigs()
    cfgs.idmap.report = {k: {**v, "outside": 2, "recent": v["recent"] - 2}
                         for k, v in StubConfigs().idmap.report.items()}
    run("--expire-yuids", "0", "--namespace", "parser, viaf", "--dry-run", cfgs=cfgs)
    assert cfgs.log == [("report", "__days0__", {"only": ["parser:", "viaf:"]})]
    text = caplog.text
    assert "Only member URIs under (--namespace): parser:, viaf:" in text
    assert "not under --namespace: 2" in squeezed(text)


def test_the_idmaps_keep_missing_is_never_expired(run, caplog):
    cfgs = StubConfigs()
    cfgs.idmap.keep_missing = ["gbif"]
    run("--expire-yuids", "0", cfgs=cfgs)
    assert cfgs.log == [("report", "__days0__", {"keep": ["gbif:"]}),
                        ("expire", "__days0__", False, {"keep": ["gbif:"]})]
    assert "Never expired (the idmap's keepMissing): gbif:" in caplog.text
    # without --namespace, no line for it
    assert "not under --namespace" not in caplog.text


def test_a_namespace_that_means_nothing_stops_it_before_anything_runs(run):
    cfgs = StubConfigs()
    with pytest.raises(ValueError, match="neither a source"):
        run("--vacuum", "--expire-yuids", "0", "--namespace", "nonsense", cfgs=cfgs)
    assert cfgs.log == []


def test_namespace_goes_with_expire_yuids(run):
    with pytest.raises(ValueError, match="--namespace goes with --expire-yuids"):
        run("--vacuum", "--namespace", "gbif")


def test_it_is_always_a_run():
    """Hours on the live tables: its log is <log_dir>/pg-maintain-<time>/driver.log
    even when no --prefix is given."""
    assert CommandHandler.always_a_run is True


def test_each_action_logs_its_start_and_duration(run, caplog):
    run("--expire-yuids", "180", "--vacuum")
    text = caplog.text
    assert "pg-maintain --expire-yuids: starting" in text
    assert "pg-maintain --expire-yuids: done in 0s" in text
    assert "pg-maintain --vacuum: done in" in text
    assert text.index("--expire-yuids: done") < text.index("--vacuum: starting")


def test_a_failing_action_logs_how_long_it_ran(run, caplog):
    cfgs = StubConfigs()

    def broken():
        raise RuntimeError("lock timeout")
    cfgs.idmap.optimize = broken
    with pytest.raises(RuntimeError):
        run("--vacuum", "--map", "idmap", cfgs=cfgs)
    assert "pg-maintain --vacuum: failed after 0s" in caplog.text


def test_elapsed_reads_easily():
    assert pg_maintain._elapsed(42) == "42s"
    assert pg_maintain._elapsed(125) == "2m05s"
    assert pg_maintain._elapsed(3 * 3600 + 7 * 60 + 9) == "3h07m"
