"""An update's export: the patch files for the published dataset, and the
change logs done (docs/incremental-update-spec.md, "Step 6"; docs/update.md,
"The export files").

`ExportStep` reads what the earlier steps left in the work directory
``P/work``: the YUIDs merge built (``to_merge.txt``), the YUIDs whose
merged records are gone (``cascade.json`` ``deleted``) and the change logs
the update took (``changes.json`` ``taken``). *Built* is every YUID merge
built that the cascade did not delete and whose merged recordcache row
exists (one with no row is counted ``missing`` and logged); *deleted* is
the cascade's list exactly. One process, no workers: an update builds
thousands of records, not millions. It writes six files into
``<exports_dir>/updates/``, ``<label>`` the update's run label (``P`` is
``<log_dir>/update-<label>``):

    update_<label>.jsonl.gz      every built record through the MarkLogic
                                 mapper, one line each, as the build's
                                 export writes them (`phases.export.
                                 export_slice`): the MarkLogic load
    update_<label>_records.jsonl.gz
                                 every built record as it is, one line
                                 each: `dumps` of the merged recordcache
                                 row's ``data``, the text ``lux export``
                                 (merged, jsonl) writes and an LMDB
                                 distribution store holds for it: for the
                                 QLever middle tier's store, zlib each line
                                 under ``uuid.UUID(<last path segment of
                                 its "id">).bytes``
    update_<label>_deletes.txt   the deleted YUIDs, one URI a line, sorted:
                                 the documents to remove from MarkLogic,
                                 and the keys to delete from the record
                                 store (each URI's last path segment its
                                 UUID)
    update_<label>.ru.gz         SPARQL Update for the discovery QLever,
                                 gzipped (a tenth of the size):
                                 a DELETE of every deleted subject, then per
                                 batch of built records a DELETE of their
                                 subjects and an INSERT DATA of the QLever
                                 mapper's triples (`QleverMapper.transform`)
    update_<label>_refs.ru.gz    the same patch for the reference graph,
                                 the text `ReferenceGraph.remove` /
                                 `replace` send (`storage/qlever/base.
                                 QleverStorage.remove_updates` /
                                 `replace_updates`), the
                                 lines `UpdateStep.graph_lines` gives: to
                                 replay on a graph rebuilt from the last
                                 full export
    update_<label>.json          the manifest, written last: the label, the
                                 time, each other file's name and size in
                                 bytes, and the counts (``records`` is the
                                 records file's lines, ``exported`` the
                                 MarkLogic file's); a reader that sees it
                                 knows the set is complete

All six are written every time, empty or not, each to ``<name>.tmp`` and
renamed into place, so a rerun rewrites them; the manifest is written from
the other five's final sizes once they are in place, and a rerun removes
an earlier manifest before it replaces them, so a manifest never stands
beside files it does not describe. Only when all six are in place are the
taken change-log files moved to ``changes/done/`` (`ChangeLog.done`; one
an earlier attempt moved already is fine), and ``P/work/export.json``
written with the paths and the counts.

A record the MarkLogic mapper cannot transform is an ``exports`` event
(``failure: record``, ``mapper: marklogic``), left out of the JSONL and
counted (``export_failures``); one the QLever mapper cannot is an event
(``mapper: qlever``), its subject still deleted from the discovery graph
with nothing inserted, as a full export would leave it out, and counted
(``discovery_failures``).

Every triple the QLever mapper writes for a record has the record itself
(``clean_iri(data["id"])``) as its subject, so deleting the subject
removes the record's old triples whole.
"""

import copy
import gzip
import json
import logging
import os
from datetime import datetime, timezone

from lux_pipeline.log import event
from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.phases.export import GZIP_LEVEL, dumps
from lux_pipeline.process.update.base import UpdateStep, uuid_of
from lux_pipeline.process.utils.ntriples import clean_iri
from lux_pipeline.sources.lux.qlever.mapper2 import QleverMapper
from lux_pipeline.storage.qlever.base import QleverStorage
from lux_pipeline.storage.qlever.refgraph import PREFIX

logger = logging.getLogger("lux_pipeline")


class PatchFile:
    """One file of an update's export, written as ``<path>.tmp`` (gzipped
    when `path` ends ``.gz``) and renamed into place by `commit`; one never
    committed is removed by `discard`."""

    def __init__(self, path):
        self.path = path
        self.tmp = f"{path}.tmp"
        if path.endswith(".gz"):
            self.fh = gzip.open(self.tmp, "wt", compresslevel=GZIP_LEVEL, encoding="utf-8")
        else:
            self.fh = open(self.tmp, "w", encoding="utf-8")

    def line(self, text):
        self.fh.write(text)
        self.fh.write("\n")

    def sparql(self, operations, prefix=""):
        """The file as a SPARQL Update: the `operations` (requests) joined
        by `` ;\\n``, each with `prefix` before it."""
        n = 0
        for text in operations:
            if n:
                self.fh.write(" ;\n")
            self.fh.write(prefix + text)
            n += 1
        if n:
            self.fh.write("\n")

    def close(self):
        if not self.fh.closed:
            self.fh.close()

    def commit(self):
        self.close()
        os.replace(self.tmp, self.path)

    def discard(self):
        self.close()
        if os.path.exists(self.tmp):
            os.remove(self.tmp)


class PatchFiles:
    """The files of one update's export in `out_dir`, named for its
    `label`: the five patch files, open to write (``files["deletes"]``),
    and the manifest that describes them, written by `commit`."""

    # what each is, and what follows update_<label> in its name
    SUFFIXES = {"marklogic": ".jsonl.gz", "records": "_records.jsonl.gz",
                "deletes": "_deletes.txt", "discovery": ".ru.gz", "refs": "_refs.ru.gz"}
    MANIFEST = "manifest"

    def __init__(self, out_dir, label):
        os.makedirs(out_dir, exist_ok=True)
        self.label = label
        stem = os.path.join(out_dir, f"update_{label}")
        self.files = {what: PatchFile(stem + suffix) for what, suffix in self.SUFFIXES.items()}
        # {what: path}, the manifest last
        self.paths = {what: f.path for what, f in self.files.items()}
        self.paths[self.MANIFEST] = f"{stem}.json"

    def __getitem__(self, what):
        return self.files[what]

    def discard(self):
        for f in self.files.values():
            f.discard()

    def commit(self, counts):
        """Put the files in place, then the manifest with `counts`, last."""
        manifest = self.paths[self.MANIFEST]
        # one from an earlier attempt goes before the files it described
        if os.path.exists(manifest):
            os.remove(manifest)
        for f in self.files.values():
            f.commit()
        out = PatchFile(manifest)
        try:
            # from the files as they are in place
            out.line(json.dumps(self.manifest(counts), indent=2))
        except BaseException:
            out.discard()
            raise
        out.commit()

    def manifest(self, counts):
        """``{"label", "created" (UTC, ISO 8601), "files": {what: name},
        "sizes": {what: bytes}}`` and `counts`."""
        created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return {"label": self.label, "created": created,
                "files": {what: os.path.basename(f.path) for what, f in self.files.items()},
                "sizes": {what: os.path.getsize(f.path) for what, f in self.files.items()},
                **counts}


class ExportStep(UpdateStep):
    """Write the patch files, move the change logs to done, and write
    ``export.json``. The files go to `out_dir`, ``<exports_dir>/updates/``
    unless given."""

    name = "export"
    # under exports_dir, beside the build's exports
    UPDATES_DIR = "updates"
    # records (subjects) in one DELETE / INSERT DATA pair of a .ru file
    BATCH_SIZE = 1000
    # what the records of the run say of the result
    COUNTS = ("exported", "export_failures", "discovery_failures", "deleted", "missing")

    def __init__(self, cfgs, work, batch_size=BATCH_SIZE, out_dir=None, **kw):
        super().__init__(cfgs, work, **kw)
        self.batch_size = batch_size
        self.out_dir = out_dir
        self.exported = self.export_failures = self.discovery_failures = 0

    def run(self):
        """Returns what ``export.json`` holds: ``{"files": {"marklogic",
        "records", "deletes", "discovery", "refs", "manifest": path},
        "records": n, "exported": n, "export_failures": n,
        "discovery_failures": n, "deleted": n, "missing": n,
        "change_logs_done": [paths]}``."""
        work = self.work
        deleted = sorted(dict.fromkeys(work.read(work.CASCADE).get("deleted") or ()))
        taken = work.read(work.CHANGES).get("taken") or ()

        # the mappers only read the idmap, as the build's export does (a map
        # with no memory cache, the filesystem or memory one, reads it as is)
        enable = getattr(self.idmap, "enable_memory_cache", None)
        if enable is not None:
            enable()

        records, missing = self.built_records(set(deleted))
        out_dir = self.out_dir or os.path.join(self.cfgs.exports_dir, self.UPDATES_DIR)
        files = PatchFiles(out_dir, work.label)
        try:
            self.write_deletes(files, deleted)
            self.write_discovery(files, deleted, self.write_records(files, records))
            self.write_refs(files, deleted, [y for y, _row in records])
        except BaseException:
            files.discard()
            raise
        counts = {"records": len(records), "exported": self.exported,
                  "export_failures": self.export_failures,
                  "discovery_failures": self.discovery_failures, "deleted": len(deleted),
                  "missing": len(missing)}
        files.commit(counts)
        paths = files.paths
        logger.info(f"update export: {self.exported} record(s) -> {paths['marklogic']} and "
                    f"{paths['records']}; {len(deleted)} deleted -> {paths['deletes']}; "
                    f"discovery patch {paths['discovery']}; reference graph patch "
                    f"{paths['refs']}; manifest {paths['manifest']}")
        if self.export_failures or self.discovery_failures:
            logger.warning(f"update export: {self.export_failures} record(s) the MarkLogic "
                           f"mapper and {self.discovery_failures} the QLever mapper could not "
                           f"transform (exports events)")

        # every file in place: the change logs are done
        result = {"files": paths, **counts, "change_logs_done": self.logs_done(taken)}
        work.write(work.EXPORT, result)
        return result

    def built_records(self, gone):
        """``(records, missing)``: ``[(yuid, row)]`` of the YUIDs merge
        built, less the `gone`, whose merged recordcache row is a record,
        and the YUIDs without one."""
        records, missing = [], []
        for y, row in self.merged_rows([y for y in self.work.built() if y not in gone]):
            if row is None:
                missing.append(y)
            else:
                records.append((y, row))
        if missing:
            logger.warning(f"update export: {len(missing)} built YUID(s) have no merged record, "
                           f"not exported: {', '.join(missing[:10])}"
                           + (" ..." if len(missing) > 10 else ""))
        return records, missing

    # --- the files -----------------------------------------------------------

    def write_records(self, files, records):
        """The built records, for the record store and for MarkLogic.
        Returns ``[(subject, lines)]`` for the discovery graph."""
        ml_mapper = self.cfgs.results["marklogic"]["mapper"]
        qlever = QleverMapper(self.cfgs.results["marklogic"])
        discovery = []
        for y, row in records:
            # the record as it is, before either mapper has a copy
            files["records"].line(dumps(row["data"]))
            # each mapper its own copy: the MarkLogic mapper changes the
            # data it is given, and the build's two exports read the row
            # afresh each
            line = self.marklogic_line(ml_mapper, copy.deepcopy(row))
            if line is None:
                self.export_failures += 1
            else:
                files["marklogic"].line(line)
                self.exported += 1
            subject, lines = self.discovery_lines(qlever, copy.deepcopy(row), y)
            if lines is None:
                self.discovery_failures += 1
                lines = []
            if subject:
                discovery.append((subject, lines))
            else:
                logger.warning(f"update export: {y} has no usable IRI: left out of the "
                               f"discovery patch")
        return discovery

    @staticmethod
    def write_deletes(files, deleted):
        """The URIs to remove from MarkLogic and the record store."""
        for y in deleted:
            files["deletes"].line(y)

    def write_discovery(self, files, deleted, built):
        """The discovery QLever: what is gone, then the `built` records."""
        gone = [i for i in (clean_iri(y) for y in deleted) if i]
        files["discovery"].sparql(self.operations(gone, built))

    def write_refs(self, files, deleted, built):
        """The reference graph: the requests the cascade sent, as it sends
        them (each with its PREFIX)."""
        lines = self.graph_lines(built)
        files["refs"].sparql(self.operations(deleted, list(lines.items())), PREFIX)

    def operations(self, gone, records):
        """The requests that remove the subjects `gone` and replace the
        `records`, ``[(subject, lines)]``."""
        for _batch, text in QleverStorage.remove_updates(gone, self.batch_size):
            yield text
        for _batch, text in QleverStorage.replace_updates(records, self.batch_size):
            yield text

    @staticmethod
    def marklogic_line(mapper, row):
        """The JSONL line `export_slice` writes for `row`, or None (an
        ``exports`` event) when the mapper cannot transform it."""
        yuid = str(row.get("yuid") or uuid_of(row["data"].get("id", "")))
        try:
            rec2 = mapper.transform(row, row["data"]["type"])
        except Exception as e:
            event("exports", f"{yuid} errored in marklogic mapper: {e}",
                  failure="record", mapper="marklogic", yuid=yuid,
                  error=f"{type(e).__name__}: {e}")
            return None
        return dumps(rec2)

    @staticmethod
    def discovery_lines(mapper, row, yuid):
        """``(subject, lines)`` for the discovery graph: the record's IRI
        as the QLever mapper writes it and its triples; lines None (an
        ``exports`` event) when the mapper cannot express the record."""
        subject = clean_iri(row["data"].get("id")) or clean_iri(yuid)
        try:
            return subject, mapper.transform(row)
        except Exception as e:
            event("exports", f"*** {yuid} failed in the qlever mapper: {e}",
                  failure="record", mapper="qlever", key=uuid_of(yuid),
                  error=f"{type(e).__name__}: {e}")
            return subject, None

    # --- the change logs -------------------------------------------------------

    def logs_done(self, taken):
        """Move the change logs `taken` to done, and return where each is:
        one an earlier attempt moved is there already."""
        log = ChangeLog(self.cfgs)
        done = []
        for path in taken:
            if os.path.exists(path):
                done.append(log.done(path))
                continue
            moved = os.path.join(log.done_directory, os.path.basename(path))
            if os.path.exists(moved):
                done.append(moved)
            else:
                logger.warning(f"update export: the taken change log {path} is gone, and not in "
                               f"{log.done_directory}")
        if done:
            logger.info(f"update export: {len(done)} change log file(s) moved to done")
        return done

    # --- the records -----------------------------------------------------------

    def own_record(self, result):
        return {"exports": result["files"], "counts": {k: result[k] for k in self.COUNTS},
                "change_logs_done": result["change_logs_done"]}

    @classmethod
    def update_record(cls, work):
        exp = work.read(work.EXPORT)
        files = exp.get("files") or {}
        return {"counts": {"exported": exp.get("exported", 0),
                           "export_failures": exp.get("export_failures", 0),
                           "discovery_failures": exp.get("discovery_failures", 0),
                           "export_missing": exp.get("missing", 0),
                           "files": len(files)},
                "exports": files,
                "change_logs": {"done": exp.get("change_logs_done") or [],
                                "note": "moved to done/ by the export step"}}
