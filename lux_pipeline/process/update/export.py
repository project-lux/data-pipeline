"""An update's export: the patch files for the published dataset, and the
change logs done (docs/incremental-update-spec.md, "Step 6"; docs/update.md,
"The export files").

`export_update` reads what the earlier steps left in the work directory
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
                                 lines `cascade.built_lines` gives: to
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
from lux_pipeline.process.update.cascade import CASCADE_FILE, built_lines, uuid_of
from lux_pipeline.process.update.changes import CHANGES_FILE, read_json, run_label, write_json
from lux_pipeline.process.update.merge import read_merge_list
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.process.utils.ntriples import clean_iri
from lux_pipeline.sources.lux.qlever.mapper2 import QleverMapper
from lux_pipeline.storage.qlever.base import QleverStorage
from lux_pipeline.storage.qlever.refgraph import PREFIX

logger = logging.getLogger("lux_pipeline")

EXPORT_FILE = "export.json"
# under exports_dir, beside the build's exports
UPDATES_DIR = "updates"
# records (subjects) in one DELETE / INSERT DATA pair of a .ru file
BATCH_SIZE = 1000
# what `lux update`'s default prefix starts with: <log_dir>/update-<label>
RUN_PREFIX = "update-"


def update_label(work_dir):
    """The update's label: ``<label>`` of its prefix ``.../update-<label>``
    (the work directory's parent); the time now, as the prefix would have
    it, when the prefix is named otherwise."""
    name = os.path.basename(os.path.dirname(os.path.abspath(work_dir)))
    if name.startswith(RUN_PREFIX) and len(name) > len(RUN_PREFIX):
        return name[len(RUN_PREFIX):]
    return run_label()


def export_paths(out_dir, label):
    """``{what: path}`` of the six files for `label` in `out_dir`; the
    manifest (``manifest``) last."""
    stem = os.path.join(out_dir, f"update_{label}")
    return {"marklogic": f"{stem}.jsonl.gz", "records": f"{stem}_records.jsonl.gz",
            "deletes": f"{stem}_deletes.txt", "discovery": f"{stem}.ru.gz",
            "refs": f"{stem}_refs.ru.gz", "manifest": f"{stem}.json"}


def manifest(label, paths, counts):
    """The manifest of the files in `paths` (``{what: path}``, the manifest
    itself not among them): ``{"label", "created" (UTC, ISO 8601), "files":
    {what: name}, "sizes": {what: bytes}}`` and `counts`."""
    created = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"label": label, "created": created,
            "files": {what: os.path.basename(p) for what, p in paths.items()},
            "sizes": {what: os.path.getsize(p) for what, p in paths.items()},
            **counts}


class _Replacing:
    """Write `path` as ``<path>.tmp``, renamed into place by `commit`; a
    file left unrenamed is removed by `discard`."""

    def __init__(self, path, gz=False):
        self.path = path
        self.tmp = f"{path}.tmp"
        if gz:
            self.fh = gzip.open(self.tmp, "wt", compresslevel=GZIP_LEVEL, encoding="utf-8")
        else:
            self.fh = open(self.tmp, "w", encoding="utf-8")

    def write(self, text):
        self.fh.write(text)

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


class _Patch:
    """A SPARQL Update file: operations (requests) joined by `` ;\\n``,
    each with `prefix` before it."""

    def __init__(self, out, prefix=""):
        self.out = out
        self.prefix = prefix
        self.ops = 0

    def add(self, text):
        if self.ops:
            self.out.write(" ;\n")
        self.out.write(self.prefix + text)
        self.ops += 1

    def finish(self):
        if self.ops:
            self.out.write("\n")


def built_records(merged_cache, yuids):
    """``(records, missing)``: ``[(yuid, row)]`` of the YUIDs with a merged
    recordcache row whose data is a record, in `yuids`' order, and the
    YUIDs without one."""
    records, missing = [], []
    for chunk in in_batches(yuids, 500):
        got = merged_cache.get_multi([uuid_of(y) for y in chunk])
        for y in chunk:
            row = got.get(uuid_of(y))
            if isinstance(row, dict) and isinstance(row.get("data"), dict):
                records.append((y, row))
            else:
                missing.append(y)
    return records, missing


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


def discovery_lines(mapper, row, yuid):
    """``(subject, lines)`` for the discovery graph: the record's IRI as
    the QLever mapper writes it and its triples; lines None (an ``exports``
    event) when the mapper cannot express the record."""
    subject = clean_iri(row["data"].get("id")) or clean_iri(yuid)
    try:
        return subject, mapper.transform(row)
    except Exception as e:
        event("exports", f"*** {yuid} failed in the qlever mapper: {e}",
              failure="record", mapper="qlever", key=uuid_of(yuid),
              error=f"{type(e).__name__}: {e}")
        return subject, None


def export_update(cfgs, work_dir, batch_size=BATCH_SIZE, out_dir=None):
    """The module's docstring: the six files, then the change logs done
    and ``export.json``. Returns what ``export.json`` holds: ``{"files":
    {"marklogic", "records", "deletes", "discovery", "refs", "manifest":
    path}, "exported": n,
    "export_failures": n, "discovery_failures": n, "deleted": n,
    "missing": n, "change_logs_done": [paths]}``."""
    casc = read_json(os.path.join(work_dir, CASCADE_FILE))
    changes = read_json(os.path.join(work_dir, CHANGES_FILE))
    deleted = sorted(dict.fromkeys(casc.get("deleted") or ()))
    gone = set(deleted)
    to_build = [y for y in dict.fromkeys(y for y, _base in read_merge_list(work_dir))
                if y not in gone]

    idmap = cfgs.get_idmap()
    # the mappers only read the idmap, as the build's export does (a map
    # with no memory cache, the filesystem or memory one, reads it as is)
    enable = getattr(idmap, "enable_memory_cache", None)
    if enable is not None:
        enable()
    merged = cfgs.results["merged"]["recordcache"]
    ml_mapper = cfgs.results["marklogic"]["mapper"]
    qlever = QleverMapper(cfgs.results["marklogic"])

    records, missing = built_records(merged, to_build)
    if missing:
        logger.warning(f"update export: {len(missing)} built YUID(s) have no merged record, "
                       f"not exported: {', '.join(missing[:10])}"
                       + (" ..." if len(missing) > 10 else ""))
    built = [y for y, _row in records]

    out_dir = out_dir or os.path.join(cfgs.exports_dir, UPDATES_DIR)
    os.makedirs(out_dir, exist_ok=True)
    label = update_label(work_dir)
    paths = export_paths(out_dir, label)

    files = {"marklogic": _Replacing(paths["marklogic"], gz=True),
             "records": _Replacing(paths["records"], gz=True),
             "deletes": _Replacing(paths["deletes"]),
             "discovery": _Replacing(paths["discovery"], gz=True),
             "refs": _Replacing(paths["refs"], gz=True)}
    exported = ml_failures = q_failures = 0
    try:
        # MarkLogic and the record store: the built records, then the
        # URIs to remove
        discovery = []
        for y, row in records:
            # the record as it is, before either mapper has a copy
            files["records"].write(dumps(row["data"]))
            files["records"].write("\n")
            # each mapper its own copy: the MarkLogic mapper changes the
            # data it is given, and the build's two exports read the row
            # afresh each
            line = marklogic_line(ml_mapper, copy.deepcopy(row))
            if line is None:
                ml_failures += 1
            else:
                files["marklogic"].write(line)
                files["marklogic"].write("\n")
                exported += 1
            subject, lines = discovery_lines(qlever, copy.deepcopy(row), y)
            if lines is None:
                q_failures += 1
                lines = []
            if subject:
                discovery.append((subject, lines))
            else:
                logger.warning(f"update export: {y} has no usable IRI: left out of the "
                               f"discovery patch")
        for y in deleted:
            files["deletes"].write(f"{y}\n")

        # the discovery QLever: what is gone, then the built records
        patch = _Patch(files["discovery"])
        gone_iris = [i for i in (clean_iri(y) for y in deleted) if i]
        for _batch, text in QleverStorage.remove_updates(gone_iris, batch_size):
            patch.add(text)
        for _batch, text in QleverStorage.replace_updates(discovery, batch_size):
            patch.add(text)
        patch.finish()

        # the reference graph: the requests the cascade sent, as it sends
        # them (each with its PREFIX)
        patch = _Patch(files["refs"], PREFIX)
        lines = built_lines(cfgs, merged, built)
        for _batch, text in QleverStorage.remove_updates(deleted, batch_size):
            patch.add(text)
        for _batch, text in QleverStorage.replace_updates([(y, lines[y]) for y in built if y in lines],
                                            batch_size):
            patch.add(text)
        patch.finish()

        for f in files.values():
            f.close()
    except BaseException:
        for f in files.values():
            f.discard()
        raise
    # a manifest from an earlier attempt goes before the files it described
    if os.path.exists(paths["manifest"]):
        os.remove(paths["manifest"])
    for f in files.values():
        f.commit()
    counts = {"records": len(records), "exported": exported, "export_failures": ml_failures,
              "discovery_failures": q_failures, "deleted": len(deleted),
              "missing": len(missing)}
    # last, from the files as they are in place
    out = _Replacing(paths["manifest"])
    try:
        out.write(json.dumps(manifest(label, {w: f.path for w, f in files.items()}, counts),
                             indent=2) + "\n")
    except BaseException:
        out.discard()
        raise
    out.commit()
    logger.info(f"update export: {exported} record(s) -> {paths['marklogic']} and "
                f"{paths['records']}; {len(deleted)} deleted -> {paths['deletes']}; "
                f"discovery patch {paths['discovery']}; reference graph patch "
                f"{paths['refs']}; manifest {paths['manifest']}")
    if ml_failures or q_failures:
        logger.warning(f"update export: {ml_failures} record(s) the MarkLogic mapper and "
                       f"{q_failures} the QLever mapper could not transform (exports events)")

    # every file in place: the change logs are done
    log = ChangeLog(cfgs)
    done = []
    for path in changes.get("taken") or ():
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

    result = {"files": paths, **counts, "change_logs_done": done}
    write_json(os.path.join(work_dir, EXPORT_FILE), result)
    return result
