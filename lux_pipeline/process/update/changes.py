"""An update's change set: `lux update`'s first step (docs/incremental.md,
docs/incremental-update-spec.md "Step 1").

`collect_changes` takes every internal source's change log
(`process/change_log.py`, `ChangeLog.take`, with the files an earlier
update took and did not finish, `ChangeLog.taken`), folds the entries per
record (the last change wins), resolves each deleted record's member key
against the live idmap, and writes what the later steps read into the
update's work directory ``P/work``:

    changes.json   {"changed": {source: [identifier, ...]},
                    "deleted": {source: [{identifier, uri, type}, ...]},
                    "taken": [path, ...], "external": {source: entries},
                    "counts": {source: {"changed": n, "deleted": n}}}
    deleted.json   [{qua, yuid, members_left: [...]}, ...]

External sources' logs are taken and moved to ``changes/done/`` unread,
with a count logged: version 1 acts only on internal records. A deleted
record the map does not hold is an ``identity`` event (``failure:
delete_unknown``) and is dropped.

Nothing is written to the idmap or the caches. When the change set is not
empty, the reference queues are emptied (`ReconcileManager.
clear_reference_queues`) for the update's reconcile. The taken internal
files stay taken until the update's last step moves them to done, so a
failed update is taken up again by the next; a change set with nothing to
do moves them to done at once.
"""

import logging
import os
from datetime import datetime

import ujson as json

from lux_pipeline.log import event
from lux_pipeline.process.change_log import ChangeLog
from lux_pipeline.process.identity_resolver import live_cluster
from lux_pipeline.process.utils import io
from lux_pipeline.storage.idmap.strict import strict_get_multi

logger = logging.getLogger("lux_pipeline")

CHANGES_FILE = "changes.json"
DELETED_FILE = "deleted.json"


def write_json(path, data):
    """`data` as an update's work file at `path` (its directory made),
    written whole then renamed into place (`io.write_json`)."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    io.write_json(path, data, dumps=json.dumps, newline=True, indent=1,
                  escape_forward_slashes=False)


def read_json(path):
    with open(path) as fh:
        return json.load(fh)


def run_label(now=None):
    """The label a run's taken files get: its time, ``YYYY-MM-DD-HHMMSS``."""
    return (now or datetime.now()).strftime("%Y-%m-%d-%H%M%S")


def take_logs(log, source, label):
    """Take `source`'s change log under `label` (``_2``, ``_3``... added
    when an earlier attempt took one under it: they sort after it, as
    `ChangeLog.taken` lists them) and
    return every file of the source taken and not done, oldest first: this
    run's and any an earlier update left."""
    n, name = 1, label
    while True:
        try:
            log.take(source, name)
            break
        except FileExistsError:
            n += 1
            name = f"{label}_{n}"
    return log.taken(source)


def fold(entries):
    """The last change of each record: `entries` are ``(n, entry)`` in the
    order they were read (file by file, line by line); sorted by their
    ``time`` with that order breaking ties (an entry with no time sorts
    first). Returns ``(changed, deleted)``: the identifiers created or
    updated last, in order, and ``{identifier: {identifier, uri, type}}``
    for those deleted last, a delete's missing ``uri`` / ``type`` taken
    from an earlier entry of the same record."""
    ordered = sorted(entries, key=lambda ne: (str(ne[1].get("time") or ""), ne[0]))
    last = {}
    known = {}
    for _n, e in ordered:
        ident = e.get("identifier")
        if ident is None or e.get("change") not in ("create", "update", "delete"):
            logger.warning(f"change log entry with no identifier or change, skipped: {e}")
            continue
        ident = str(ident)
        if e.get("uri") or e.get("type"):
            k = known.setdefault(ident, {})
            if e.get("uri"):
                k["uri"] = e["uri"]
            if e.get("type"):
                k["type"] = e["type"]
        last.pop(ident, None)       # re-insert: dict order is the last change's
        last[ident] = e
    changed, deleted = [], {}
    for ident, e in last.items():
        if e["change"] == "delete":
            k = known.get(ident, {})
            deleted[ident] = {"identifier": ident, "uri": e.get("uri") or k.get("uri"),
                              "type": e.get("type") or k.get("type")}
        else:
            changed.append(ident)
    return changed, deleted


def member_keys(cfgs, source, entry):
    """The ``##qua`` keys a deleted record may hold in the map: its
    ``uri`` and ``type`` (`make_qua`); with no ``uri`` (a delete of a record
    never harvested), or a ``type`` that is not a record type, the source's
    namespace plus the identifier with every class in ``ok_record_types``."""
    uri, typ = entry.get("uri"), entry.get("type")
    if uri and typ:
        try:
            return [cfgs.make_qua(uri, typ)]
        except ValueError:
            pass
    if not uri:
        uri = cfgs.internal[source]["namespace"] + entry["identifier"]
    out = []
    for cls in cfgs.ok_record_types:
        k = cfgs.make_qua(uri, cls)
        if k not in out:
            out.append(k)
    return out


def resolve_deleted(cfgs, idmap, deleted):
    """``[{qua, yuid, members_left}]`` for the deleted records the live map
    holds (`deleted` is ``{source: [{identifier, uri, type}]}``), their
    YUIDs and their clusters' other members read now. One the map does
    not hold is an ``identity`` event, ``failure: delete_unknown``, and is
    left out."""
    out = []
    for source, entries in deleted.items():
        for entry in entries:
            keys = member_keys(cfgs, source, entry)
            if len(keys) == 1:
                found = keys if live_cluster(idmap, keys[0])[0] else []
            else:
                got = strict_get_multi(idmap, keys)
                found = [k for k in keys if isinstance(got.get(k), str) and got.get(k)]
            if not found:
                event("identity", f"deleted record {source}:{entry['identifier']} is not in "
                           f"the idmap: nothing to take out of a cluster",
                      failure="delete_unknown", source=source,
                      identifier=entry["identifier"], uri=entry.get("uri"),
                      type=entry.get("type"))
                continue
            for qua in found:
                yuid, members = live_cluster(idmap, qua)
                if yuid is None:
                    continue
                out.append({"qua": qua, "yuid": yuid,
                            "members_left": sorted(m for m in members if m != qua)})
    return out


def collect_changes(cfgs, idmap, work_dir, label=None, clear_queues=None):
    """Step 1 of an update: take the change logs, fold them, resolve the
    deletes and write ``changes.json`` and ``deleted.json`` in `work_dir`.
    `clear_queues`, when given, is called (no arguments) only when there
    is something to do: the step passes `ReconcileManager.
    clear_reference_queues`, emptying the reference queues for the
    reconcile.
    Returns the ``changes.json`` data plus ``"deleted_members"`` (how
    many keys ``deleted.json`` lists) and ``"nothing_to_do"``."""
    label = label or run_label()
    log = ChangeLog(cfgs)

    external = {}
    for source in sorted(cfgs.external):
        n = 0
        for path in take_logs(log, source, label):
            n += sum(1 for _ in log.entries(path))
            log.done(path)
        if n:
            external[source] = n
            logger.info(f"{source}: {n} change(s) of an external source not acted on "
                        f"(version 1 updates internal records only); moved to done")

    changed, deleted, taken, counts = {}, {}, [], {}
    for source in sorted(cfgs.internal):
        paths = take_logs(log, source, label)
        if not paths:
            continue
        taken.extend(paths)
        entries, n = [], 0
        for path in paths:
            for entry in log.entries(path):
                entries.append((n, entry))
                n += 1
        ch, de = fold(entries)
        if ch:
            changed[source] = ch
        if de:
            deleted[source] = list(de.values())
        counts[source] = {"entries": n, "changed": len(ch), "deleted": len(de)}
        logger.info(f"{source}: {n} change log entries from {len(paths)} file(s): "
                    f"{len(ch)} changed record(s), {len(de)} deleted")

    resolved = resolve_deleted(cfgs, idmap, deleted) if deleted else []
    data = {"changed": changed, "deleted": deleted, "taken": taken, "external": external,
            "counts": counts, "label": label}
    os.makedirs(work_dir, exist_ok=True)
    write_json(os.path.join(work_dir, CHANGES_FILE), data)
    write_json(os.path.join(work_dir, DELETED_FILE), resolved)

    nothing = not changed and not resolved
    if nothing:
        for path in taken:
            log.done(path)
        logger.info("nothing to do: no changed internal record and no deleted record the "
                    "idmap holds" + (f"; {len(taken)} change log file(s) moved to done"
                                     if taken else ""))
    elif clear_queues is not None:
        clear_queues()
    out = dict(data)
    out["deleted_members"] = len(resolved)
    out["nothing_to_do"] = nothing
    return out
