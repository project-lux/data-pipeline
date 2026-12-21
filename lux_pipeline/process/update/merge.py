"""An update's merge: which clusters to build again, and how `lux merge`
builds them (docs/incremental-update-spec.md, "Step 4").

`plan_merge` works out the affected clusters from what the earlier steps
left in the work directory ``P/work`` and the live idmap:

* every cluster in ``identity.json``'s ``changed_clusters`` (its
  membership changed: new records' clusters, clusters joined, the winners
  of absorptions);
* the cluster of every changed record in ``changes.json``, its ``##qua``
  key looked up in the live map now: its content changed even where its
  cluster did not;
* every cluster a deleted member left (``deleted.json``) that still has
  members, read from the live map, unless its YUID was absorbed;
* every record referencing an absorbed YUID (`ReferenceGraph.inbound`):
  its references now resolve to the winner.

Each YUID once, with the member that will be its base record: an internal
member when there is one, chosen as `merge_slice` chooses
(`make_claim_member`: the smallest internal member still in its
recordcache), else the first external in the configured preference
(``merge_order``) that is in its recordcache, as the references pass
chooses. Every idmap read is strict (`strict_get_multi`). The list is
``P/work/to_merge.txt``, ``<yuid>\\t<base member>`` a line (the base empty
when no member can be found), kept across attempts (a rerun adds to it).

`lux merge --work-dir P/work` then builds them through `merge_slice`'s two
loops, unchanged, fed through their own inputs: the internally based
YUIDs as each source's explicit record list (the ``--recid`` path, one
source a call), the externally based ones as lines of
``P/work/reference_uris.txt`` in the format `write_done_refs` writes
(``dist|yuid|uri``), which the references pass reads
(`merge_slice(work_dir=)`). Nothing in ``temp_dir`` is read or written.
"""

import logging
import os

from lux_pipeline.process.phases.merge import make_claim_member
from lux_pipeline.process.reference_manager import references_path
from lux_pipeline.process.update.changes import (CHANGES_FILE, DELETED_FILE, member_keys,
                                                 read_json)
from lux_pipeline.process.update.identify import IDENTITY_FILE
from lux_pipeline.storage.idmap.strict import strict_get_multi

logger = logging.getLogger("lux_pipeline")

MERGE_FILE = "to_merge.txt"
# the distance written in the references file's lines: merge only reports it
REF_DISTANCE = 0
# keys a strict lookup asks at a time
CHUNK = 1000


def is_token(member):
    return member.startswith("__") and member.endswith("__")


def chunks(items, n=CHUNK):
    items = list(items)
    for i in range(0, len(items), n):
        yield items[i:i + n]


def members_of(idmap, yuids):
    """``{yuid: set of members}`` in the live map now, asked strictly;
    update tokens are not members, a YUID with none maps to an empty
    set."""
    out = {}
    for chunk in chunks(yuids):
        got = strict_get_multi(idmap, chunk)
        for y in chunk:
            ms = got.get(y)
            out[y] = {m for m in (ms if isinstance(ms, (set, frozenset, list, tuple)) else ())
                      if isinstance(m, str) and not is_token(m)}
    return out


def pref_order(cfgs):
    """The external namespaces in ``merge_order`` (those with one), as
    `merge_slice` orders them for the references pass's base record."""
    order = sorted([(x["namespace"], x.get("merge_order", -1)) for x in cfgs.external.values()],
                   key=lambda x: x[1])
    return [x[0] for x in order if x[1] >= 0]


def external_base(cfgs, members, prefs):
    """The member the references pass would build `members` from: the
    first, by `prefs` then sorted, whose record is in its recordcache;
    None when none is."""
    for pref in prefs:
        for eq in sorted(members):
            if pref not in eq:
                continue
            try:
                (src, recid) = cfgs.split_uri(eq)
            except (TypeError, ValueError):
                continue
            if recid in src["recordcache"]:
                return eq
    return None


def read_merge_list(work_dir):
    """``[(yuid, base)]`` from ``<work_dir>/to_merge.txt`` (base ``""``
    when none was found); ``[]`` when there is no file."""
    path = os.path.join(work_dir, MERGE_FILE)
    if not os.path.exists(path):
        return []
    out = []
    with open(path) as fh:
        for line in fh:
            line = line.rstrip("\n")
            if not line.strip():
                continue
            yuid, _, base = line.partition("\t")
            out.append((yuid.strip(), base.strip()))
    return out


def changed_record_keys(cfgs, changed):
    """The ``##qua`` keys of the changed records (``{source: [identifier]}``):
    each record's class from its recordcache row (the update's reconcile
    mapped it again), else every class in ``ok_record_types`` (`member_keys`)."""
    keys = []
    for source, idents in changed.items():
        cfg = cfgs.internal.get(source)
        if cfg is None:
            logger.warning(f"changes.json names {source}, not an internal source: its "
                           f"records are not merged")
            continue
        rcache = cfg["recordcache"]
        for ident in idents:
            rec = rcache[ident]
            typ = None
            if isinstance(rec, dict) and isinstance(rec.get("data"), dict):
                typ = rec["data"].get("type")
            uri = f"{cfg['namespace']}{ident}"
            keys.extend(member_keys(cfgs, source, {"identifier": ident,
                                                   "uri": uri if typ else None,
                                                   "type": typ}))
    return keys


def affected(cfgs, idmap, identity, changes, deleted, graph=None, previous=()):
    """``{yuid: [reason, ...]}``: the clusters to build again (see the
    module's docstring), in the order found. `graph` (a `ReferenceGraph`)
    is asked only when there are absorbed YUIDs; `previous` are the YUIDs
    an earlier attempt listed."""
    out = {}

    def add(y, why):
        if isinstance(y, str) and y:
            out.setdefault(y, [])
            if why not in out[y]:
                out[y].append(why)

    absorbed = dict(identity.get("absorbed") or {})
    for y in identity.get("changed_clusters") or {}:
        add(y, "cluster changed")

    keys = changed_record_keys(cfgs, (changes or {}).get("changed") or {})
    for chunk in chunks(keys):
        got = strict_get_multi(idmap, chunk)
        for k in chunk:
            y = got.get(k)
            if isinstance(y, str) and y:
                add(y, "record changed")

    gone = identity.get("deleted_members") or {}
    for d in deleted or ():
        y = gone.get(d.get("qua")) or d.get("yuid")
        if y and y not in absorbed:
            add(y, "member deleted")

    if absorbed:
        if graph is None:
            raise ValueError("absorbed YUIDs need the reference graph to find their referrers")
        for old, new in sorted(absorbed.items()):
            for ref in graph.inbound(old):
                if ref not in absorbed:
                    add(ref, f"references {old}, absorbed into {new}")

    for y in previous:
        add(y, "listed by an earlier attempt")
    # an absorbed YUID is the cascade's to delete, never built
    for old in absorbed:
        out.pop(old, None)
    return out


def plan_merge(cfgs, idmap, work_dir, graph=None):
    """Work out the clusters to build (`affected`), choose each one's base
    record, and write ``to_merge.txt`` and the references pass's
    ``reference_uris.txt`` in `work_dir`. A cluster with no member left is
    not listed (the cascade deletes its record). Returns ``{"internal":
    {source: [identifier, ...]}, "external": n, "yuids": [...], "no_base":
    [...], "skipped": [...]}``; the internal lists are in configuration
    order."""
    identity = read_json(os.path.join(work_dir, IDENTITY_FILE))
    changes_path = os.path.join(work_dir, CHANGES_FILE)
    changes = read_json(changes_path) if os.path.exists(changes_path) else {}
    deleted_path = os.path.join(work_dir, DELETED_FILE)
    deleted = read_json(deleted_path) if os.path.exists(deleted_path) else []
    previous = [y for y, _b in read_merge_list(work_dir)]
    if identity.get("absorbed") and graph is None:
        from lux_pipeline.storage.refgraph import ReferenceGraph
        graph = ReferenceGraph(cfgs)
    wanted = affected(cfgs, idmap, identity, changes, deleted, graph=graph, previous=previous)

    internal_namespaces = tuple(c["namespace"] for c in cfgs.internal.values())
    claim_member = make_claim_member(cfgs, internal_namespaces)
    prefs = pref_order(cfgs)
    members = members_of(idmap, wanted)

    internal = {}
    lines, refs, no_base, skipped = [], [], [], []
    for y in sorted(wanted):
        ms = members.get(y) or set()
        if not ms:
            skipped.append(y)
            logger.info(f"merge: {y} has no members left: not built ({'; '.join(wanted[y])})")
            continue
        base, src = claim_member(ms)
        if base is not None:
            recid = cfgs.split_uri(cfgs.split_qua(base)[0])[1]
            internal.setdefault(src["name"], []).append(recid)
        else:
            base = external_base(cfgs, ms, prefs)
            # the references pass reports a cluster it finds no record for
            refs.append(f"{REF_DISTANCE}|{y}|{base or sorted(ms)[0]}")
            if base is None:
                no_base.append(y)
                logger.warning(f"merge: {y}: no member's record is in its recordcache; "
                               f"the references pass will report it")
        lines.append(f"{y}\t{base or ''}")
        logger.info(f"merge: {y} from {base or '(no base record)'}: {'; '.join(wanted[y])}")

    os.makedirs(work_dir, exist_ok=True)
    _write_lines(os.path.join(work_dir, MERGE_FILE), lines)
    _write_lines(references_path(cfgs, work_dir), refs)
    ordered = {name: sorted(set(internal[name])) for name in cfgs.internal if name in internal}
    n_int = sum(len(v) for v in ordered.values())
    logger.info(f"merge: {len(lines)} cluster(s) to build, {n_int} from an internal record "
                f"({', '.join(f'{k} {len(v)}' for k, v in ordered.items()) or 'none'}), "
                f"{len(refs)} from an external one; {len(skipped)} with no members left")
    return {"internal": ordered, "external": len(refs), "yuids": [ln.split("\t")[0] for ln in lines],
            "no_base": no_base, "skipped": skipped}


def _write_lines(path, lines):
    tmp = f"{path}.{os.getpid()}.tmp"
    with open(tmp, "w") as fh:
        for line in lines:
            fh.write(line + "\n")
    os.replace(tmp, path)
