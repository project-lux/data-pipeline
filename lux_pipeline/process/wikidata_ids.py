"""What the LUX identifiers on Wikidata should be, against what they are.

Wikidata items carry the record they are in LUX as `Yale LUX ID` (P13591),
``<slug>/<uuid>``. `plan` compares three things and writes what would have to
change; nothing here can edit Wikidata.

* **Wanted** (`wanted_ids`): item -> the LUX records its cluster is, from the
  idmap's snapshot, only YUIDs the merged recordcache holds (what LUX
  publishes). Usually one; an item reconciled under several classes has one
  of each, and all of them belong on it.
* **There now** (`current_ids`): every P13591 statement with its rank, and the
  items merged into one that has a statement (`merged_items`), from Wikidata's
  query service.
* **Put there by us** (`read_uploads`): the log of what the bot has uploaded.
  It is how a value a person removed or moved is told from one never added.

`decide` settles one item. What it never does: put a value back on an item
whose uploaded value is gone, or touch a live record's value that somebody
else put there. Those, and whatever has no one answer, go to ``review.tsv``.

The idmap must be the published one: YUIDs are random, so another machine's
(a development build's) mean nothing on Wikidata. `check_canonical` refuses
unless the machine's own ``.env`` names the map as such.
"""

import csv
import logging
import os
from collections import Counter
from datetime import datetime, timezone

from lux_pipeline.artifacts.base import ArtifactError, sparql_rows, tsv_iri, tsv_literal
from lux_pipeline.process.merge_batch import built_yuids, in_batches
from lux_pipeline.process.update.cascade import uuid_of
from lux_pipeline.process.update.changes import write_json
from lux_pipeline.sources.wikidata.base import LUX_ID_PROPERTY, SPARQL_ENDPOINT
from lux_pipeline.storage.idmap import snapshot

logger = logging.getLogger("lux_pipeline")

STATEMENTS = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX ps: <http://www.wikidata.org/prop/statement/>
PREFIX wikibase: <http://wikiba.se/ontology#>
SELECT ?item ?lux ?rank WHERE {{
  ?item p:{LUX_ID_PROPERTY} ?st . ?st ps:{LUX_ID_PROPERTY} ?lux ; wikibase:rank ?rank }}"""
MERGED = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX owl: <http://www.w3.org/2002/07/owl#>
SELECT DISTINCT ?from ?to WHERE {{ ?from owl:sameAs ?to . ?to p:{LUX_ID_PROPERTY} ?st }}"""

PLAN_COLS = ("item", "action", "old", "new", "reason")
REVIEW_COLS = ("item", "kind", "on_item", "in_lux", "uploaded_to", "now_on")
# keys asked of the merged recordcache at once
BATCH = 5000
# fewer of the uploaded items than this with a value now: an answer cut
# short, not Wikidata
MIN_STILL_THERE = 0.75


def check_canonical(cfgs):
    """Raise ``RuntimeError`` unless this machine's environment says its
    idmap is the one LUX publishes. The system record is shared by every
    machine, so a value from there does not count."""
    if "canonical_idmap" not in cfgs.settings_from_env:
        raise RuntimeError(
            "LUX_CANONICAL_IDMAP is not set in this machine's .env: only the machine whose idmap "
            "LUX is published from may say what Wikidata's LUX ids should be. There, and only "
            "there, set it to the map's name")
    if cfgs.canonical_idmap != cfgs.idmap_name:
        raise RuntimeError(f"LUX_CANONICAL_IDMAP is {cfgs.canonical_idmap!r}, but the idmap in "
                           f"use is {cfgs.idmap_name!r}")


def lux_id_check(idmap):
    """A function saying whether a value is a LUX id, ``<slug>/<uuid>``."""
    codec = snapshot.Codec.for_idmap(idmap)
    return lambda value: codec.is_yuid(f"{codec.yuid_prefix}{value}")


# ------------------------------------------------------------------ wanted

def published(cache, lux_ids):
    """Those of `lux_ids` whose record the merged recordcache holds."""
    out = set()
    for part in in_batches(sorted(lux_ids, key=uuid_of), BATCH):
        built = built_yuids(cache, [uuid_of(x) for x in part])
        out.update(x for x in part if uuid_of(x) in built)
    return out


def wanted_ids(cfgs, idmap, cache):
    """``{item: {lux id}}`` for every Wikidata item in the cluster of a
    published record. Needs the idmap's snapshot: read from Postgres this
    would be a scan of the whole map."""
    why = snapshot.problem(cfgs, idmap)
    if why is not None:
        raise RuntimeError(f"no usable idmap snapshot: {why} (lux identify and lux merge make it)")
    out = {}
    reader = snapshot.SnapshotIdMap(snapshot.snapshot_path(cfgs), idmap)
    try:
        for part in in_batches(reader.iter_members("wikidata"), BATCH):
            clusters = {yuid.removeprefix(reader.codec.yuid_prefix): items for yuid, items in part}
            for lux_id in published(cache, clusters):
                for item in clusters[lux_id]:
                    out.setdefault(item, set()).add(lux_id)
    finally:
        reader.shutdown()
    return out


# ------------------------------------------------------------ there already

def _ask(cfgs, query, names, path):
    """The rows of `query`'s answer, its items (IRIs in the wikidata
    source's namespace) as their ids. A broken row is an error: a value
    missed here would be added again."""
    namespace = cfgs.external["wikidata"]["namespace"]
    for cells in sparql_rows(SPARQL_ENDPOINT, query, path, names):
        if None in cells:
            raise ArtifactError(f"{SPARQL_ENDPOINT}: a broken row in the answer: {cells}")
        yield tuple((tsv_iri(c) or "").removeprefix(namespace) or tsv_literal(c) for c in cells)


def current_ids(cfgs, is_lux_id, path):
    """``(values, deprecated, malformed)``, each ``{item: {value}}``: the
    LUX ids on Wikidata now, the ones marked wrong there, and the values
    that are not LUX ids."""
    values, deprecated, malformed = {}, {}, {}
    for item, value, rank in _ask(cfgs, STATEMENTS, ("item", "lux", "rank"), path):
        if value is None:                   # "some value"
            continue
        group = (deprecated if rank.endswith("DeprecatedRank")
                 else values if is_lux_id(value) else malformed)
        group.setdefault(item, set()).add(value)
    return values, deprecated, malformed


def merged_items(cfgs, path):
    """``{item: the one it was merged into}``, where that one has a LUX id."""
    return dict(_ask(cfgs, MERGED, ("from", "to"), path))


def read_uploads(path, is_lux_id):
    """``{item: {lux id}}`` from the bot's log: CSV lines starting
    ``Q42,person/<uuid>``."""
    out = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.reader(fh):
            if len(row) > 1 and is_lux_id(row[1]):
                out.setdefault(row[0], set()).add(row[1])
    if not out:
        raise RuntimeError(f"{path} has no uploads in it (lines of Q42,person/<uuid>)")
    return out


def follow_merges(by_item, merged):
    """Move what `by_item` has for a merged item to the one it is now."""
    for old in by_item.keys() & merged.keys():
        by_item.setdefault(merged[old], set()).update(by_item.pop(old))


# --------------------------------------------------------------- the answer

def _class(lux_id):
    return lux_id.split("/")[0]


def decide(on_item, deprecated, malformed, wanted, uploaded, live):
    """What one item needs: ``(changes, kinds)``, changes ``(action, old,
    new, reason)`` with action ``add``, ``replace`` or ``remove``, and the
    kinds of review it wants. `on_item` its values, `deprecated` the ones
    marked wrong there, `malformed` the ones that are not LUX ids, `wanted` the records it is in LUX, `uploaded` what
    the bot gave it; `live(value)` whether LUX publishes that record.

    An item may be a record of each class (a person, and the concept of
    them as a subject): it gets all of them. Two records of one class are
    one thing LUX failed to merge: it gets neither."""
    changes, kinds = [], set()
    if malformed:
        kinds.add("malformed")
    per_class = Counter(map(_class, wanted))
    twice = {v for v in wanted if per_class[_class(v)] > 1}
    if twice:
        kinds.add("same_class")
    right = wanted - twice

    # a live record's value somebody else gave the item: theirs to change
    theirs = {v for v in on_item - right if live(v) and v not in uploaded}
    if theirs:
        kinds.add("added_by_hand")
    wrong = sorted(on_item - right - theirs)

    def why(v):
        return "same_class" if v in twice else "other_record" if live(v) else "dead"

    put = []
    for new in sorted(right - on_item):
        cls = _class(new)
        if new in deprecated:
            kinds.add("deprecated")
        elif cls in map(_class, theirs):
            pass                            # already under added_by_hand
        elif old := next((v for v in wrong if _class(v) == cls), None):
            wrong.remove(old)
            changes.append(("replace", old, new, why(old)))
        elif cls in map(_class, uploaded - on_item):
            kinds.add("removed_since_upload")
        elif not malformed:
            put.append(new)
    # what is left over in other classes: a record that changed class
    for old in wrong:
        if put:
            changes.append(("replace", old, put.pop(0), why(old)))
        else:
            changes.append(("remove", old, "", why(old)))
    changes += [("add", "", new, "new") for new in put]
    return changes, sorted(kinds)


def _write(path, cols, rows):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh, delimiter="\t", lineterminator="\n")
        w.writerow(cols)
        w.writerows(rows)


def _where(by_item, values):
    """``{value: {item}}`` for `values`."""
    out = {}
    for item, vals in by_item.items():
        for v in vals & values:
            out.setdefault(v, set()).add(item)
    return out


def plan(cfgs, uploads_path, out_dir, max_change=0.25):
    """Write ``plan.tsv``, ``review.tsv`` and ``plan.json`` to `out_dir`;
    returns the last's contents. `uploads_path` is the bot's log.
    ``over_limit`` is true when more than `max_change` of the values on
    Wikidata would be replaced or removed: a merged cache half built, or
    another map, looks like that."""
    check_canonical(cfgs)
    idmap, cache = cfgs.get_idmap(), cfgs.results["merged"]["recordcache"]
    is_lux_id = lux_id_check(idmap)
    uploads = read_uploads(uploads_path, is_lux_id)
    wanted = wanted_ids(cfgs, idmap, cache)
    if not wanted:
        raise RuntimeError("no published record has a Wikidata item: is the merged recordcache "
                           "built?")
    logger.info(f"{len(wanted):,} Wikidata items in published records")
    os.makedirs(out_dir, exist_ok=True)
    tsv = os.path.join(out_dir, "wikidata.tsv")
    current, deprecated, malformed = current_ids(cfgs, is_lux_id, tsv)
    merged = merged_items(cfgs, tsv)
    logger.info(f"{len(current):,} items on Wikidata have a LUX id")
    follow_merges(wanted, merged)
    follow_merges(uploads, merged)
    still = len(uploads.keys() & (current.keys() | deprecated.keys()))
    if still < MIN_STILL_THERE * len(uploads):
        raise RuntimeError(f"only {still:,} of the {len(uploads):,} items given a LUX id have one "
                           f"now: Wikidata's answer looks incomplete")

    alive = set().union(*wanted.values())
    alive |= published(cache, set().union(*current.values()) - alive)
    none = frozenset()
    changes, review, unchanged = [], [], 0
    for item in sorted(wanted.keys() | current.keys() | malformed.keys(), key=lambda q: int(q[1:])):
        got, kinds = decide(*(d.get(item, none) for d in (current, deprecated, malformed, wanted,
                                                          uploads)), alive.__contains__)
        changes += [(item, *c) for c in got]
        review += [(item, k) for k in kinds]
        unchanged += not got and not kinds

    involved = {v for item, _ in review for d in (current, wanted, uploads)
                for v in d.get(item, none)}
    uploaded_to, now_on = _where(uploads, involved), _where(current, involved)

    def elsewhere(item, where, *srcs):
        return {i for d in srcs for v in d.get(item, none) for i in where.get(v, ())} - {item}

    def text(values):
        return " ".join(sorted(values))

    _write(os.path.join(out_dir, "plan.tsv"), PLAN_COLS, changes)
    _write(os.path.join(out_dir, "review.tsv"), REVIEW_COLS, (
        (item, kind, text(current.get(item, none) | malformed.get(item, none)),
         text(wanted.get(item, none)), text(elsewhere(item, uploaded_to, current)),
         text(elsewhere(item, now_on, wanted, uploads))) for item, kind in review))

    statements = sum(map(len, current.values()))
    share = sum(c[1] != "add" for c in changes) / max(statements, 1)
    summary = {
        "made_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "machine": getattr(cfgs, "machine_alias", None),
        "idmap": cfgs.idmap_name,
        "token": idmap.update_token,
        "items_in_lux": len(wanted),
        "items_on_wikidata": len(current),
        "statements_on_wikidata": statements,
        "items_unchanged": unchanged,
        "changes": dict(sorted(Counter(f"{c[1]}: {c[4]}" for c in changes).items())),
        "items_to_edit": len({c[0] for c in changes}),
        "review": dict(sorted(Counter(k for _, k in review).items())),
        "altered_share": round(share, 4),
        "max_change": max_change,
        "over_limit": share > max_change,
    }
    write_json(os.path.join(out_dir, "plan.json"), summary)
    return summary


def summary_lines(s, out_dir):
    """The plan's summary as lines."""
    lines = [f"{s['items_in_lux']:,} Wikidata items are in published records; "
             f"{s['items_on_wikidata']:,} have a LUX id now",
             f"{s['items_unchanged']:,} need nothing; {s['items_to_edit']:,} would be edited"]
    lines += [f"  {k}: {n:,}" for k, n in s["changes"].items()]
    if s["review"]:
        lines.append("for a person to look at, not in the plan:")
        lines += [f"  {k}: {n:,}" for k, n in s["review"].items()]
    lines.append(f"nothing was sent to Wikidata; the files are in {out_dir}")
    return lines
