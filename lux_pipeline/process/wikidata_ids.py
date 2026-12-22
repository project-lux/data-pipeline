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
import json
import logging
import os
import re
import tempfile
from collections import Counter
from datetime import datetime, timezone

from lux_pipeline.artifacts.base import sparql_tsv, tsv_iri, tsv_literal
from lux_pipeline.storage.idmap import snapshot

logger = logging.getLogger("lux_pipeline")

ENDPOINT = "https://query-next.wikidata.org/sparql"
ENTITY = "http://www.wikidata.org/entity/"
PROPERTY = "P13591"
CANONICAL_VAR = "LUX_CANONICAL_IDMAP"

STATEMENTS = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX ps: <http://www.wikidata.org/prop/statement/>
PREFIX wikibase: <http://wikiba.se/ontology#>
SELECT ?item ?lux ?rank WHERE {{ ?item p:{PROPERTY} ?st . ?st ps:{PROPERTY} ?lux ; wikibase:rank ?rank }}"""
MERGED = f"""PREFIX p: <http://www.wikidata.org/prop/>
PREFIX owl: <http://www.w3.org/2002/07/owl#>
SELECT DISTINCT ?from ?to WHERE {{ ?from owl:sameAs ?to . ?to p:{PROPERTY} ?st }}"""

LUX_ID = re.compile(r"(?:object|digital|visual|text|person|group|set|place|concept|event|activity)"
                    r"/[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
_ITEM = re.compile(r"Q[1-9][0-9]*")

PLAN_COLS = ("item", "action", "old", "new", "reason")
REVIEW_COLS = ("item", "kind", "on_item", "in_lux", "uploaded_to", "now_on")
# keys asked of the merged recordcache at once
BATCH = 5000
# fewer of the uploaded items than this with a value now: an answer cut
# short, not Wikidata
MIN_STILL_THERE = 0.75


class PlanError(RuntimeError):
    """The plan cannot be made, or cannot be trusted."""


def check_canonical(cfgs):
    """Raise `PlanError` unless this machine's environment says its idmap is
    the one LUX publishes. The system record is shared by every machine, so
    a value from there does not count."""
    name = getattr(cfgs, "canonical_idmap", None)
    if not name or (getattr(cfgs, "settings_from_env", None) or {}).get("canonical_idmap") is None:
        raise PlanError(
            f"{CANONICAL_VAR} is not set in this machine's .env: only the machine whose idmap "
            f"LUX is published from may say what Wikidata's LUX ids should be. There, and only "
            f"there, set it to the map's name")
    if name != cfgs.idmap_name:
        raise PlanError(f"{CANONICAL_VAR} is {name!r}, but the idmap in use is "
                        f"{cfgs.idmap_name!r}")


def item_number(text):
    """``Q42`` as 42, or None."""
    return int(text[1:]) if text and _ITEM.fullmatch(text) else None


# ------------------------------------------------------------------ wanted

def _uuid(lux_id):
    return lux_id.rpartition("/")[2]


def published(cache, lux_ids):
    """Those of `lux_ids` whose record the merged recordcache holds."""
    ids, out = sorted(lux_ids, key=_uuid), set()
    for i in range(0, len(ids), BATCH):
        part = ids[i:i + BATCH]
        there = cache.has_multi([_uuid(x) for x in part])
        out.update(x for x in part if _uuid(x) in there)
    return out


def wanted_ids(cfgs, idmap, cache):
    """``{item number: {lux id}}`` for every Wikidata item in the cluster of
    a published record. Needs the idmap's snapshot: read from Postgres this
    would be a scan of the whole map."""
    why = snapshot.problem(cfgs, idmap)
    if why is not None:
        raise PlanError(f"no usable idmap snapshot: {why} (lux identify and lux merge make it)")
    out, batch, rows = {}, {}, 0

    def flush():
        there = published(cache, batch)
        for lux_id in there:
            for q in batch[lux_id]:
                out.setdefault(q, set()).add(lux_id)
        batch.clear()

    reader = snapshot.SnapshotIdMap(snapshot.snapshot_path(cfgs), idmap)
    try:
        for yuid, members in reader.iter_members("wikidata"):
            lux_id = yuid.removeprefix(reader.codec.yuid_prefix)
            items = {n for n in map(item_number, members) if n is not None}
            if not items or not LUX_ID.fullmatch(lux_id):
                continue
            batch[lux_id] = items
            rows += 1
            if len(batch) >= BATCH:
                flush()
            if rows % 1_000_000 == 0:
                logger.info(f"{rows:,} records with a Wikidata item read")
        flush()
    finally:
        reader.shutdown()
    return out


# ------------------------------------------------------------ there already

def _answer(query, endpoint):
    """The rows of `query`'s TSV answer, through a temporary file."""
    fd, path = tempfile.mkstemp(prefix="lux-wikidata-", suffix=".tsv")
    os.close(fd)
    try:
        sparql_tsv(endpoint, query, path)
        with open(path, encoding="utf-8") as fh:
            width = len(next(fh).rstrip("\r\n").split("\t"))
            for line in fh:
                cells = line.rstrip("\r\n").split("\t")
                if len(cells) != width:
                    raise PlanError(f"{endpoint}: a broken row in the answer: {line[:200]!r}")
                yield cells
    finally:
        os.remove(path)


def _item(cell):
    iri = tsv_iri(cell) or ""
    return item_number(iri[len(ENTITY):]) if iri.startswith(ENTITY) else None


def current_ids(endpoint=ENDPOINT):
    """``(values, deprecated)``, each ``{item number: {value}}``."""
    values, deprecated = {}, {}
    for item, value, rank in _answer(STATEMENTS, endpoint):
        q, text = _item(item), tsv_literal(value)
        if q is None or text is None:       # a lexeme; "some value"
            continue
        group = deprecated if (tsv_iri(rank) or "").endswith("DeprecatedRank") else values
        group.setdefault(q, set()).add(text)
    return values, deprecated


def merged_items(endpoint=ENDPOINT):
    """``{item number: the one it was merged into}``, where that one has a
    LUX id."""
    out = {}
    for old, new in _answer(MERGED, endpoint):
        a, b = _item(old), _item(new)
        if a is not None and b is not None:
            out[a] = b
    return out


def read_uploads(path):
    """``{item number: {lux id}}`` from the bot's log: CSV lines starting
    ``Q42,person/<uuid>``."""
    out = {}
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.reader(fh):
            q = item_number(row[0].strip()) if len(row) > 1 else None
            if q is not None and LUX_ID.fullmatch(row[1].strip()):
                out.setdefault(q, set()).add(row[1].strip())
    if not out:
        raise PlanError(f"{path} has no uploads in it (lines of Q42,person/<uuid>)")
    return out


def follow_merges(by_item, merged):
    """Move what `by_item` has for a merged item to the one it is now."""
    for old in [q for q in by_item if q in merged]:
        by_item.setdefault(merged[old], set()).update(by_item.pop(old))


# --------------------------------------------------------------- the answer

def _class(lux_id):
    return lux_id.partition("/")[0]


def decide(on_item, deprecated, wanted, uploaded, live):
    """What one item needs: ``(changes, kinds)``, changes ``(action, old,
    new, reason)`` with action ``add``, ``replace`` or ``remove``, and the
    kinds of review it wants. `on_item` its values, `deprecated` the ones
    marked wrong there, `wanted` the records it is in LUX, `uploaded` what
    the bot gave it; `live(value)` whether LUX publishes that record.

    An item may be a record of each class (a person, and the concept of
    them as a subject): it gets all of them. Two records of one class are
    one thing LUX failed to merge: it gets neither."""
    changes, kinds = [], set()
    valid = {v for v in on_item if LUX_ID.fullmatch(v)}
    if valid != on_item:
        kinds.add("malformed")
    per_class = Counter(map(_class, wanted))
    twice = {v for v in wanted if per_class[_class(v)] > 1}
    if twice:
        kinds.add("same_class")
    right = wanted - twice

    # a live record's value somebody else gave the item: theirs to change
    theirs = {v for v in valid - right if live(v) and v not in uploaded}
    if theirs:
        kinds.add("added_by_hand")
    wrong = sorted(valid - right - theirs)

    def why(v):
        return "same_class" if v in twice else "other_record" if live(v) else "dead"

    put = []
    for new in sorted(right - valid):
        cls = _class(new)
        if new in deprecated:
            kinds.add("deprecated")
        elif cls in map(_class, theirs):
            pass                            # already under added_by_hand
        elif old := next((v for v in wrong if _class(v) == cls), None):
            wrong.remove(old)
            changes.append(("replace", old, new, why(old)))
        elif cls in map(_class, uploaded - valid):
            kinds.add("removed_since_upload")
        elif valid == on_item:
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
    with open(f"{path}.tmp", "w", encoding="utf-8") as fh:
        fh.write("\t".join(cols) + "\n")
        for row in rows:
            fh.write("\t".join(re.sub(r"[\t\r\n]", " ", c) for c in row) + "\n")
    os.replace(f"{path}.tmp", path)


def _where(by_item, values):
    """``{value: [item]}`` for `values`."""
    out = {}
    for q, vals in by_item.items():
        for v in vals & values:
            out.setdefault(v, []).append(f"Q{q}")
    return out


def plan(cfgs, idmap, cache, uploads, out_dir, max_change=0.25, endpoint=ENDPOINT):
    """Write ``plan.tsv``, ``review.tsv`` and ``plan.json`` to `out_dir`;
    returns the last's contents. `uploads` is `read_uploads`'s answer.
    ``over_limit`` is true when more than `max_change` of the values on
    Wikidata would be replaced or removed: a merged cache half built, or
    another map, looks like that."""
    check_canonical(cfgs)
    wanted = wanted_ids(cfgs, idmap, cache)
    if not wanted:
        raise PlanError("no published record has a Wikidata item: is the merged recordcache built?")
    logger.info(f"{len(wanted):,} Wikidata items in published records")
    current, deprecated = current_ids(endpoint)
    merged = merged_items(endpoint)
    logger.info(f"{len(current):,} items on Wikidata have a LUX id")
    uploads = {q: set(v) for q, v in uploads.items()}
    for by_item in (wanted, uploads):
        follow_merges(by_item, merged)
    still = sum(1 for q in uploads if q in current or q in deprecated)
    if still < MIN_STILL_THERE * len(uploads):
        raise PlanError(f"only {still:,} of the {len(uploads):,} items given a LUX id have one now: "
                        f"Wikidata's answer looks incomplete")

    known = set().union(*wanted.values())
    others = {v for vals in current.values() for v in vals if LUX_ID.fullmatch(v)} - known
    alive = known | published(cache, others)
    none = frozenset()
    changes, review, unchanged = [], [], 0
    for q in sorted(wanted.keys() | current.keys()):
        got, kinds = decide(current.get(q, none), deprecated.get(q, none), wanted.get(q, none),
                            uploads.get(q, none), alive.__contains__)
        changes += [(f"Q{q}", *c) for c in got]
        review += [(q, k) for k in kinds]
        if not got and not kinds:
            unchanged += 1

    involved = {v for q, _ in review for src in (current, wanted, uploads) for v in src.get(q, none)}
    uploaded_to, now_on = _where(uploads, involved), _where(current, involved)

    def elsewhere(q, where, *srcs):
        items = {i for src in srcs for v in src.get(q, none) for i in where.get(v, ())}
        return " ".join(sorted(items - {f"Q{q}"}))

    rows = [(f"Q{q}", kind, " ".join(sorted(current.get(q, none))),
             " ".join(sorted(wanted.get(q, none))),
             elsewhere(q, uploaded_to, current), elsewhere(q, now_on, wanted, uploads))
            for q, kind in review]
    os.makedirs(out_dir, exist_ok=True)
    _write(os.path.join(out_dir, "plan.tsv"), PLAN_COLS, changes)
    _write(os.path.join(out_dir, "review.tsv"), REVIEW_COLS, rows)

    statements = sum(len(v) for v in current.values())
    altered = sum(1 for c in changes if c[1] != "add")
    share = altered / statements if statements else 0.0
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
    path = os.path.join(out_dir, "plan.json")
    with open(f"{path}.tmp", "w", encoding="utf-8") as fh:
        json.dump(summary, fh, indent=2)
        fh.write("\n")
    os.replace(f"{path}.tmp", path)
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
