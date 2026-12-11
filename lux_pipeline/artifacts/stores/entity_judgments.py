"""The ``entity_judgments`` store (docs/artifacts.md, "Entity judgments"):
compiled, read and applied.

`EntityJudgments` compiles its members' judgments into ``{canonical URI:
judgment}``, the judgment ``{"id": replacement or None, "type": class,
"replaces": class, "via": [the URIs a chain of replacements passed
through], "origin": [{"artifact": member, ...}]}``; `JudgmentStore` reads
it, and `judgment_store` opens it once per process.

`Mapper.apply_judgments` (in `post_mapping`, after `fix_links` and
`trash_different_from`, before the rules and the record fixes) calls
`apply`, so every id it meets is canonical:

* the record's own URI judged with an ``id`` (a replacement, or null): the
  record is dropped: references to it name the replacement, or nothing;
* a class for the record (its own URI's judgment, else the first of its
  equivalents' whose class applies to it): `retype`;
* each equivalent: renamed to the replacement, removed for a null, given
  the class;
* each nested reference: renamed, its id removed for a null (it keeps its
  label and class), given the class.

A judgment's class applies to a node when it has no ``replaces`` or
``replaces`` is the node's class (``type_overrides``: a ``Type`` that is a
language becomes ``Language``; nothing else changes).
"""

import datetime
import logging

from cromulent import model

from ..base import ArtifactError
from .base import CompiledStore, StoreReader, class_problem, opened_store, where, write_store

logger = logging.getLogger("lux_pipeline")

JUDGMENT_FIELDS = ("id", "type", "replaces")


def judgment_problem(judgment):
    """Why `judgment` (from a member) is not one, or None."""
    if not isinstance(judgment, dict):
        return f"{judgment!r} is not a dict"
    extra = sorted(set(judgment) - set(JUDGMENT_FIELDS) - {"origin"})
    if extra:
        return f"unknown keys {', '.join(extra)}"
    if "id" not in judgment and "type" not in judgment:
        return "neither id nor type"
    if "id" in judgment and judgment["id"] is not None and \
            not (isinstance(judgment["id"], str) and judgment["id"]):
        return f"id {judgment['id']!r} is not a URI or null"
    if "replaces" in judgment and "type" not in judgment:
        return "replaces without type"
    for k in ("type", "replaces"):
        if k in judgment:
            problem = class_problem(judgment[k])
            if problem:
                return f"{k}: {problem}"
    if "origin" in judgment and not isinstance(judgment["origin"], dict):
        return f"origin {judgment['origin']!r} is not a dict"
    return None


def resolve_chains(judgments):
    """`judgments` with every chain of replacements followed to its end:
    ``a`` replaced by ``b`` and ``b`` by ``c`` gives ``a`` replaced by
    ``c``, and a ``null`` anywhere on the way ends it in ``null``. A
    judgment with no class of its own takes the first one on its chain
    (``replaces`` with it). Returns ``(judgments, chains)``; a cycle is an
    `ArtifactError` naming it."""
    out = {}
    chains = 0
    for key, j in judgments.items():
        if j.get("id") is None:
            out[key] = j
            continue
        path = [key]
        target = j["id"]
        typed = j if "type" in j else None
        while target is not None and target in judgments and "id" in judgments[target]:
            if target in path:
                raise ArtifactError("a cycle of replacements: " + " -> ".join(path + [target]))
            path.append(target)
            nxt = judgments[target]
            if typed is None and "type" in nxt:
                typed = nxt
            target = nxt["id"]
        if typed is None and target is not None and "type" in judgments.get(target, {}):
            typed = judgments[target]
        j = dict(j, id=target)
        if len(path) > 1:
            chains += 1
            j["via"] = path[1:]
        if typed is not None and "type" not in j:
            j["type"] = typed["type"]
            if "replaces" in typed:
                j["replaces"] = typed["replaces"]
        out[key] = j
    return out, chains


class EntityJudgments(CompiledStore):
    """``{"files": ["entity_judgments.lmdb"], "artifacts": [members]}``:
    every member's judgments, keyed by canonical URI (docs/artifacts.md,
    "Entity judgments"). A later member's ``id`` or ``type`` (with its
    ``replaces``) wins over an earlier one's, with a warning when they
    differ; a URI, or a replacement, the configuration cannot make
    canonical is left out and counted, as ``fix_links`` would drop it
    anyway; a judgment replacing a URI by itself keeps only its class.
    Chains are followed (`resolve_chains`)."""

    compiles = "judgments"
    db_name = b"judgments"

    def compile(self):
        """``(judgments, counts)``."""
        canon = self.configs.canonicalize
        judgments = {}
        counts = {m: {"judgments": 0, "not canonical": 0, "replacement not canonical": 0,
                      "itself": 0} for m in self.members}
        conflicts = 0
        for member, item in self.member_items():
            try:
                uri, judgment = item
            except (TypeError, ValueError):
                raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not (uri, judgment)")
            problem = judgment_problem(judgment)
            if problem:
                raise ArtifactError(f"{self.name}: member {member}: {uri}: {problem}")
            c = counts[member]
            key = canon(uri) if isinstance(uri, str) else None
            if key is None:
                c["not canonical"] += 1
                continue
            j = {k: judgment[k] for k in JUDGMENT_FIELDS if k in judgment}
            if j.get("id") is not None:
                target = canon(j["id"])
                if target is None:
                    c["replacement not canonical"] += 1
                    continue
                j["id"] = target
                if target == key:
                    del j["id"]
                    if "type" not in j:
                        c["itself"] += 1
                        continue
            origin = {"artifact": member, **(judgment.get("origin") or {})}
            have = judgments.get(key)
            if have is None:
                judgments[key] = {**j, "origin": [origin]}
            else:
                differs = [k for k in ("id", "type") if k in j and k in have and have[k] != j[k]]
                if differs:
                    conflicts += 1
                    logger.debug(f"{self.name}: {key}: {member} says "
                                 + ", ".join(f"{k} {j[k]}, not {have[k]}" for k in differs))
                if "id" in j:
                    have["id"] = j["id"]
                if "type" in j:
                    have.pop("replaces", None)
                    have.update({k: j[k] for k in ("type", "replaces") if k in j})
                have["origin"].append(origin)
            c["judgments"] += 1
        if conflicts:
            logger.warning(f"{self.name}: {conflicts:,} URIs judged differently by two members; "
                           f"the later member's judgment is kept")
        judgments, chains = resolve_chains(judgments)
        return judgments, {"members": counts, "conflicts": conflicts, "chains": chains}

    def generate(self, out_dir):
        rel = self.one_file()
        judgments, counts = self.compile()
        meta = {"store": self.name, "kind": "entity judgments",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, judgments, meta)
        logger.info(f"{self.name}: {written['entries']:,} judgments; "
                    + "; ".join(f"{m} " + ", ".join(f"{k} {v:,}" for k, v in c.items() if v)
                                for m, c in counts["members"].items())
                    + (f"; {counts['chains']:,} chains followed" if counts["chains"] else "")
                    + (f"; {written['too long']:,} URIs too long for LMDB left out"
                       if written["too long"] else ""))
        return {rel: written["entries"]}


class JudgmentStore(StoreReader):
    """The entity judgments store's file (`EntityJudgments`), read."""

    db_name = EntityJudgments.db_name


# --- applied as a record is mapped --------------------------------------------------------------

STORE = "entity_judgments"
STORE_FILE = "entity_judgments.lmdb"

# keys walked for nested references; equivalents are handled on their own,
# access points and conformance are documents, not entities (as fix_links)
SKIP = ("equivalent", "access_point", "conforms_to")
# a record's own keys that are not Linked Art properties
OWN = ("id", "type", "_label", "@context")

# the property a record of a class names its parent with
PARENT_PROPERTY = {"Place": "part_of", "Group": "member_of", "Type": "broader",
                   "Language": "broader", "Material": "broader", "MeasurementUnit": "broader",
                   "Currency": "broader"}

# {(pid, path): (mtime, JudgmentStore)}: one reader per process and file
_stores = {}
_class_properties = {}


def judgment_store(configs):
    """The entity judgments store `configs` has made, opened on first use in
    this process (reopened when the file changes), or None: no
    ``entity_judgments`` record (a warning once per process), not made
    (`Config.artifact_path` warns), or a configuration with no artifacts (a
    test's stub)."""
    return opened_store(configs, STORE, STORE_FILE, JudgmentStore, _stores,
                        f"no {STORE} artifact in the configuration: replaced Getty ids, language "
                        f"types and other entity judgments are not applied (docs/artifacts.md)")


def describe(entry):
    """A judgment `journey` found (``{"uri", "applies", "judgment"}``) as
    one line: what it does to the record and where it came from."""
    j = entry["judgment"]
    said = []
    if "id" in j:
        if entry["applies"] == "record":
            said.append(f"record dropped: replaced by {j['id']}" if j["id"]
                        else "record dropped: judged to be nothing")
        elif j["id"]:
            said.append(f"{entry['applies']} {entry['uri']} renamed {j['id']}")
        else:
            said.append(f"{entry['applies']} {entry['uri']} "
                        + ("removed" if entry["applies"] == "equivalent" else "unlinked"))
    else:
        said.append(f"{entry['applies']} {entry['uri']}")
    if j.get("type"):
        said.append(f"class {j['type']}" + (f" where it is {j['replaces']}" if j.get("replaces")
                                             else ""))
    if j.get("via"):
        via = j["via"] if isinstance(j["via"], list) else [j["via"]]
        said.append(f"via {', '.join(str(v) for v in via)}")
    origins = ", ".join(where(o) for o in j.get("origin") or []) or "origin not recorded"
    return f"{'; '.join(said)} ({origins})"


def class_properties(cls):
    """Every property a record of class `cls` may have, per cromulent's
    model (with what it inherits); None for a class it does not know."""
    if cls not in _class_properties:
        klass = getattr(model, cls, None)
        if not isinstance(klass, type):
            _class_properties[cls] = None
        else:
            props = set()
            for k in klass.__mro__:
                props.update(getattr(k, "_all_properties", None) or {})
            _class_properties[cls] = props
    return _class_properties[cls]


def class_applies(judgment, node_type):
    """The class `judgment` gives a node of class `node_type`, or None."""
    if not judgment or "type" not in judgment:
        return None
    replaces = judgment.get("replaces")
    if replaces is not None and replaces != node_type:
        return None
    return judgment["type"]


def _walk_ids(node, out):
    if "id" in node and isinstance(node["id"], str):
        out.add(node["id"])
    for k, v in node.items():
        if k in SKIP:
            continue
        if isinstance(v, list):
            for vi in v:
                if isinstance(vi, dict):
                    _walk_ids(vi, out)
        elif isinstance(v, dict):
            _walk_ids(v, out)


def record_ids(data):
    """Every id in a record that a judgment can be about: its own, its
    equivalents', and every nested reference's."""
    out = set()
    _walk_ids(data, out)
    for eq in data.get("equivalent", None) or []:
        if isinstance(eq, dict) and isinstance(eq.get("id"), str):
            out.add(eq["id"])
    return out


def retype(data, new, found, recid=None):
    """RETYPE: record `data` becomes class `new`. Its parent property moves
    when the classes name the parent differently (a Place's ``part_of``, a
    Type's ``broader``): a parent judged to be of class `new` as well (in
    `found`, the record's judgments) moves; any other is dropped, since a
    place's parent place is not a concept. Then every property the new
    class does not have is dropped (cromulent's model), and the equivalents
    of the old class get the new one. Returns ``{"moved": n, "dropped":
    [property, ...]}``."""
    old = data.get("type")
    data["type"] = new
    out = {"moved": 0, "dropped": []}
    old_p, new_p = PARENT_PROPERTY.get(old), PARENT_PROPERTY.get(new)
    allowed = class_properties(new)
    if old_p and new_p and old_p != new_p and old_p in data:
        parents = data.pop(old_p)
        parents = parents if isinstance(parents, list) else [parents]
        keep = [p for p in parents if isinstance(p, dict)
                and class_applies(found.get(p.get("id")), p.get("type")) == new]
        if keep:
            data.setdefault(new_p, [])
            data[new_p].extend(keep)
            out["moved"] = len(keep)
        if len(keep) < len(parents):
            out["dropped"].append(old_p)
    if allowed is not None:
        for k in list(data):
            if k not in OWN and not k.startswith("_") and k not in allowed:
                del data[k]
                out["dropped"].append(k)
    for eq in data.get("equivalent", None) or []:
        if isinstance(eq, dict) and eq.get("type") == old:
            eq["type"] = new
    if out["dropped"]:
        logger.debug(f"{recid or data.get('id')}: retyped {old} to {new}, dropped "
                     f"{', '.join(out['dropped'])}")
    return out


def _apply_nested(node, found, counts):
    j = found.get(node.get("id"))
    if j is not None:
        if "id" in j:
            if j["id"] is None:
                del node["id"]
                counts["unlinked"] += 1
            else:
                node["id"] = j["id"]
                counts["replaced"] += 1
        cls = class_applies(j, node.get("type"))
        if cls and cls != node.get("type"):
            node["type"] = cls
            counts["retyped"] += 1
    for k, v in node.items():
        if k in SKIP:
            continue
        if isinstance(v, list):
            for vi in v:
                if isinstance(vi, dict):
                    _apply_nested(vi, found, counts)
        elif isinstance(v, dict):
            _apply_nested(v, found, counts)


def apply(data, found):
    """Apply `found` (``{uri: judgment}``, the record's) to record `data`, in
    place. Returns None when the record is dropped (its own URI replaced or
    judged null), else the counts of what changed: ``{"retyped",
    "replaced", "unlinked", "record_class"}``."""
    counts = {"replaced": 0, "unlinked": 0, "retyped": 0, "record_class": None}
    if not found:
        return counts
    recid = data.get("id")
    own = found.get(recid)
    if own is not None and "id" in own:
        return None

    cls = class_applies(own, data.get("type"))
    if not cls:
        for eq in data.get("equivalent", None) or []:
            cls = class_applies(found.get(eq.get("id")) if isinstance(eq, dict) else None,
                                data.get("type"))
            if cls:
                break
    if cls and cls != data.get("type"):
        counts["record_class"] = (data.get("type"), cls)
        retype(data, cls, found, recid)

    if "equivalent" in data:
        new_eqs, seen = [], {recid}
        for eq in data["equivalent"]:
            j = found.get(eq.get("id")) if isinstance(eq, dict) else None
            if j is not None:
                if "id" in j:
                    if j["id"] is None:
                        counts["unlinked"] += 1
                        continue
                    eq["id"] = j["id"]
                    counts["replaced"] += 1
                eq_cls = class_applies(j, eq.get("type"))
                if eq_cls and eq_cls != eq.get("type"):
                    eq["type"] = eq_cls
                    counts["retyped"] += 1
            if isinstance(eq, dict) and eq.get("id") in seen:
                continue
            if isinstance(eq, dict) and "id" in eq:
                seen.add(eq["id"])
            new_eqs.append(eq)
        data["equivalent"] = new_eqs

    for k, v in data.items():
        if k in SKIP:
            continue
        if isinstance(v, list):
            for vi in v:
                if isinstance(vi, dict):
                    _apply_nested(vi, found, counts)
        elif isinstance(v, dict):
            _apply_nested(v, found, counts)
    return counts
