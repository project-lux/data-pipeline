"""What is this record, and where is it? Any reference an operator can
type, followed through every cache and the identity map.

    ref = resolve(cfgs, "http://vocab.getty.edu/aat/300033618")
    ref = resolve(cfgs, "aat:300033618")             # a curie
    ref = resolve(cfgs, "obj/12345", source="ycba")  # a bare identifier
    ref = resolve(cfgs, "7f3a...")                    # a YUID (bare UUID or full URI)
    j = Journey(cfgs, ref).look()    # datacache, recordcache, identity, merged, marklogic
    keys = sample(cfgs.external["aat"]["recordcache"], n=20, typ="Type")

What `lux interactive`, `lux viz` and ``manage-data.py --debug-record``
did by hand, for `lux show` and the web UI's record pages. Everything is
read through the cache contract (`storage/cache/abstract.py`) and the
idmap's lookups, so the filesystem stores of a test installation and the
Postgres stores of the build machine answer the same way.

A look never changes anything: nothing here stores a record, and
`Journey` with ``mapped=True`` maps the stored raw record with the source's
own mapper without fetching or storing (what that mapper reads of other
sources it reads as in a build).

Keys, as the pipeline writes them:

* a datacache row is keyed by the identifier;
* an internal source's recordcache by the identifier, an external one's
  by ``<identifier>##qua<Type>``;
* the identity map by the typed URI, ``<uri>##qua<Type>``, giving the
  YUID as a full URI (``<internal_uri><slug>/<uuid>``), and by that YUID,
  giving its members;
* the merged cache by the YUID's bare UUID.

The marklogic stage is not stored anywhere: it is the merged record through
the MarkLogic mapper, as the export makes it (`Journey.exported`).
"""

import copy
import itertools
import logging
import re
from contextlib import contextmanager
from dataclasses import asdict, dataclass

from lux_pipeline.config_schema import SOURCE_TYPES

logger = logging.getLogger("lux_pipeline")

# where a record may be, in the order it gets there (`Journey`)
STAGES = ("datacache", "recordcache", "mapped", "identity", "merged", "marklogic")

# curie prefixes that name LUX's own records (Config.split_curie)
YUID_PREFIXES = ("yuid", "final", "merged", "ml", "marklogic")
UUID_RE = re.compile(r"^[0-9a-fA-F]{8}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?[0-9a-fA-F]{4}-?"
                     r"[0-9a-fA-F]{12}$")


@dataclass
class Ref:
    """A resolved reference. `kind` is how it was typed: ``uri``,
    ``curie``, ``identifier`` (a source's own) or ``yuid``."""
    kind: str
    text: str
    source: str | None = None       # the source's name; None for a YUID
    group: str | None = None        # internal | external | results
    identifier: str | None = None   # as the source's datacache keys it
    uri: str | None = None          # <namespace><identifier>
    rectype: str | None = None      # from ##qua, when given
    uuid: str | None = None         # a YUID's bare UUID

    def as_dict(self):
        return asdict(self)


def group_of(cfgs, name):
    for g in SOURCE_TYPES:
        if name in getattr(cfgs, g):
            return g
    return None


def instantiate_source(cfgs, name):
    """Source `name`'s configuration with its components built, building
    them only the first time (`Config.instantiate` builds them again on
    every call, opening new connections). ValueError for an unknown name."""
    group = group_of(cfgs, name)
    if group is None:
        raise ValueError(f"Unknown source: {name}")
    cfg = getattr(cfgs, group)[name]
    if cfg.get("datacache") is None:
        cfgs.instantiate(name, group)
    return cfg


# --- resolving ----------------------------------------------------------------------------


def _yuid_ref(text, tail):
    uuid = tail.rstrip("/").rsplit("/", 1)[-1]
    if not UUID_RE.match(uuid):
        raise ValueError(f"{text!r}: {uuid!r} is not a YUID")
    return Ref(kind="yuid", text=text, uuid=uuid)


def resolve(cfgs, text, source=None):
    """`text` as a `Ref`: a YUID (a bare UUID, or a URI under
    ``internal_uri``), anything with ``##qua<Type>``, a URI of a
    configured source, a curie (``aat:300033618``, ``merged:<uuid>``), or
    -- with `source` -- a bare identifier of that source. ValueError
    saying what could not be made of it. Never fetches anything."""
    text = (text or "").strip()
    if not text:
        raise ValueError("nothing to look up")
    internal = getattr(cfgs, "internal_uri", "") or ""
    if UUID_RE.match(text):
        return Ref(kind="yuid", text=text, uuid=text)
    if internal and text.startswith(internal):
        return _yuid_ref(text, text[len(internal):])
    if "##qua" in text:
        base, rectype = cfgs.split_qua(text)[:2]
        if rectype not in cfgs.ok_record_types:
            raise ValueError(f"{text!r}: {rectype!r} is not a record type")
        ref = resolve(cfgs, base, source)
        if ref.kind == "yuid":
            raise ValueError(f"{text!r}: a YUID has no ##qua type")
        ref.text, ref.rectype = text, rectype
        return ref
    if text.startswith(("http://", "https://")):
        # the pipeline's own split, never a copy: its refusals (a match only
        # where a namespace starts; another source's URI wrapped in a
        # namespace names nothing) are what keeps outside data from naming
        # records it should not, and a lookup that resolved what the
        # pipeline refuses would misreport what it does
        found = cfgs.split_uri(cfgs.rewrite_uri(text))
        if found is None:
            raise ValueError(f"{text!r}: no configured source matches this URI")
        cfg, ident = found
        return Ref(kind="uri", text=text, source=cfg["name"], group=group_of(cfgs, cfg["name"]),
                   identifier=ident, uri=f"{cfg['namespace']}{ident}")
    if ":" in text:
        prefix, rest = text.split(":", 1)
        if prefix in YUID_PREFIXES:
            return _yuid_ref(text, rest)
        group = group_of(cfgs, prefix)
        if group is not None:
            cfg = getattr(cfgs, group)[prefix]
            ident = cfgs.fix_identifier(cfg, rest)
            return Ref(kind="curie", text=text, source=prefix, group=group, identifier=ident,
                       uri=f"{cfg.get('namespace', '')}{ident}")
    if source:
        group = group_of(cfgs, source)
        if group is None:
            raise ValueError(f"Unknown source: {source}")
        cfg = getattr(cfgs, group)[source]
        ident = cfgs.fix_identifier(cfg, text)
        return Ref(kind="identifier", text=text, source=source, group=group, identifier=ident,
                   uri=f"{cfg.get('namespace', '')}{ident}")
    raise ValueError(f"{text!r} is neither a URI, a curie (source:identifier) nor a YUID; "
                     f"give the source for a bare identifier")


# --- looking ------------------------------------------------------------------------------


def record_types(cfgs):
    """Every type a key can carry (``make_qua`` folds Material, Language,
    ... into Type), in configuration order."""
    return list(dict.fromkeys(cfgs.parent_record_types.get(t, t) for t in cfgs.ok_record_types))


def row_data(row):
    """A cache row's record, or None when it has none."""
    data = row.get("data") if isinstance(row, dict) else None
    return data if isinstance(data, dict) else None


def row_type(row):
    """The class a row's record says it is, or None."""
    typ = (row_data(row) or {}).get("type")
    return typ if isinstance(typ, str) else None


def record_type(hit):
    """`row_type` of a cache's ``{"key", "row"}``, or None."""
    return row_type(hit["row"]) if hit else None


def record_keys(cfgs, ref, group, rectype=None):
    """The recordcache keys to try for `ref`, most likely first: the bare
    identifier for an internal (or results) source, the typed one for an
    external; every type when the type is not known."""
    typed = [cfgs.make_qua(ref.identifier, t)
             for t in ([rectype] if rectype else record_types(cfgs))]
    return [*typed, ref.identifier] if group == "external" else [ref.identifier, *typed]


class Journey:
    """Where the record `ref` names is in the pipeline: each stage looked
    at in turn, `look` giving them all::

        {"ref": ref.as_dict(),
         "datacache", "recordcache": {"key", "row"} | None,                 # the source's caches
         "mapped": {"records": [...]} | None,                                # with mapped=True
         "identity": {"yuid", "uuid", "key", "members": [...]} | None,
         "subsidiary": {"key", "master", "asked", "master_yuid", "local_yuid",
                        "minted_here", "state", "changes": [...]} | None,
         "merged": {"key", "row"} | None,                                    # by the YUID's UUID
         "marklogic": {"key", "row": {"data"}} | None,                     # the merged, mapped
         "fixes": {source or "merged": [row, ...]} | None,                  # record_fixes rows
         "pairs": [{"relation", "uri", "partner", "origin"}] | None,        # the pairs store's
         "judgments": [{"uri", "applies", "judgment"}] | None,              # entity judgments
         "rules": [{"rule", "table", "rows": {key: value}}] | None,          # record rules' rows
         "ai": [{"artifact", "uri", "values": [{"id", "value"}]}] | None,  # AI artifacts' values
         "notes": [...]}

    A store that cannot answer becomes a note and a None, so looking never
    raises once `ref` is resolved. The source must be built
    (`instantiate_source`), and the results for merged / marklogic; a
    cache that is not there is None. `idmap` defaults to
    ``cfgs.get_idmap()``; a long-lived process passes one with its memory
    cache off. Rows are as the caches return them (times as datetimes:
    ``json.dumps(..., default=str)``).

    The judgments and rules are applied as the record is mapped, so the
    stored record has lost what they looked up (a renamed reference, a
    filled period): with `mapped` they are looked up as the mapper does, on
    the record just before each step (`map_steps`), else on the stored
    record, with a note."""

    def __init__(self, cfgs, ref, *, mapped=False, idmap=None):
        self.cfgs = cfgs
        self.ref = ref
        self.map_it = mapped
        self.idmap = idmap
        self.notes = []
        # the source's configuration; None for a YUID
        self.cfg = None if ref.kind == "yuid" else getattr(cfgs, ref.group)[ref.source]
        # the record's class, once a stage says it, and the YUID's UUID
        self.rectype = None
        self.uuid = ref.uuid
        self.steps = None
        self.datacache = self.recordcache = self.mapped = None
        self.identity = self.subsidiary = self.merged = self.marklogic = None

    @contextmanager
    def noting(self, label):
        """What goes wrong inside is a note about `label`, not an error."""
        try:
            yield
        except Exception as e:
            self.notes.append(f"{label}: {type(e).__name__}: {e}")

    def look(self):
        """Every stage, as the dict above."""
        if self.idmap is None:
            with self.noting("identity: no idmap"):
                self.idmap = self.cfgs.get_idmap()
        if self.cfg is not None:
            self.look_in_source()
            if self.map_it:
                self.look_at_mapping()
            if self.idmap is not None:
                self.look_in_idmap()
        self.look_in_results()
        if self.identity is None and self.idmap is not None:
            self.notes.append("identity: not in the identity map")
        out = {"ref": self.ref.as_dict(), "datacache": self.datacache, "mapped": self.mapped,
               "recordcache": self.recordcache, "identity": self.identity, "merged": self.merged,
               "marklogic": self.marklogic, "fixes": self.fixes(), "pairs": self.pairs(),
               "ai": self.ai_values(), "judgments": None, "rules": None,
               "subsidiary": self.subsidiary, "notes": self.notes}
        if self.cfg is not None:
            out["judgments"] = self.judgments()
            out["rules"] = self.rules()
            if self.steps is None and (out["judgments"] is not None or out["rules"] is not None):
                self.notes.append("judgments, rules: looked up on the stored record, after they "
                                  "were applied; mapping it (--map) shows what they found as it "
                                  "was mapped")
        return out

    # --- the source's caches ----------------------------------------------------------

    def lookup(self, cache, keys, label):
        """``{"key", "row"}`` for the first of `keys` the cache holds, or
        None. One query for several keys where the cache has
        ``get_multi``."""
        keys = [k for k in dict.fromkeys(keys) if k]
        if cache is None or not keys:
            return None
        with self.noting(label):
            if len(keys) == 1:
                row = cache.get(keys[0])
                return {"key": keys[0], "row": row} if row is not None else None
            found = cache.get_multi(keys)
            for k in keys:
                if found.get(k) is not None:
                    return {"key": k, "row": found[k]}
        return None

    def look_in_source(self):
        """The source's datacache and recordcache, and the record's class
        as they give it."""
        cfgs, ref = self.cfgs, self.ref
        self.datacache = self.lookup(self.cfg.get("datacache"), [ref.identifier], "datacache")
        hint = ref.rectype or record_type(self.datacache)
        hint = hint if hint in cfgs.ok_record_types else None
        self.recordcache = self.lookup(self.cfg.get("recordcache"),
                                       record_keys(cfgs, ref, ref.group, hint), "recordcache")
        if self.recordcache and "##qua" in self.recordcache["key"]:
            self.notes.append(f"recordcache: found under the typed key {self.recordcache['key']}")
        rectype = ref.rectype or record_type(self.recordcache) or hint
        if rectype is not None:
            rectype = cfgs.parent_record_types.get(rectype, rectype)
        self.rectype = rectype

    # --- mapping it again -------------------------------------------------------------

    def look_at_mapping(self):
        """The stored raw record mapped as it would be now, and what each
        step was given."""
        if self.datacache is None:
            self.notes.append("mapped: no datacache record to map")
            return
        if self.cfg.get("acquirer") is None or self.cfg.get("mapper") is None:
            self.notes.append("mapped: the source has no acquirer or mapper")
        else:
            with self.noting("mapped"):
                recs = self.map_record()
                self.mapped = {"records": recs}
                if not recs:
                    self.notes.append("mapped: the mapper made no record of it")
            self.steps = self.map_steps()

    def raw_records(self, row):
        """What the source's mapper makes of the raw `row`, before
        `Mapper.post_mapping`: ``(records, whether it may make several)``."""
        mapper = self.cfg["mapper"]
        if self.cfg["acquirer"].returns_multiple(row):
            return mapper.transform_all(row), True
        ok = self.cfgs.ok_record_types
        rectype = self.rectype if self.rectype in ok else row_type(row)
        return [mapper.transform(row, rectype if rectype in ok else None)], False

    def map_record(self):
        """The stored raw record mapped as the acquirer does after
        fetching: a list. Nothing is fetched (the row is given) or stored
        (``store=False``)."""
        row = copy.deepcopy(self.datacache["row"])
        recs, several = self.raw_records(row)
        out = []
        for rec in recs:
            if not several:
                if rec is None:
                    continue
                rec["identifier"] = row.get("identifier")
            rec = self.cfg["acquirer"].do_post_map(rec, rec["data"]["type"], store=False)
            if rec:
                out.append(rec)
        return out

    def map_steps(self):
        """``[(before_judgments, before_rules)]``, the record's data as
        `Mapper.post_mapping` has it just before the entity judgments and
        just before the record rules, for each record the mapper makes of
        the stored raw one (``before_rules`` None when a judgment drops
        it); None when it cannot be mapped (a note). Nothing is fetched or
        stored."""
        mapper = self.cfg["mapper"]
        with self.noting("judgments, rules: could not map the record"):
            out = []
            for rec in self.raw_records(copy.deepcopy(self.datacache["row"]))[0]:
                rec = mapper.fix_links(rec) if rec else None
                rec = mapper.trash_different_from(rec) if rec else None
                if not rec or not isinstance(rec.get("data"), dict):
                    continue
                before = copy.deepcopy(rec["data"])
                rec = mapper.apply_judgments(rec)
                out.append((before, copy.deepcopy(rec["data"]) if rec else None))
            return out
        return None

    # --- the identity map -------------------------------------------------------------

    def look_in_idmap(self):
        """The record's identity and, in a subsidiary map, its standing
        with the master."""
        types = record_types(self.cfgs)
        if self.rectype in types:
            types = [self.rectype]
        keys = [self.cfgs.make_qua(self.ref.uri, t) for t in types]
        with self.noting("identity"):
            found = self.find_cluster(keys)
            if found:
                self.set_identity(*found)
        # the identity's key, else the first typed key the master was asked
        # about or the map has (a removed mapping has no identity)
        self.subsidiary = self.standing([self.identity["key"]] if self.identity else keys)

    def find_cluster(self, keys):
        """``(key, yuid, members)`` for the first of `keys` the idmap
        knows, or None."""
        idmap = self.idmap
        if hasattr(idmap, "get_cluster"):
            for k in keys:
                yuid, members = idmap.get_cluster(k)
                if yuid:
                    return k, yuid, members
            return None
        if len(keys) > 1 and hasattr(idmap, "get_multi"):
            found = idmap.get_multi(keys)
            keys = [k for k in keys if found.get(k)]
        for k in keys:
            yuid = idmap.get(k)
            if yuid:
                return k, yuid, idmap.get(yuid)
        return None

    def set_identity(self, key, yuid, members):
        """The identity found at `key`: its members sorted, without the
        update token."""
        self.uuid = yuid.rstrip("/").rsplit("/", 1)[-1]
        self.identity = {"yuid": yuid, "uuid": self.uuid, "key": key,
                         "members": sorted(m for m in (members or ())
                                           if not (m.startswith("__") and m.endswith("__")))}

    def standing(self, keys):
        """What a subsidiary idmap (`storage.idmap.subsidiary`) and its
        master say about the first of `keys` either knows, else the first
        tried, with the ``key`` looked at (`IdMap.standing`). None when the
        idmap is not a subsidiary."""
        if not hasattr(self.idmap, "standing"):
            return None
        first = None
        with self.noting("subsidiary"):
            for k in keys:
                found = dict(self.idmap.standing(k), key=k)
                if found["asked"] or found["local_yuid"]:
                    return found
                first = first or found
        return first

    # --- the merged record ------------------------------------------------------------

    def look_in_results(self):
        """The merged record of the YUID's UUID and, for a reference that
        was a YUID, its identity; then the merged record as the export
        writes it."""
        results = getattr(self.cfgs, "results", {})
        if not self.uuid:
            return
        merged_cache = (results.get("merged") or {}).get("recordcache")
        self.merged = self.lookup(merged_cache, [self.uuid], "merged")
        if self.cfg is None and self.idmap is not None:
            yuid = self.find_yuid()
            if yuid:
                members = None
                with self.noting("identity"):
                    members = self.idmap.get(yuid)
                self.set_identity(yuid, yuid, members)
        self.marklogic = self.exported((results.get("marklogic") or {}).get("mapper"))

    def find_yuid(self):
        """The full YUID URI for the bare UUID: the merged record's id,
        else each record kind's slug tried in the idmap."""
        rid = (self.merged["row"].get("data") or {}).get("id") if self.merged else None
        if isinstance(rid, str) and rid.endswith(self.uuid):
            return rid
        with self.noting("identity"):
            for slug in dict.fromkeys(self.cfgs.ok_record_types.values()):
                cand = f"{self.cfgs.internal_uri}{slug}/{self.uuid}"
                if self.idmap.get(cand):
                    return cand
        return None

    def exported(self, mapper):
        """``{"key", "row": {"data": <document>}}``: the merged record as
        the export writes it, the marklogic results' `mapper` over a copy
        of the merged row (nothing stores the documents); None with no
        merged record or no mapper, or when the mapper fails (a note)."""
        if self.merged is None or mapper is None:
            return None
        row = copy.deepcopy(self.merged["row"])
        data = row.get("data") if isinstance(row, dict) else None
        if not isinstance(data, dict):
            return None
        doc = None
        with self.noting("marklogic"):
            doc = mapper.transform(row, data.get("type"))
        return None if doc is None else {"key": self.merged["key"], "row": {"data": doc}}

    # --- what the compiled stores say of it -------------------------------------------

    def store(self, reader, label):
        """The open store `reader` (a `StoreReader` class) reads, or None:
        no record of it (a look: the build says it once), not made, or one
        that will not open (a note about `label`)."""
        if not reader.configured(self.cfgs):
            return None
        with self.noting(label):
            return reader.opened(self.cfgs)
        return None

    def source_records(self):
        """The rows of the source's record: as mapped now, else as
        stored."""
        recs = (self.mapped or {}).get("records") or []
        return recs or ([self.recordcache["row"]] if self.recordcache else [])

    def step_data(self, step):
        """The record's data as the mapper has it before `step` (0 the
        entity judgments, 1 the rules), else the stored record's."""
        if self.steps is not None:
            return [s[step] for s in self.steps if s[step] is not None]
        data = row_data(self.recordcache["row"]) if self.recordcache else None
        return [] if data is None else [data]

    def uris(self):
        """The record's URI and its equivalents' (the mapped record's, else
        the recordcache's, else the merged record's), canonical where they
        can be made so, each once: what the pairs and the AI values are
        keyed by."""
        uris = [self.ref.uri] if self.cfg is not None and self.ref.uri else []
        recs = self.source_records() or ([self.merged["row"]] if self.merged else [])
        for rec in recs:
            equivs = (row_data(rec) or {}).get("equivalent") or []
            uris += [e.get("id") for e in (equivs if isinstance(equivs, list) else [equivs])
                     if isinstance(e, dict)]
        return list(dict.fromkeys(self.canonical(u) for u in uris if isinstance(u, str) and u))

    def canonical(self, uri):
        """`uri` made canonical, or as it is when it cannot be."""
        canon = getattr(self.cfgs, "canonicalize", None)
        return (canon(uri) if callable(canon) else None) or uri

    def fixes(self):
        """``{name: rows}``: the ``record_fixes`` rows the source's mapper
        applies to the record and the merged mapper to the merged record,
        the names with none left out; None when there is no store. The rows
        are looked up by the record as stored, after its fixes: a fix that
        removed an equivalent no longer finds the rows filed under it."""
        from lux_pipeline.artifacts.stores.record_fixes import FixesStore
        store = self.store(FixesStore, "fixes")
        if store is None:
            return None
        found = {}

        def add(name, identifier, row):
            data = row_data(row)
            rows = store.rows_for(name, identifier, data) if data is not None else None
            if rows:
                found.setdefault(name, []).extend(rows)

        with self.noting("fixes"):
            if self.cfg is not None:
                for rec in self.source_records():
                    add(self.ref.source, self.ref.identifier, rec)
            if self.merged:
                add("merged", self.merged["key"], self.merged["row"])
        return found

    def pairs(self):
        """The ``pairs`` store's same-as and different-from pairs of the
        record's `uris`, each with its origins; None when there is no
        store."""
        from lux_pipeline.artifacts.stores.pairs import PairsStore
        store = self.store(PairsStore, "pairs")
        if store is None:
            return None
        with self.noting("pairs"):
            return store.pairs_of(self.uris())
        return None

    def ai_values(self):
        """Every AI artifact's values (`artifacts.ai.values_for`) for the
        record's `uris`; None when no AI artifact is configured."""
        from lux_pipeline.artifacts import ai
        if not ai.ai_artifacts(self.cfgs):
            return None
        with self.noting("ai"):
            return ai.values_for(self.cfgs, self.uris())
        return None

    def judgments(self):
        """``[{"uri", "applies", "judgment"}]``: the entity judgments of the
        ids in the source's record, each saying what it applies to
        (``record``, ``equivalent`` or ``reference``), the record's own URI
        first; None when there is no store. Looked up on the record as the
        mapper has it before the judgments (`step_data`) and the record's
        own URI."""
        from lux_pipeline.artifacts.stores import entity_judgments
        store = self.store(entity_judgments.JudgmentStore, "judgments")
        if store is None:
            return None
        records = self.step_data(0)
        own = {d.get("id") for d in records}
        if self.ref.uri:
            own.add(self.canonical(self.ref.uri))
        own.discard(None)
        ids, equivs = set(own), set()
        for d in records:
            ids |= entity_judgments.Judging.ids(d)
            for eq in d.get("equivalent") or []:
                if isinstance(eq, dict) and isinstance(eq.get("id"), str):
                    equivs.add(eq["id"])
        found = None
        with self.noting("judgments"):
            found = store.get_many(sorted(ids))
        if found is None:
            return None
        rows = [{"uri": uri, "judgment": j,
                 "applies": "record" if uri in own else "equivalent" if uri in equivs else "reference"}
                for uri, j in found.items()]
        order = {"record": 0, "equivalent": 1, "reference": 2}
        return sorted(rows, key=lambda r: (order[r["applies"]], r["uri"]))

    def rules(self):
        """``[{"rule", "table", "rows": {key: value}}]``: for each record
        rule of the source and the record's class, the rows of its table
        the record finds, rules finding none left out; None when there is
        no ``rule_tables`` store. Looked up on the record as the mapper has
        it before the rules (`step_data`). What a rule does with its rows is
        its own (`Rule.apply`)."""
        from lux_pipeline.artifacts.stores.rule_tables import RuleSet, TableStore
        store = self.store(TableStore, "rules")
        if store is None:
            return None
        rule_set = None
        with self.noting("rules"):
            rule_set = RuleSet(self.cfgs, self.ref.source)
        if rule_set is None:
            return None
        found = []
        with self.noting("rules"):
            for d in self.step_data(1):
                for rule in rule_set.for_class(d.get("type")):
                    keys = rule.keys(copy.deepcopy(d))
                    rows = store.lookup([(rule.table, k) for k in keys]) if keys else {}
                    if rows:
                        found.append({"rule": rule.name, "table": rule.table,
                                      "rows": {k: v for (_, k), v in sorted(rows.items())}})
        return found


def metadata(cache, key):
    """``{field: value}`` of a record's metadata (insert / record /
    refresh time, valid, change), the fields the cache has a value for."""
    from lux_pipeline.storage.cache.abstract import METADATA_FIELDS
    out = {}
    for field in METADATA_FIELDS:
        try:
            md = cache.metadata(key, field)
        except Exception:
            md = None
        if md and md.get(field) is not None:
            out[field] = md[field]
    return out


def sample(cache, n=50, typ=None, since=None):
    """Up to `n` keys of `cache`: of records of type `typ` (``Concept``
    is any concept type; this reads records, so it scans the cache), or
    with a record time of at least `since`, or any.

    Nothing is left open afterwards. A Postgres cache iterates through a
    server-side cursor on a second connection (``iterating_conn``); stopping
    after `n` keys closes the cursor (closing the generator) but would leave
    that connection idle in its transaction, holding the table's ACCESS
    SHARE lock (a later TRUNCATE or CLUSTER of the table then fails), and
    ``end_read`` ends only the main connection's. So that transaction is
    rolled back here, where the iteration is known to be over; not in
    ``end_read``, which a build calls while a slice may still be
    iterating."""
    it = None
    try:
        if typ:
            it = cache.iter_keys_type(typ)
        elif since:
            it = cache.iter_keys_since(since)
        else:
            it = cache.iter_keys()
        return [str(k) for k in itertools.islice(it, max(0, int(n)))]
    finally:
        close = getattr(it, "close", None)
        if close is not None:
            close()
        end = getattr(cache, "end_read", None)
        if end is not None:
            end()
        conn = getattr(cache, "iterating_conn", None)
        if conn is not None and not getattr(conn, "autocommit", True):
            try:
                conn.rollback()
            except Exception as e:  # a look must not fail on tidying up
                logger.debug(f"ending the iteration's transaction: {e}")


def validate(cfgs, row):
    """Validation errors of a record row (``{"data": ...}``) as lines,
    ``[]`` when it is valid. FileNotFoundError when the validator's
    schemas are missing; ValueError for a record of a class the schemas do
    not cover."""
    v = getattr(cfgs, "validator", None)
    if v is None:
        raise ValueError("no validator configured (validatorClass in base)")
    if not isinstance(row, dict) or "data" not in row:
        row = {"data": row}
    return [f"/{'/'.join(str(x) for x in e.absolute_path)} --> {e.message}" for e in v.validate(row)]


def identity_graph(cfgs, uri_a, uri_b):
    """How reconciliation connected two URIs of one identity: `lux viz`'s
    graph as data (`cli.viz.graph_data`)."""
    from lux_pipeline.cli.viz import graph_data
    return graph_data(cfgs, uri_a, uri_b)
