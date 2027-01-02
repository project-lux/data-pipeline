import logging
from lux_pipeline.process.utils.mapper_utils import get_year_from_timespan
from lux_pipeline.storage.lmdb.index import open_index
from lux_pipeline.process.utils.objects import resolve_object, roots_of
from lux_pipeline.config_schema import INDEXES, Index
from lux_pipeline.process.base.component import Component
import re
import time

logger = logging.getLogger("lux_pipeline")


# Abstract class definition, useless without actual data
class Reconciler(Component):
    def __init__(self, config):
        super().__init__(config)
        self.config = config
        self.namespace = config["namespace"]
        self.configs = config["all_configs"]
        self.debug = config["all_configs"].debug_reconciliation
        self.debug_graph = {}

    def should_reconcile(self, rec, reconcileType="all"):
        """
        Determines whether a record should be reconciled based on the type of reconciliation.

        Args:
            rec (dict): The record to evaluate for reconciliation.
            reconcileType (str): The type of reconciliation ("name", "uri", or "all").

        Returns:
            bool: True if the record should be reconciled, False otherwise.
        """
        data = rec.get("data",rec)
        if reconcileType == "name":
            if self.name_index is None:
                return False
            if "identified_by" not in data:
                return False  # Records without names should not be reconciled
        elif reconcileType == "uri":
            if self.id_index is None:
                return False
            if "equivalent" not in data:
                return False
        elif reconcileType == "all" and self.name_index is None and self.id_index is None:
            return False

        if rec.get("source") and rec["source"] == self.config["name"]:
            # Don't reconcile against self
            return False

        return True

    def reconcile(self, record, reconcileType="all"):
        identifier = None
        if self.should_reconcile(record):
            # does entity exist in this dataset?
            pass
        return identifier

    def extract_uris(self, rec):
        equivs = rec.get("equivalent", [])
        return [x["id"] for x in equivs if "id" in x]

    def clean_names(self, name):
        return re.sub(r'[\u200b-\u200f\u202a-\u202e]', '', name).lower().strip()

    def extract_names(self, rec):
        ns = self.configs.external["aat"]["namespace"]
        gbls = self.configs.globals_cfg
        aat_primaryName = ns + gbls["primaryName"]

        check_langs = {
            ns + gbls["lang_en"]: 1,  # 820,063
            ns + gbls["lang_fr"]: 3,  # 308,196
            ns + gbls["lang_nl"]: 4,  # 307,119
            ns + gbls["lang_de"]: 5,  # 304,000
            ns + gbls["lang_es"]: 6,  # 259,160
            ns + gbls["lang_ar"]: 7,  # 184,612
            ns + "300389115": 8,  # 172,184
            ns + gbls["lang_zh"]: 9,  # 148,055
        }

        # FIXME: These should be globals!
        aat_firstName = "http://vocab.getty.edu/aat/300404651"
        aat_middleName = "http://vocab.getty.edu/aat/300404654"
        aat_lastName = "http://vocab.getty.edu/aat/300404652"

        vals = {}
        typ = rec["type"]
        nms = rec.get("identified_by", [])
        for nm in nms:
            langs = nm.get("language", [])
            langids = [lg.get("id", None) for lg in langs]
            if None in langids:
                logger.warning(f"None in Name language: {rec['id']}")

            cxns = nm.get("classified_as", [])
            cxnids = [cx.get("id", None) for cx in cxns]
            if None in cxnids:
                logger.warning(f"None in Name classifications: {rec['id']}")


            # Desired result: lowest numbered language that matches
            # or 2 if no language
            if aat_primaryName in cxnids and "content" in nm:
                val = self.clean_names(nm['content'])
                if not langs:
                    # primary name, no language = 2
                    vals[val] = 2
                else:
                    # This relies on the check_langs dict being processed in order
                    matched = False
                    for lang_id, num in check_langs.items():
                        if lang_id in langids:
                            vals[val] = num
                            matched = True
                            break
                    if not matched:
                        # base is 1, and 2 is skipped so len()+2 for next one
                        vals[val] = len(check_langs)+2

                if typ == "Person":
                    if "part" in nm:
                        parts = nm["part"]
                        if not isinstance(parts, list):
                            parts = [parts]
                        first = ""
                        middle = ""
                        last = ""
                        for part in parts:
                            cxns = part.get("classified_as", [])
                            if aat_firstName in [cx["id"] for cx in cxns]:
                                first = self.clean_names(part['content'])
                            elif aat_middleName in [cx["id"] for cx in cxns]:
                                middle = self.clean_names(part['content'])
                            elif aat_lastName in [cx["id"] for cx in cxns]:
                                last = self.clean_names(part['content'])

                        if last and first and middle:
                            vals[f"{last}, {first} {middle}"] = 1
                            break
                        elif last and first:
                            vals[f"{last}, {first}"] = 1
                elif typ == "Place" and "--" in val:
                    val1, val2 = val.split("--", 1)
                    vals[f"{val2} ({val1})"] = 1
                    vals[f"{val1} ({val2})"] = 1

        if typ == "Person":
            birth = get_year_from_timespan(rec.get("born", {}))
            death = get_year_from_timespan(rec.get("died", {}))
            if birth or death:
                for v in vals.copy().keys():
                    if birth and birth not in v:
                        vals[f"{v}, {birth}-"] = 1
                    if death and death not in v:
                        vals[f"{v}, -{death}"] = 1
                    if birth and death and birth not in v and death not in v:
                        vals[f"{v}, {birth}-{death}"] = 1
        return vals


_UNOPENED = object()


class LazyIndexes:
    """``name_index`` / ``id_index`` opened on first use, not in ``__init__``.

    The indexes are the source's index artifacts (``<source>.reconcile_label``,
    ``<source>.reconcile_id``: `Config.index_path`). Opening eagerly meant a
    source could not be instantiated at all while its index did not exist
    yet -- which blocked making it, and every other command on a fresh
    machine -- and that every worker opened every index at start-up whether
    it reconciled against it or not. A configured index that fails to open
    must still be LOUD: swallowing it set the index to None,
    should_reconcile() then returned False, and that worker silently
    emitted zero assertions for its whole slice. So the first access
    raises, with the same message as before; a stale index is logged once
    per process as it is opened. An unconfigured index is ``None``. The
    attributes stay assignable (tests, subclasses).
    """

    def _init_indexes(self, config):
        cfgs = config.get("all_configs")
        source = config.get("name")
        paths = {}
        for which, index in INDEX_KINDS:
            paths[which] = cfgs.index_path(source, index) if cfgs is not None and source else ""
        self._index_paths = paths
        self._indexes = {"name": _UNOPENED, "id": _UNOPENED}

    def _ensure_index_state(self):
        # an instance built without __init__ (tests use object.__new__) and
        # then assigned an index
        if not hasattr(self, "_indexes"):
            self._init_indexes(getattr(self, "config", None) or {})

    def _index(self, which):
        self._ensure_index_state()
        idx = self._indexes[which]
        if idx is _UNOPENED:
            self._warn_if_stale(which)
            idx = self._indexes[which] = self._open_index(self._index_paths[which], which)
        return idx

    def _warn_if_stale(self, which):
        config = getattr(self, "config", None) or {}
        cfgs, source = config.get("all_configs"), config.get("name")
        if cfgs is not None and source and self._index_paths.get(which):
            try:
                cfgs.index_path(source, dict(INDEX_KINDS)[which], warn=True)
            except Exception as e:
                logger.debug(f"{source}: the {which} index's state not read: {e}")

    @property
    def name_index(self):
        return self._index("name")

    @name_index.setter
    def name_index(self, value):
        self._ensure_index_state()
        self._indexes["name"] = value

    @property
    def id_index(self):
        return self._index("id")

    @id_index.setter
    def id_index(self, value):
        self._ensure_index_state()
        self._indexes["id"] = value


# Lightning Memory-Mapped DB Reconciler


class LmdbReconciler(LazyIndexes, Reconciler):
    def __init__(self, config):
        super().__init__(config)
        self._init_indexes(config)

    def _open_index(self, fn, which):
        if not fn:
            return None
        last_err = None
        for attempt in range(3):
            try:
                return open_index(fn)
            except Exception as e:
                last_err = e
                time.sleep(0.5 * (attempt + 1))
        raise RuntimeError(
            f"Could not open {which} index {fn} for {self.config.get('name', '?')}: "
            f"{last_err}. Reconciliation would silently be disabled for this worker."
        )

    def get_keys_like(self, which, key):
        # Use set_range()
        pass

    def reconcile(self, rec, reconcileType="all"):
        # Match by primary name
        if not reconcileType in ["all", "name", "uri"]:
            return None
        if not self.should_reconcile(rec, reconcileType):
            return None
        if "data" in rec:
            rec = rec["data"]

        matches = {}
        my_type = rec["type"]

        # should_reconcile() only rejects "all" when BOTH indexes are absent,
        # so a source configured with one of the two reached the other branch
        # with a None index and died on it. Skip the half that has no index.
        if reconcileType in ["all", "name"] and self.name_index is not None:
            # Get name from Record
            vals = self.extract_names(rec)
            vals = dict(sorted(vals.items(), key=lambda item: (item[1], -len(item[0]))))
            for nm, num in vals.items():
                if self.debug:
                    logger.debug(f"names: {vals}")
                # One lookup. This was `in` then `[nm]`, and a third
                # `[nm]` whenever the value did not unpack -- three
                # transactions against the index for one answer, per name, per
                # record, in every worker.
                hit = self.name_index.get(nm)
                if hit is not None:
                    try:
                        (k, typ) = hit
                    except Exception:
                        k = hit
                        typ = None
                    if typ is not None and my_type == typ:
                        if self.debug:
                            recid = rec.get("id", "")
                            if recid:
                                try:
                                    self.debug_graph[rec["id"]].append(
                                        (f"{self.namespace}{k}", "nm")
                                    )
                                except Exception:
                                    self.debug_graph[rec["id"]] = [
                                        (f"{self.namespace}{k}", "nm")
                                    ]
                        try:
                            matches[k].append(nm)
                            if num > 1:
                                logger.error(
                                    f"!!!Base reconciler matched a non-English name: {nm}, with lang value {num}"
                                )
                        except Exception:
                            matches[k] = [nm]
                        break

        if reconcileType in ["all", "uri"] and self.id_index is not None:
            for e in self.extract_uris(rec):
                hit = self.id_index.get(e)
                if hit is not None:
                    (uri, typ) = hit
                    if my_type != typ and self.debug:
                        logger.debug(
                            f"cross-type match: record has {my_type} and external has {typ}"
                        )
                    try:
                        matches[uri].append(e)
                    except Exception:
                        matches[uri] = [e]
                    if self.debug:
                        try:
                            self.debug_graph[e].append(
                                (f"{self.namespace}{uri}", "uri")
                            )
                        except Exception:
                            self.debug_graph[e] = [(f"{self.namespace}{uri}", "uri")]

        if len(matches) == 1:
            return f"{self.namespace}{list(matches.keys())[0]}"
        elif matches:
            ms = list(matches.items())
            # Most supporting matches first; the old key len(x) was always 2
            # (a (uri, [matches]) tuple), making the "best match" whichever
            # landed last in dict order. Tie-break on uri for determinism.
            ms.sort(key=lambda x: (-len(x[1]), x[0]))
            if self.debug:
                logger.debug(f"Found multiple matches: {ms}")
            return f"{self.namespace}{ms[0][0]}"
        else:
            return None


# ------------------------------------------------- indexes not usable

# (the word a reconciler knows an index by, its name): `config_schema.INDEXES`
INDEX_KINDS = tuple((index.label, index.name) for index in INDEXES)


def index_unusable(cache, name):
    """Why index artifact `name` cannot be reconciled against, or None:
    stale at the error level (never made, its file missing, past its
    errorAgeDays) or out of date (past its maxAgeDays, its record or
    generator changed). A stand-in is usable: it is there to be used until
    its generator can make it. The source's datacache is not read."""
    artifact = cache.artifact(name, check_sources=False)
    state = artifact.stale()
    if state is None or (artifact.entry or {}).get("stand_in"):
        return None
    return state[1]


def reconciler_indexes(cfgs):
    """``(source, "name"|"id", index, artifact)`` for every index the
    configured reconcilers would open: the sources' with a `LazyIndexes`
    reconciler (external and results), each index that has an artifact
    record. Read from the configuration, nothing instantiated."""
    for group in (cfgs.external, cfgs.results):
        for source, cfg in group.items():
            r = cfg.get("reconciler")
            cls = type(r) if r is not None else None
            if cls is None and cfg.get("reconcilerClass"):
                cls, _err = resolve_object(cfg["reconcilerClass"], roots_of(cfgs))
            if not isinstance(cls, type) or not issubclass(cls, LazyIndexes):
                continue
            for which, index in INDEX_KINDS:
                name = Index.of(index).artifact_name(source)
                if name in cfgs.artifacts:
                    yield source, which, index, name


def unusable_indexes(cfgs):
    """``[(source, "name"|"id", artifact, why)]``: the indexes the
    configured reconcilers would open (`reconciler_indexes`) that are
    missing or out of date (`index_unusable`). Read from the configuration
    and the artifacts' manifest, nothing instantiated, so the driver can
    say so before any worker starts -- a reconciler raises on the first
    record that needs a missing index (see LazyIndexes)."""
    out = []
    cache = cfgs.artifacts_cache
    for source, which, _index, name in reconciler_indexes(cfgs):
        why = index_unusable(cache, name)
        if why:
            out.append((source, which, name, why))
    return out


def skip_unusable_indexes(reconcilers, cfgs):
    """Treat each index of `reconcilers` that is missing or out of date
    (`index_unusable`) as not configured (None): that reconciler then
    declines that kind of match, as one without the index always has. Only
    for a run told to (``lux reconcile --skip-missing-indexes``); otherwise
    the driver refuses before any worker starts. Returns ``[(source,
    which, artifact)]`` skipped."""
    skipped = []
    cache = cfgs.artifacts_cache
    for r in reconcilers:
        if not isinstance(r, LazyIndexes):
            continue
        r._ensure_index_state()
        source = (getattr(r, "config", None) or {}).get("name", "?")
        for which, index in INDEX_KINDS:
            name = Index.of(index).artifact_name(source)
            if not r._index_paths.get(which) or r._indexes.get(which) is not _UNOPENED:
                continue
            if name in cfgs.artifacts and index_unusable(cache, name):
                r._indexes[which] = None
                skipped.append((source, which, name))
    return skipped
