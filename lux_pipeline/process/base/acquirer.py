import logging
import os
import traceback

from lux_pipeline import events
from lux_pipeline.process.utils import timing

logger = logging.getLogger("lux_pipeline")


class Acquirer(object):
    def __init__(self, config):
        self.config = config
        self.configs = config["all_configs"]
        self.datacache = config["datacache"]
        self.recordcache = config["recordcache"]
        self.mapper = config["mapper"]
        # None for a source with no fetch template ("fetch" null or left
        # out): it only has the records it holds
        self.fetcher = config.get("fetcher")
        self.debug = config.get("debug", 0)
        self.name = config["name"]
        self.validate = config.get("validate_on_acquire", False)
        self.raise_on_error = config.get("raise_on_validation_error", False)
        self.validator = config["all_configs"].validator
        self.ignore_sources = config.get("ignore_sources_for_records", [])

    def __getitem__(self, identifier):
        # allow rec = acquirer['ident'] code pattern
        # allow acquirer[ident##quaType] to set rectype
        params = self.configs.split_qua(identifier)
        return self.acquire(*params)

    def returns_multiple(self, record=None):
        return self.mapper.returns_multiple(record)

    def do_fetch(self, identifier, store=True, refetch=False, data=None):
        rec = None
        if not refetch:
            # A caller streaming the datacache already holds the row -- see
            # reconcile_slice (process/phases/reconcile.py), which iterates
            # records rather than keys -- so
            # take it instead of SELECTing the same row back a second time.
            # Only the cached path can be supplied this way: refetch means
            # "go to the network", which no caller can hand us.
            rec = data if data is not None else self.datacache[identifier]
            if rec is not None:
                return rec

        # Don't have it, and config says to ignore
        # XXX Shouldn't this just be "enabled" per source?
        if self.name in self.ignore_sources:
            if self.debug:
                logger.debug(f"Skipping {self.name}/{identifier} in acquire due to ignore_sources")
            return None

        if self.fetcher is not None and self.fetcher.enabled:
            rec = self.fetcher.fetch(identifier)
            if rec is None:
                if self.debug:
                    logger.debug(f"Got no record fetching {self.name}/{identifier}; skipping")
                return None
            if "identifier" in rec and rec["identifier"] != identifier:
                # Might have been redirected
                identifier = rec["identifier"]
            if store:
                self.datacache[identifier] = rec
        else:
            # don't have it, can't fetch it...
            if self.debug:
                logger.debug(f"Fetcher for {self.name}/{identifier} disabled; skipping")
            return None
        return rec

    def do_post_map(self, rec, rectype, store):
        identifier = rec["identifier"]
        rec3 = self.mapper.post_mapping(rec, rectype)
        if rec3:
            if self.validate:
                errs = self.validator.validate(rec3)
                if errs:
                    # err... now what? One event naming the record and every error
                    found = [{"path": "/" + "/".join(str(x) for x in error.absolute_path),
                              "message": error.message} for error in errs]
                    events.event("maps", f"{identifier} in {self.name} fails the schema: "
                                 + "; ".join(f"{f['path']} --> {f['message']}" for f in found[:5])
                                 + (f" (and {len(found) - 5} more)" if len(found) > 5 else ""),
                                 level=logging.ERROR, failure="invalid", errors=found[:50],
                                 error_count=len(found),
                                 outcome="raised" if self.raise_on_error else "record dropped")
                    if self.raise_on_error:
                        raise ValueError(errs)
                    else:
                        return None
            if store:
                if self.config["type"] == "external":
                    # the class post_mapping left it with: an entity judgment
                    # may have retyped it (a Place that is a concept)
                    final = rec3["data"].get("type") if isinstance(rec3.get("data"), dict) else None
                    if final in (getattr(self.configs, "ok_record_types", None) or {}):
                        rectype = final
                    try:
                        qrecid = self.configs.make_qua(rec3["identifier"], rectype)
                    except:
                        logger.error(f"{rec3['identifier']} in {self.config['name']} has no type?? {rec3['data']}")
                        raise
                    rec3["identifier"] = qrecid
                    self.recordcache[qrecid] = rec3
                else:
                    self.recordcache[identifier] = rec3
        else:
            if self.debug:
                logger.debug(f"Post Mapping killed {rectype} record {self.name}/{identifier}")
        return rec3

    def acquire_all(self, identifier, store=True, data=None):
        if not self.mapper.returns_multiple():
            return None
        # dataonly, so what comes back is the datacache row -- the same thing
        # `data` is when a caller supplies one
        data = self.acquire(identifier, None, True, False, False, data=data)
        recs = self.mapper.transform_all(data)
        result = []
        for rec in recs:
            result.append(self.do_post_map(rec, rec["data"]["type"], store))
        return result

    # the events mapping it reports (a date no parser reads) name the record
    @events.about_record(lambda self, identifier, *a, **kw: (self.name, identifier))
    def acquire(self, identifier, rectype=None, dataonly=False, store=True, reference=False, refetch=False,
                data=None, cached=True):
        # Given an identifier, ensure that datacache and recordcache are populated
        # Return resulting record
        # cached=False maps the record without looking in the recordcache
        # first: reconcile's main loop after its sources' recordcaches were
        # cleared, where the lookup can only miss (`lux reconcile --fresh`).

        # validate identifier
        if self.fetcher and not self.fetcher.validate_identifier(identifier):
            if self.debug:
                logger.debug(f"{identifier} is not a valid identifier for {self.name}")
            return None

        # Return already built record
        if cached and not dataonly and not reference and not refetch:
            # Both forms of the identifier in one query: this was two SELECTs,
            # and on the cold path both of them miss. The bare identifier
            # still wins when both are present.
            keys = [identifier]
            if rectype is not None and self.config["type"] == "external":
                qrecid = self.configs.make_qua(identifier, rectype)
                if qrecid != identifier:
                    keys.append(qrecid)
            with timing.stage("acquire.cache_hit"):
                if len(keys) == 1:
                    rec = self.recordcache[identifier]
                    if rec is not None:
                        return rec
                else:
                    found = self.recordcache.get_multi(keys)
                    for k in keys:
                        rec = found.get(k)
                        if rec is not None:
                            return rec

        with timing.stage("acquire.fetch"):
            rec = self.do_fetch(identifier, store, refetch, data=data)
        if dataonly or rec is None:
            return rec

        identifier = rec["identifier"]  # might have mutated during fetch
        if rectype is None and "type" in rec["data"]:
            if type(rec["data"]["type"]) == list:
                rec["data"]["type"].remove("Type")  # Prefer Language/Material to Type
                rec["data"]["type"] = rec["data"]["type"][0]  # and pick the first, right or wrong
            if type(rec["data"]["type"]) == dict:
                logger.debug(rec["identifier"])
                logger.debug(rec["data"]["type"])
                return None

            if rec["data"]["type"] in self.configs.ok_record_types:
                rectype = rec["data"]["type"]

        try:
            with timing.stage("acquire.map"):
                rec2 = self.mapper.transform(rec, rectype, reference=reference)
        except Exception as e:
            # The message alone doesn't say where it came from -- "'xml'" or
            # "not enough values to unpack" could be anywhere in a mapper and
            # its whole dependency tree, so working one out meant reading the
            # mapper looking for candidates. The innermost frame is one short
            # field and answers it outright.
            tb = traceback.extract_tb(e.__traceback__)
            where = f" [{os.path.basename(tb[-1].filename)}:{tb[-1].lineno}]" if tb else ""
            events.event("maps", f"Failed to map record {identifier} for {self.name}: {e}{where}",
                         level=logging.ERROR, failure="exception", error=f"{type(e).__name__}: {e}",
                         at=where.strip(" []") or None, rectype=rectype, outcome="record dropped")
            return None

        if rec2 is None:
            if self.debug:
                logger.debug(f"Cannot map {self.name}/{identifier} into Linked Art (as {rectype})")
            return None
        rec2["identifier"] = identifier

        if reference:
            return rec2

        # writes the mapped record back to the recordcache when store is set
        with timing.stage("acquire.post_map"):
            rec3 = self.do_post_map(rec2, rec2["data"]["type"], store=store)
        return rec3
