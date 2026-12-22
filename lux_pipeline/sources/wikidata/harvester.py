"""Keep the Wikidata items the pipeline uses up to date between dumps.

Wikidata has no change feed that reaches back past 30 days, and 250,000 of
its items change every day, nearly all of them ones LUX has no use for. So
`WikidataProtocol` starts from the other end: the items the last build used
(the source's recordcache holds a record for each), and asks Wikidata's
query service when each was last changed. One changed since the datacache's
copy is fetched from Wikidata's API.

A datacache row's ``record_time`` is when its item was last changed, by
Wikidata's own clock: the loader takes it from the dump, the harvest from
the API. Each item is compared with its own, so there is no time of the last
harvest to keep, a harvest that is stopped goes on where it was, and an item
a build has only just begun to use is brought up to date too.

What it does not do: an item no build has used waits for the next dump, and
so does the ``reconcile_id`` index, which is made from the dump's rows.
"""

import datetime
import logging
import os

from lux_pipeline.artifacts.base import sparql_rows, tsv_iri, tsv_literal
from lux_pipeline.process.base.harvester import ASHarvester, HarvestProtocol
from lux_pipeline.process.phases.export import used_identifiers
from lux_pipeline.process.utils.batches import in_batches

from .base import SPARQL_ENDPOINT

logger = logging.getLogger("lux_pipeline")


def utc(text):
    """The naive UTC datetime of an ISO 8601 time."""
    when = datetime.datetime.fromisoformat(text)
    if when.tzinfo is not None:
        when = when.astimezone(datetime.timezone.utc).replace(tzinfo=None)
    return when


class WikidataProtocol(HarvestProtocol):
    """The used items that have changed (module docstring)."""

    # items asked about in one query: the service refuses 64 KB
    BATCH = 2500
    # a dump takes days to make and is loaded some time after: how much
    # older than its loading a row may be when that is all it says
    DUMP_AGE = datetime.timedelta(days=30)

    def __init__(self, config):
        super().__init__(config)
        # what rows without Wikidata's own time are as of (``--until``)
        self.as_of = None

    def used(self):
        """The Q ids the last build used, in number order."""
        found = used_identifiers(self.config["all_configs"], self.config["recordcache"])
        return sorted((q for q in found if self.fetcher.validate_identifier(q)),
                      key=lambda q: int(q[1:]))

    def modified(self, identifiers):
        """``{identifier: when it was last changed}``; one Wikidata no
        longer has is left out."""
        query = ("PREFIX schema: <http://schema.org/> PREFIX wd: <http://www.wikidata.org/entity/> "
                 "SELECT ?item ?modified WHERE { VALUES ?item { "
                 + " ".join(f"wd:{q}" for q in identifiers)
                 + " } ?item schema:dateModified ?modified }")
        path = os.path.join(self.config["all_configs"].temp_dir, f"modified_{self.prefix}.tsv")
        out = {}
        for item, when in sparql_rows(SPARQL_ENDPOINT, query, path, ("item", "modified")):
            uri = tsv_iri(item)
            when = tsv_literal(when) or when
            if uri and when:
                out[uri.rsplit("/", 1)[-1]] = utc(when)
        return out

    def held(self, identifiers):
        """``{identifier: when the datacache's copy is as of}``."""
        out = {}
        for ident, when in self.datacache.metadata_multi(identifiers, "record_time").items():
            # Wikidata's times are whole seconds; the clock's, which a row
            # loaded without one has, are not
            if when is not None and when.microsecond:
                when = self.as_of or when - self.DUMP_AGE
            out[ident] = when or datetime.datetime.min
        return out

    def crawl(self, last_harvest=None, refsonly=False):
        """As every protocol's, but always with the records (`refsonly`):
        that an item was deleted or merged is learnt by fetching it."""
        self.prepare(last_harvest)
        used = self.used()
        if not used:
            logger.warning(f"{self.prefix}: no build has used an item yet (the recordcache is "
                           f"empty), so there is nothing to harvest")
            return
        logger.info(f"{self.prefix}: asking which of the {len(used):,} items used have changed")
        self.progress(total=len(used), description=f"{self.prefix}/used")
        changed = 0
        for batch in in_batches(used, self.BATCH):
            held, modified = self.held(batch), self.modified(batch)
            wanted = [q for q in batch
                      if q not in held or q not in modified or modified[q] > held[q]]
            changed += len(wanted)
            yield from self.changes(wanted, held)
            self.progress(advance=len(batch))
        logger.info(f"{self.prefix}: {changed:,} of {len(used):,} items fetched")

    def changes(self, identifiers, held):
        """The changes to make for `identifiers`, fetched."""
        for ident, record, when in self.fetcher.fetch_many(identifiers):
            if record is not None and record["identifier"] == ident:
                if ident not in held or utc(when) > held[ident]:
                    yield self.update(record, when)
                continue
            if ident in held:
                # deleted, or merged: as in the next dump, where it is not
                now = datetime.datetime.now(datetime.timezone.utc)
                yield "delete", ident, None, now.strftime("%Y-%m-%dT%H:%M:%S")
            if record is not None:
                # merged, into an item that is now used in its place
                into = record["identifier"]
                there = self.held([into])
                if into not in there or utc(when) > there[into]:
                    yield self.update(record, when)

    @staticmethod
    def update(record, when):
        # a time without its Z is stored as it is by every cache
        return "update", record["identifier"], record, utc(when).isoformat()


class WikidataHarvester(ASHarvester):
    """`ASHarvester` over `WikidataProtocol`.

    The protocol fetches as fast as Wikidata allows one client, so a source
    is one worker's: in a two-phase harvest there is nothing to list first,
    and the first worker of phase 2 does it all."""

    protocol_class = WikidataProtocol
    own_feed = True

    def prepare(self, *args, **kw):
        super().prepare(*args, **kw)
        self.protocol.as_of = utc(self.until) if self.until else None
        return self

    def get_record_list(self, until=None):
        logger.info(f"{self.name}: nothing to list; harvested whole in phase 2")
        return {}, {}

    def harvest_from_list(self, my_slice=None, max_slice=None):
        return 0 if my_slice else self.process()
