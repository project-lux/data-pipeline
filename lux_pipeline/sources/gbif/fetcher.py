
from lux_pipeline.log import event
from lux_pipeline.process.base.fetcher import Fetcher


# URI is https://www.gbif.org/species/212
# API is https://api.gbif.org/v1/species/212


class GBIFFetcher(Fetcher):
    """A taxon from GBIF's species API, with two more requests: its
    descriptions (``description``, the first page of them, those that are
    captions to figures left out) and its species profiles (``altids``,
    the first page of them: GBIF's usage key for the taxon's entry in
    another checklist, with that checklist's name), which GbifMapper maps.
    Three requests per taxon. When one of the two extra requests fails,
    the taxon is kept without that key and a ``maps`` event names the
    taxon and the call, so the gap can be counted and refetched by id
    (a failed call otherwise looks like a taxon with none)."""

    def fetch(self, identifier):
        core = super().fetch(identifier)
        if core is None:
            return None
        drec = self.fetch_extra(identifier, "descriptions")
        srec = self.fetch_extra(identifier, "speciesProfiles")

        if drec and drec['data'].get('results'):
            descs = [d for d in drec['data']['results']
                     if d.get('description') and not d['description'].startswith("Figs")]
            if descs:
                core['data']['description'] = descs

        if srec and srec['data'].get('results'):
            core['data']['altids'] = list(srec['data']['results'])

        return core

    def fetch_extra(self, identifier, call):
        """`call`'s page for the taxon, or None after a ``maps`` event when
        the request failed (an exception, a status other than 200, or an
        answer with no ``results``)."""
        rec = super().fetch(f"{identifier}/{call}")
        if rec is None or not isinstance(rec.get("data"), dict) or "results" not in rec["data"]:
            event("maps", f"gbif {identifier}: the {call} request failed; "
                  f"the taxon is kept without it", failure="gbif_extra",
                  taxon=str(identifier), call=call)
            return None
        return rec
