
from lux_pipeline.process.base.fetcher import Fetcher


# URI is https://www.gbif.org/species/212
# API is https://api.gbif.org/v1/species/212


class GBIFFetcher(Fetcher):
    """A taxon from GBIF's species API, with two more requests: its
    descriptions (``description``, the first page of them, those that are
    captions to figures left out) and its species profiles (``altids``:
    the taxon's key in other checklists, with each checklist's name),
    which GbifMapper maps. Three requests per taxon."""

    def fetch(self, identifier):
        core = super().fetch(identifier)
        if core is None:
            return None
        drec = super().fetch(f"{identifier}/descriptions")
        srec = super().fetch(f"{identifier}/speciesProfiles")

        if drec and drec['data'].get('results'):
            descs = [d for d in drec['data']['results']
                     if d.get('description') and not d['description'].startswith("Figs")]
            if descs:
                core['data']['description'] = descs

        if srec and srec['data'].get('results'):
            core['data']['altids'] = list(srec['data']['results'])

        return core
