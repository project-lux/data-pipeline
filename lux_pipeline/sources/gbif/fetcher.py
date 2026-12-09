
from lux_pipeline.process.base.fetcher import Fetcher 

# URI is https://www.gbif.org/species/212
# API is https://api.gbif.org/v1/species/212

class GBIFFetcher(Fetcher):
	def fetch(self, identifier):
		core = super().fetch(identifier)
		if core is None:
			return None
		drec = super().fetch(f"{identifier}/descriptions")
		srec = super().fetch(f"{identifier}/speciesProfiles")

		if drec:
			if drec['data'].get('results'):
				desc = {"description":[]}
				for d in drec['data']['results']:
					if d['description'].startswith("Figs"):
						continue
					desc['description'].append(d)

				core['data'].update(desc)

		if srec:
			if srec['data'].get('results'):
				altids = {"altids":[]}
				for a in srec['data']['results']:
					altids['altids'].append(a)
				
				core['data'].update(altids)

		return core
