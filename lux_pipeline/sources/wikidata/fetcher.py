
import logging
import re
from collections import deque
from concurrent.futures import ThreadPoolExecutor

from lux_pipeline.process.base.fetcher import Fetcher
from lux_pipeline.process.utils.batches import in_batches

from lux_pipeline.process.network.wikidata import WikidataApi

logger = logging.getLogger("lux_pipeline")

class WdFetcher(Fetcher):

    # the client of Wikidata's API, made when first asked for
    api = None

    @staticmethod
    def canonical_identifier(identifier):
        """``q123``, as some records write it, is item Q123: the fetcher,
        its validation and the mapper's ``fix_identifier`` all take it so."""
        return identifier.upper() if re.fullmatch("q[0-9]+", identifier) else identifier

    def validate_identifier(self, identifier):
        identifier = self.canonical_identifier(identifier)
        if not identifier.startswith('Q') or not len(identifier) >= 2 or not identifier[1:].isdigit():
            return False
        return True

    def make_fetch_uri(self, identifier):
        return Fetcher.make_fetch_uri(self, self.canonical_identifier(identifier))

    def fetch(self, identifier):
        # the record is the item's, kept under Q123 (as for a redirect)
        return Fetcher.fetch(self, self.canonical_identifier(identifier))

    def fetch_many(self, identifiers):
        """Yield ``(identifier, record, modified)`` for each of `identifiers`,
        asked of Wikidata's API a batch at a time: the record as `fetch`
        returns it and when the item was last changed, both None for one
        that was deleted. A merged one's record is that of the item it was
        merged into, and says so (its ``identifier``). One that cannot be
        read is logged and left out."""
        if not self.enabled:
            logger.warning(f"Called fetch_many for {self.name} but network is disabled")
            return
        if self.api is None:
            self.api = WikidataApi()
        api = self.api
        batches = deque(in_batches(identifiers, api.BATCH))
        with ThreadPoolExecutor(api.PARALLEL) as pool:
            # no more asked for than are being read: an answer is megabytes
            asked = deque()
            while batches or asked:
                while batches and len(asked) < api.PARALLEL:
                    asked.append(pool.submit(api.entities, batches.popleft()))
                for ident, entity in asked.popleft().result().items():
                    if entity is None:
                        yield ident, None, None
                        continue
                    try:
                        data, modified = self.post_process(entity, ident), entity["modified"]
                    except Exception as e:
                        logger.error(f"{self.name}: could not read {ident}: "
                                     f"{type(e).__name__}: {e}")
                        continue
                    yield ident, {"data": data, "source": self.name,
                                  "identifier": data["id"]}, modified

    def post_process(self, js, identifier):
        new = {}
        if 'entities' in js:
            js = js['entities']
            js = js[list(js.keys())[0]]

        new['id'] = js['id']

        lbls = {}
        for (k,v) in js['labels'].items():
            lbls[k] = v['value']
        descs = {}
        for (k,v) in js['descriptions'].items():
            descs[k] = v['value']   
        altLbls = {}
        for (k,v) in js['aliases'].items():
            altLbls[k] = [z['value'] for z in v]
        new['prefLabel'] = lbls
        new['altLabel'] = altLbls
        new['description'] = descs

        # Include enwiki sitelink
        if 'sitelinks' in js and 'enwiki' in js['sitelinks']:
            new['sitelinks'] = {'enwiki': js['sitelinks']['enwiki']}

        for (prop, vals) in js['claims'].items():
            newvals = []
            for val in vals:
                if val['mainsnak']['snaktype'] in ["somevalue", 'novalue']:
                    continue
                if val['rank'] == 'deprecated':
                    continue
                if 'qualifiers' in val and 'P2241' in val['qualifiers']:
                    # deprecated reason, but not deprecated rank
                    continue
                if prop in ['P131','P17','P2283','P276']:
                    # Don't include historical part_ofs or Activity took_place_at
                    if 'qualifiers' in val and 'P582' in val['qualifiers']:
                        continue

                dv = val['mainsnak']['datavalue']
                dvt = dv['type']
                if dvt == "wikibase-entityid":
                    dvv = dv['value']['id']
                elif dvt in ["external-id", 'string']:
                    dvv = dv['value']
                elif dvt == "time":
                    dvv = {'time': dv['value']['time'], 'precision': dv['value']['precision']}
                elif dvt in ["commonsMedia", 'url']:
                    dvv = dv['value']['value']
                elif dvt == "monolingualtext":
                    t = dv['value']['text']
                    lang = dv['value']['language']
                    dvv = {lang:t}
                elif dvt == "quantity":
                    t = dv['value']['amount']
                    unit = dv['value']['unit']
                    dvv = [t, unit]
                elif dvt == "globecoordinate":              
                    dvv = {'lat':dv['value']['latitude'], 'long':dv['value']['longitude'], 'alt':dv['value']['altitude']}
                else:
                    logger.debug(f"{js['id']} has {prop} with unknown datatype {dvt}: {dv}")
                    continue
                newvals.append(dvv)
            new[prop] = newvals

        return new
