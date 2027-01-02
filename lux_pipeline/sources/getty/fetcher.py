import logging
from lux_pipeline.process.base.fetcher import Fetcher
import requests
import ujson as json

logger = logging.getLogger("lux_pipeline")


class GettyFetcher(Fetcher):
    def __init__(self, config):
        Fetcher.__init__(self, config)
        # references to replaced ids are renamed at mapping time by the
        # getty_replacement_uris judgments; the isReplacedBy fallback in
        # fetch() still follows a replacement for an id it is asked for

        # ULAN's unidentified people are entity judgments now (the
        # unidentified_people_ulan artifact, id null: references unlinked,
        # the records dropped as they are mapped), not ids refused here

    def fetch(self, identifier):
        if not self.enabled:
            return None

        # Should have dealt with -agent and -place upstream!
        if not identifier.isnumeric():
            logger.warning(f"Getty fetcher got bad identifier: {identifier}")
            return None

        result = Fetcher.fetch(self, identifier)

        if not result:
            # Try and fetch original from vocab.getty.edu
            newurl = f"http://vocab.getty.edu/{self.name}/{identifier}.jsonld"

            if newurl in self.networkmap:
                return None

            try:
                logger.debug(f"Fetching {newurl}")
                resp = self.session.get(newurl)
            except Exception as e:
                self.networkmap[newurl] = 0
                logger.error(e)
                return None
            if resp.status_code == 200:
                data = json.loads(resp.text)
                if type(data) == list:
                    try:
                        newid = data[0]["http://purl.org/dc/terms/isReplacedBy"][0]["@id"]
                        newid = newid.replace(f"http://vocab.getty.edu/{self.name}/", "")
                        logger.debug(f"Got new id for {identifier}: {newid}")
                    except:
                        logger.debug("got nuttin")
                        return None
                    res = Fetcher.fetch(self, newid)
                    old = self.make_fetch_uri(identifier)
                    self.networkmap[old] = newid
                    return res
                # a 200 that is not a replacement list: nothing to map
                return None
            else:
                self.networkmap[newurl] = resp.status_code
                return None
        else:
            if did := result["data"].get("id", None):
                if "data.getty.edu" in did:
                    result["data"]["id"] = did.replace("https://data.getty.edu/vocab/", "http://vocab.getty.edu/")
            return result
