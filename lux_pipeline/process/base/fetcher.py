import logging
import ujson as json

from lux_pipeline.process.base.component import Component
from lux_pipeline.process.network.http import HttpClient

logger = logging.getLogger("lux_pipeline")

class Fetcher(Component):
    """Fetches one record of a source from its ``fetch`` URL, through
    `client` (an `HttpClient` with a session: the source's
    ``fetch_headers`` and `user_agent`, None for the pipeline's own). A
    request without a timeout of its own (the fallbacks of some sources)
    has the client's."""

    user_agent = None

    def __init__(self, config):
        super().__init__(config)
        self.name = config['name']
        self.fetch_uri = config['fetch']
        self.headers = config.get('fetch_headers', {'Accept-Encoding': 'gzip,deflate'})
        self.allow_redirects = True
        self.networkmap = {}
        self.timeout = 5
        self.refetch = False
        self.enabled = config['all_configs'].allow_network
        self.use_networkmap = False
        self.client = HttpClient(session=True, headers=self.headers, user_agent=self.user_agent)

    @property
    def session(self):
        """The client's `requests.Session`; a harvester gives its own, so
        that a feed and its records share connections."""
        return self.client.session

    @session.setter
    def session(self, session):
        self.client.session = session

    def post_process(self, data, identifier):
        return data

    def validate_identifier(self, identifier):
        return True

    def make_fetch_uri(self, identifier):
        if '#' in identifier:
            identifier = identifier.split('#', 1)[0]
        identifier = identifier.strip().replace(" ", '')
        if self.validate_identifier(identifier):
            return self.fetch_uri.format(identifier=identifier)
        else:
            return None

    def fetch(self, identifier):
        # fetch 
        if not self.enabled:
            logger.warning(f"Called fetch for {self.name}:{identifier} but network is disabled")
            return None

        url = self.make_fetch_uri(identifier)
        if not url:
            logger.error(f"Invalid identifier for {self.name}: {identifier}")
            return None

        if self.use_networkmap and url in self.networkmap:
            resp = self.networkmap[url]
            if resp in ['0', '000'] or (len(resp) == 3 and resp.isnumeric() and int(resp) > 399):
                logger.warning(f"Networkmap has {resp} but requesting anyway")
            elif len(resp) > 3:
                # a previous redirect
                # XXX FIXME: Don't refollow? Do refollow? configurable?
                # Some redirects come from other data sources rather than the network
                # so can't just refollow everything. Default to respecting networkmap
                url = self.make_fetch_uri(resp)

        try:
            resp = self.client.get(url, allow_redirects=self.allow_redirects, timeout=self.timeout)
        except:
            # Failed to open network, resolve DNS, or similar
            logger.error(f"Failed to get response from {url}")
            if self.use_networkmap:
                self.networkmap[url] = 0
            return None
        if resp.status_code == 200:
            # Got a response
            ct = resp.headers.get('content-type', '')
            if 'json' in ct:
                # good to store
                try:
                    data = json.loads(resp.text)
                except:
                    data = {"value": resp.text, "ct": ct, "error": "json parse failed"}
            else:
                # Might still be json
                content = resp.text    
                data = {"value": resp.text, "ct": ct}
            data = self.post_process(data, identifier)
        else:
            # URL returned fail status
            logger.error(f"Got failure {resp.status_code} from {url}")
            if self.use_networkmap:
                self.networkmap[url] = resp.status_code
            return None

        # return a real record structure
        return {'data': data, 'source': self.name, 'identifier': identifier}
