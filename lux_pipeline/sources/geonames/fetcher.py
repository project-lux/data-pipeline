from lux_pipeline.process.base.fetcher import Fetcher

# Store the raw RDF/XML as a value inside the JSON blob
# Then mapper can sort it out
class GnFetcher(Fetcher):
    
    def post_process(self, data, identifier):
        if 'Please throttle your requests' in str(data):
            # stop fetching for the rest of this process: the base Fetcher
            # reads `enabled` (setting `allow_network` here did nothing)
            self.enabled = False
            return None
        return data