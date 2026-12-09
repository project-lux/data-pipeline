"""Not configured."""

from lux_pipeline.process.base.fetcher import Fetcher 

class NomismaFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return True