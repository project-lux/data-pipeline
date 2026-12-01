
# Base fetcher does the right thing so far

import logging
from lux_pipeline.process.base.fetcher import Fetcher

logger = logging.getLogger("lux_pipeline")


class JapanFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return True

class JapanShFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return True

