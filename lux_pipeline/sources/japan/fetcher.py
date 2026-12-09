"""NDL (Japan) name and subject fetchers. Not configured (only the out of
date docs/sample_config has japan and japansh)."""

import logging
from lux_pipeline.process.base.fetcher import Fetcher

logger = logging.getLogger("lux_pipeline")


class JapanFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return True

class JapanShFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return True

