"""NDL (Japan) name and subject fetchers: one record's JSON. ``japansh``
is loaded from NDL's bulk file (loader.py), so its fetcher only gets a
heading added since; ``japan``, the names, is not configured."""

import re

from lux_pipeline.process.base.fetcher import Fetcher

# 8 or 9 digits (00564570, 031230426), a few with a prefix (s00946354,
# a1100012339). NDL also answers to a heading's text, which is another name
# for the record, not its identifier.
IDENTIFIER = re.compile(r"[sa]?[0-9]{8,10}")


class JapanFetcher(Fetcher):
    def validate_identifier(self, identifier):
        return IDENTIFIER.fullmatch(identifier) is not None


class JapanShFetcher(JapanFetcher):
    pass
