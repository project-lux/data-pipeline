"""Artifacts from Wikidata's SPARQL endpoint.

`SourceDifferents`: different-from pairs inside each other source, through
Wikidata. When Wikidata says two items are different (P1889, or both are
listed on one disambiguation page) and each has an identifier in the same
authority (P1667 for TGN), the two identifiers are different records of
that authority. A different-from pair keeps them apart at reconcile and
identify even when neither record reaches Wikidata, so a reconciliation
mistake is caught where it is made::

    {"name": "wikidata_source_differents", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.wikidata.SourceDifferents",
     "relation": "differentFrom",
     "files": ["differentFrom/wikidata_tgn.csv"],
     "properties": {"differentFrom/wikidata_tgn.csv": "P1667"},
     "query": "... SELECT ?from ?to WHERE { ?a wdt:{property} ?from ; wdt:P1889 ?b . ?b wdt:{property} ?to } ...",
     "endpoint": "https://query-next.wikidata.org/sparql"}

``query`` is asked once per file with ``{property}`` replaced by the file's
property; it selects the two identifiers as ``?from`` and ``?to``. Each is
made a URI as the wikidata mapper makes its equivalents
(`sources.wikidata.base.property_uri`: LC's P244 by its first letter, BnF's
``cb``, Who's On First's path), so the pairs name records exactly as the
mapper's equivalents do; the pairs store makes them canonical. The
properties are those in the wikidata source's lists (``PREF_MAP``), which
``lux config check`` keeps in step with each source's ``wikidata_property``.
"""

import re

from lux_pipeline.sources.wikidata.base import EQUIVALENT_URIS, PREF_MAP, property_uri

from .base import tsv_literal
from .pairs import SparqlPairs, relation_problems

PROPERTY = "{property}"
PROPERTY_RE = re.compile(r"^P[1-9][0-9]*$")


class SourceDifferents(SparqlPairs):
    """Different-from pairs inside each other source, through Wikidata
    (module docstring)."""

    required_keys = ("relation", "endpoint", "properties", "query")
    optional_keys = {"timeout": 600, "note": None}
    row_kind = "identifiers the property makes URIs of"

    @classmethod
    def record_problems(cls, record):
        problems = relation_problems(record)
        query = record.get("query")
        if query is not None and not (isinstance(query, str) and PROPERTY in query
                                      and "?from" in query and "?to" in query):
            problems.append(f"query should be a SPARQL query selecting ?from and ?to, with "
                            f"{PROPERTY} where each file's property goes")
        props = record.get("properties")
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        if props is None:
            return problems
        if not isinstance(props, dict) or not all(
                isinstance(p, str) and PROPERTY_RE.match(p) for p in props.values()):
            return problems + ["properties should be {file: Wikidata property, P...}"]
        missing = [f for f in files if f not in props]
        if missing:
            problems.append(f"properties has none for {', '.join(missing)}")
        extra = sorted(set(props) - set(files))
        if extra:
            problems.append(f"properties names {', '.join(extra)}, not one of its files")
        for rel, p in props.items():
            if p not in PREF_MAP:
                problems.append(f"properties: {p} ({rel}) is not in the wikidata source's "
                                f"PREF_MAP (lux_pipeline/sources/wikidata/base.py)")
            elif p not in EQUIVALENT_URIS and property_uri(p, "n1") is None:
                problems.append(f"properties: {p} ({rel}) has no URI form in "
                                f"lux_pipeline/sources/wikidata/base.py (EQUIVALENT_URIS)")
        bad = [f for f in files if not f.endswith(".csv")]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a .csv; SourceDifferents writes "
                            f"CSVs of pairs")
        return problems

    def query_for(self, rel):
        return self.config["query"].replace(PROPERTY, self.config["properties"][rel])

    def value_for(self, rel):
        prop = self.config["properties"][rel]

        def value(cell):
            return property_uri(prop, tsv_literal(cell))
        return value
