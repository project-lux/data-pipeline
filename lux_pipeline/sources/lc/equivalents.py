"""The external URIs an LC (LCNAF / LCSH) record is the same as.

One function for the mapper (the record's `equivalent`s) and the index
loader (LC's inverse-equivalents index), which kept a copy each: both feed
identity, so they must agree.

* ``madsrdf:identifiesRWO`` and ``madsrdf:hasExactExternalAuthority`` (plus
  whatever the caller adds to the exact list: the mapper's earlier and
  later established forms) are the same thing, less dbpedia, BBC,
  MusicBrainz and LC's own ``rwo`` URIs, and a second VIAF.
* ``madsrdf:hasCloseExternalAuthority`` is SKOS closeMatch: not the same
  thing, and not transitive, so never an equivalent -- the reconciler
  follows equivalents from record to record, and closeMatch taken as
  sameAs chains distinct entities into one cluster (build 2026-12-07's
  reconcile crawl came from bnf/dnb closeMatch pairs). The one exception
  is Wikidata, which LC mostly links as close: a single Wikidata close
  match is kept when the record has no Wikidata URI among its exact
  matches. Two or more Wikidata close matches are different items, and
  none is kept.
"""


def _uris(values):
    if not isinstance(values, list):
        values = [values]
    return [v if isinstance(v, str) else v["@id"] for v in values]


def external_equivalents(identifies, exact, close):
    """The URIs, in order, from the record's ``identifiesRWO``, exact and
    close external authority values (each a list, a dict with ``@id``, a
    string, or empty)."""
    eqs = []
    sawviaf = False
    for uri in _uris(identifies or []):
        # drop dbpedia, bbc, musicbrainz
        if "dbpedia.org" in uri or "bbc.co.uk" in uri or "musicbrainz.org" in uri:
            continue
        elif "/tgn/" in uri and "-place" in uri:
            uri = uri.replace("-place", "")
        elif "viaf.org/viaf" in uri:
            sawviaf = True
        elif "loc.gov/rwo" in uri:
            # handled separately
            continue
        eqs.append(uri)
    for uri in _uris(exact or []):
        if uri in eqs:
            continue
        elif "viaf.org/viaf/" in uri and sawviaf:
            continue
        eqs.append(uri)

    if not any("wikidata" in uri for uri in eqs):
        wikidata = []
        for uri in _uris(close or []):
            if "wikidata" in uri and uri not in wikidata:
                wikidata.append(uri)
        if len(wikidata) == 1:
            eqs.append(wikidata[0])
    return eqs
