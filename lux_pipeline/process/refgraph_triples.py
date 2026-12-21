"""The reference graph of a merged record as N-Triples: `refgraph_triples`.

``lux export --type refs`` writes these for every merged record. They are
the working data for incremental updates: a QLever index of them alone (no
labels, no text) answers which merged records are still reachable from an
internal record once a source record is deleted. For a merged record
``<y>`` (its ``id``, the YUID URI), in this order:

* ``<y> <L recordType> "Person" .``: the record's ``type`` as a plain
  literal;
* ``<y> <L refs> <y2> .``: each merged record it references, every ``id``
  below the top level under the internal URI (``internal_uri``,
  ``https://lux.collections.yale.edu/data/``), not inside ``equivalent``,
  ``access_point`` or ``conforms_to`` (the reference manager's
  ``SKIP_PROPS``), not itself, each once;
* ``<y> <L member> <uri> .``: each ``id`` of its top-level ``equivalent``
  list, the cluster's source URIs, each once;
* ``<y> <L internal> "true"^^xsd:boolean .`` when a member is in an
  internal source's ``namespace``; nothing when none is.

``L`` is ``https://lux.collections.yale.edu/ns/``. Every IRI goes through
the QLever mapper's `clean_iri`; one that cannot be made a usable IRI is
left out and counted. Pure: no configuration, no database.
"""

import logging

from lux_pipeline.process.reference_manager import SKIP_PROPS
from lux_pipeline.sources.lux.qlever.mapper2 import clean_iri

logger = logging.getLogger("lux_pipeline")

REFGRAPH_NS = "https://lux.collections.yale.edu/ns/"
RECORD_TYPE = f"<{REFGRAPH_NS}recordType>"
REFS = f"<{REFGRAPH_NS}refs>"
MEMBER = f"<{REFGRAPH_NS}member>"
INTERNAL = f"<{REFGRAPH_NS}internal>"
TRUE = '"true"^^<http://www.w3.org/2001/XMLSchema#boolean>'

# The merged records' namespace when the configuration names none
# (``internal_uri``)
LUX_DATA = "https://lux.collections.yale.edu/data/"

_LITERAL_ESCAPES = str.maketrans({"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r"})


def literal(value):
    """`value` as an N-Triples plain literal, escaped."""
    return '"' + str(value).translate(_LITERAL_ESCAPES) + '"'


def referenced(node, prefix, found):
    """Add to `found` (a dict, for its order) every ``id`` under `prefix`
    below `node`'s top level, not descending into `SKIP_PROPS`."""
    for k, v in node.items():
        if k in SKIP_PROPS:
            continue
        if type(v) is list:
            for vi in v:
                if type(vi) is dict:
                    _visit(vi, prefix, found)
        elif type(v) is dict:
            _visit(v, prefix, found)


def _visit(node, prefix, found):
    ident = node.get("id")
    if type(ident) is str and ident.startswith(prefix):
        found[ident] = None
    referenced(node, prefix, found)


def refgraph_triples(data, internal_namespaces=(), data_prefix=LUX_DATA):
    """``(lines, skipped)``: the reference graph triples of merged record
    `data` (see the module's docstring), and how many IRIs were left out
    as unusable. `internal_namespaces` are the internal sources'
    namespaces; `data_prefix` the merged records' (``internal_uri``). A
    record whose own ``id`` is not a usable IRI gives no lines."""
    skipped = 0
    internal_namespaces = tuple(internal_namespaces)
    me = clean_iri(data.get("id"))
    if me is None:
        logger.debug(f"refs: {data.get('id')!r} is not a usable IRI; record left out")
        return [], 1
    subj = f"<{me}>"
    lines = []
    rectype = data.get("type")
    if type(rectype) is str and rectype:
        lines.append(f"{subj} {RECORD_TYPE} {literal(rectype)} .")

    found = {}
    referenced(data, data_prefix, found)
    found.pop(data.get("id"), None)
    written = {me}
    for uri in found:
        iri = clean_iri(uri)
        if iri is None:
            skipped += 1
        elif iri not in written:
            written.add(iri)
            lines.append(f"{subj} {REFS} <{iri}> .")

    members = {}
    for eq in data.get("equivalent") or ():
        if type(eq) is dict and type(eq.get("id")) is str:
            members[eq["id"]] = None
    internal = False
    written = set()
    for uri in members:
        if internal_namespaces and uri.startswith(internal_namespaces):
            internal = True
        iri = clean_iri(uri)
        if iri is None:
            skipped += 1
            continue
        if iri not in written:
            written.add(iri)
            lines.append(f"{subj} {MEMBER} <{iri}> .")
    if internal:
        lines.append(f"{subj} {INTERNAL} {TRUE} .")

    if skipped:
        logger.debug(f"refs: {me}: {skipped} IRI(s) not usable, left out")
    return lines, skipped
