"""NDL (Japan) subject headings, NDLSH: the bulk RDF/XML zip
(``https://id.ndl.go.jp/auth/data/download/ndlsh-rdf.zip``, made again
daily) loaded as ``zip/ndlrdf/raw``.

Each ``skos:Concept`` becomes the JSON NDL's own web site gives for the
record (``.../auth/ndlsh/<id>.json``, what the fetcher stores), so one
mapper reads both. What the RDF does not have beside a ``broader``,
``narrower`` or ``related`` link, its label, is not there; nor is
``sameAs``, the record's URI by its text.

The zip also holds the few hundred places and corporate bodies NDL uses as
subjects. Their URIs are the name authorities' (``ndlna``), so they are not
this source's records: counted and left out.
"""

import logging

from lux_pipeline.process.base.loader import Loader
from lux_pipeline.process.utils import safe_xml

logger = logging.getLogger("lux_pipeline")

RDF = "{http://www.w3.org/1999/02/22-rdf-syntax-ns#}"
RDFS = "{http://www.w3.org/2000/01/rdf-schema#}"
SKOS = "{http://www.w3.org/2004/02/skos/core#}"
XL = "{http://www.w3.org/2008/05/skos-xl#}"
NDL = "{http://ndl.go.jp/dcndl/terms/}"
DCT = "{http://purl.org/dc/terms/}"
LANG = "{http://www.w3.org/XML/1998/namespace}lang"

# element -> its JSON key, a list whatever the count, as NDL's JSON has it
LINKS = {SKOS + k: k for k in ("exactMatch", "closeMatch", "relatedMatch", "broader",
                               "narrower", "related")}
LINKS[RDFS + "seeAlso"] = "seeAlso"
TEXTS = {DCT + "source": "source", SKOS + "note": "note", SKOS + "historyNote": "historyNote"}


def label_json(node):
    """A ``skosxl`` label node as NDL's JSON writes it."""
    label = {"literalForm": (node.findtext(XL + "literalForm") or "").strip()}
    said = [{"@value": t.text, "@language": t.get(LANG, "")}
            for t in node.findall(NDL + "transcription") if t.text]
    if said:
        label["transcription"] = said[0]["@value"]
        label["transcription-l"] = said
    if node.findtext(DCT + "description"):
        label["description"] = node.findtext(DCT + "description").strip()
    return label


def concept_json(concept, labels):
    """A ``skos:Concept`` element as NDL's JSON; `labels` is the file's
    label nodes by ``rdf:nodeID``."""
    data = {"uri": concept.get(RDF + "about"), "type": {"uri": SKOS[1:-1] + "Concept"}}
    for el in concept.iterchildren(tag="*"):
        uri = el.get(RDF + "resource")
        text = (el.text or "").strip()
        if el.tag in LINKS:
            # a few LCSH links are the element's text (".../sh 85095200")
            uri = uri or text
            if uri:
                data.setdefault(LINKS[el.tag], []).append({"uri": uri})
        elif el.tag in TEXTS:
            if text:
                data.setdefault(TEXTS[el.tag], []).append(text)
        elif el.tag in (XL + "prefLabel", XL + "altLabel"):
            node = labels.get(el.get(RDF + "nodeID"))
            if node is None:
                continue
            if el.tag == XL + "prefLabel":
                data["prefLabel"] = label_json(node)
            else:
                data.setdefault("altLabel", []).append(label_json(node))
        elif el.tag == SKOS + "inScheme":
            data["inScheme"] = {"uri": uri}
        elif el.tag in (DCT + "created", DCT + "modified"):
            data[el.tag[len(DCT):]] = text
        elif el.tag == RDFS + "label":
            data["label"] = text
    return data


class JapanShLoader(Loader):
    extra_containers = ("ndlrdf",)

    def _init_dsl(self):
        super()._init_dsl()
        self.step_functions["ndlrdf"] = self.iterate_ndlrdf
        self.other_concepts = 0

    def iterate_ndlrdf(self, path, comp, remaining):
        """The file's concepts in this source's namespace, as NDL's JSON.
        A file that does not parse raises, so the load fails: the redirects
        are made from what is loaded (artifacts/ndl.py), and part of the
        headings would leave the rest named as names."""
        with self.file_opener(path, comp) as fh:
            root = safe_xml.XML(fh.read())
        namespace = self.config["namespace"]
        labels = {n.get(RDF + "nodeID"): n for n in root.iterchildren(RDF + "Description")}
        for concept in root.iterchildren(SKOS + "Concept"):
            if (concept.get(RDF + "about") or "").startswith(namespace):
                yield concept_json(concept, labels)
            else:
                self.other_concepts += 1

    def extract_identifier(self, data):
        uri = data.get("uri") if isinstance(data, dict) else None
        namespace = self.config["namespace"]
        if not uri or not uri.startswith(namespace):
            return None
        return uri[len(namespace):] or None

    def process(self, overwrite=True):
        try:
            return super().process(overwrite)
        finally:
            if self.other_concepts and self.my_slice < 1:
                logger.info(f"{self.name}: left out {self.other_concepts:,} concepts outside "
                            f"{self.config['namespace']} (name authorities used as subjects)")
