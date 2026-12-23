"""NDL (Japan) authorities. Each record is stored as the JSON NDL's own
web site gives for it (``https://id.ndl.go.jp/auth/<ndlsh|ndlna>/<id>.json``,
what the fetcher stores), so one mapper reads both.

**The subject headings**, NDLSH (``japansh``, `JapanShLoader`): the bulk
RDF/XML zip (``https://id.ndl.go.jp/auth/data/download/ndlsh-rdf.zip``, made
again daily) loaded as ``zip/ndlrdf/raw``. What the RDF does not have beside a ``broader``,
``narrower`` or ``related`` link, its label, is not there; nor is
``sameAs``, the record's URI by its text.

The zip also holds the few hundred places and corporate bodies NDL uses as
subjects. Their URIs are the name authorities' (``ndlna``), so they are not
this source's records: counted and left out.

**The names** (``japan``, `JapanLoader`): people, families, bodies, places
and works, as JAPAN/MARC (A), MARC 21 in a zip, loaded as ``zip/marc/raw``.
NDL sends the whole file when asked for it, and has no download of it;
`NameRecord` is one record.
"""

import logging
import re

from lux_pipeline.process.base.loader import Loader, Pointer
from lux_pipeline.process.utils import marc, safe_xml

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


class NdlLoader(Loader):
    """What the two have in common: the identifier is the ``uri``'s."""

    def extract_identifier(self, data):
        uri = data.get("uri") if isinstance(data, dict) else None
        namespace = self.config["namespace"]
        if not uri or not uri.startswith(namespace):
            return None
        return uri[len(namespace):] or None


class JapanShLoader(NdlLoader):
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

    def process(self, overwrite=True):
        try:
            return super().process(overwrite)
        finally:
            if self.other_concepts and self.my_slice < 1:
                logger.info(f"{self.name}: left out {self.other_concepts:,} concepts outside "
                            f"{self.config['namespace']} (name authorities used as subjects)")


SCHEME = "http://id.ndl.go.jp/auth#"
ENTITY = "http://id.ndl.go.jp/auth/entity/"
LC = "http://id.loc.gov/authorities/"
FOAF = "http://xmlns.com/foaf/0.1/"
FAMILY = "http://RDVocab.info/uri/schema/FRBRentitiesRDA/Family"

# an LC control number, less its spaces: a name's or a subject's
LCCN = re.compile(r"(n[a-z]?|sh)([0-9]{8}|[0-9]{10})")
# $2 of an 024 -> the URI of its $a; the other kinds NDL gives are of
# Japanese services nothing here reads
IDENTIFIERS = {"isni": "https://isni.org/isni/", "orcid": "https://orcid.org/"}
# a 500's $i, what its record is to this one, -> its JSON key; any other
# word for a name (a poet's, a sumo wrestler's, ...) is ``anotherName``
OTHER_NAMES = {"本名": "realName", "筆名": "pseudonym", "号": "artName"}
# a 500's $i that names someone else -> its key in ``primaryTopic``
FAMILY_LINKS = {"家族": "P50233", "家族構成員": "P50056"}
# $w of a 4XX or 5XX: the earlier or later form of the name
RENAMED = {"a": "previousName", "b": "laterName"}
VARIANTS = {"a": "旧称", "b": "新称", "d": "略称"}
SPECIALTY = "専攻: "
# more than one span of a body's dates: said, but not as its dates
SPANS = re.compile(r"[0-9?, -]+")
# a date, a span of them or half of one: "1743-", "1663?-1728", "18??-",
# "-907", "157-87B. C."; one in words (江戸時代後期, 17世紀) is only in the name
DATES = re.compile(r"([0-9]{1,4}\??|[0-9]{2}\?\?)?-([0-9]{1,4}\??|[0-9]{2}\?\?)?(?: *(B\. ?C\.))?")
JAPANESE = re.compile(r"[\u3040-\u30ff\u3400-\u9fff\uac00-\ud7af\uf900-\ufaff]")


def span(text):
    """The (start, end) `text` says, each "" when it does not; None for
    anything but a span."""
    found = DATES.fullmatch(text.strip(" ,"))
    if found is None or not (found[1] or found[2]):
        return None
    era = " B.C." if found[3] else ""
    return tuple(d + era if d else "" for d in (found[1] or "", found[2] or ""))


class NameRecord:
    """One JAPAN/MARC (A) record, as NDL's JSON (`json`). Not in it: the
    links between subject headings (551) and to works (530), the
    classification (065) and the sources of the cataloguing (67X), which the
    mapper does not read. A date NDL's JSON leaves out for being
    uncertain (``18??``, ``1663?``) is in it."""

    HEADINGS = ("100", "110", "130", "151")
    SCHEMES = {"100": "personalNames", "110": "corporateNames", "130": "uniformTitles",
               "151": "geographicNames"}
    SUBDIVISIONS = "vxyz"

    def __init__(self, record, namespace):
        self.record = record
        self.namespace = namespace
        self.heading = next(iter(record.all(*self.HEADINGS)), None)
        # what an 880 is the reading of: (tag, occurrence) -> [880, ...]
        self.readings = {}
        for field in record.all("880"):
            tag, _, rest = field.first("6").partition("-")
            self.readings.setdefault((tag, rest[:2]), []).append(field)

    def text(self, field):
        """A heading as NDL writes it: its parts in order, a subdivision
        after ``--``."""
        out = ""
        for code, value in field.subfields:
            if code in self.SUBDIVISIONS:
                out += "--" + value
            elif code in "abcdq" and value:
                out += " " + value
        return out.strip(" ,")

    def label(self, field):
        label = {"literalForm": self.text(field)}
        linked = field.first("6")
        said = []
        if linked.startswith("880-"):
            for reading in self.readings.get((field.tag, linked[4:6]), []):
                script = "Latn" if reading.first("6").endswith("/(B") else "Kana"
                said.append({"@value": self.text(reading), "@language": f"ja-{script}"})
        if said:
            label["transcription"] = said[0]["@value"]
            label["transcription-l"] = said
        what = "" if self.is_lccn(field) else field.first("i") or VARIANTS.get(field.first("w"))
        if what:
            label["description"] = what
        return label

    def name(self):
        """The name as it is said: without its dates, and a family name
        last except in Japanese, Chinese or Korean."""
        family, comma, given = self.heading.first("a").strip(" ,").partition(", ")
        if comma:
            name = family + given if JAPANESE.search(family + given) else f"{given} {family}"
        else:
            name = re.sub(r" \([家氏]\)$", "", family)
        return " ".join([name, *self.heading.all("b")]).strip(" ,")

    def link(self, field):
        return {"uri": self.namespace + field.first("0"), "label": self.text(field)}

    def matches(self):
        """The same thing elsewhere: LC's name or subject, ISNI, ORCID. An
        LC number is an 010, or for a place one of its other names."""
        numbers = [n for f in self.record.all("010") for n in f.all("a")]
        numbers += [f.first("i")[5:] for f in self.other_names() if self.is_lccn(f)]
        uris = []
        for number in numbers:
            number = "".join(number.split())
            found = LCCN.fullmatch(number)
            if found:
                uris.append(LC + ("subjects/" if found[1] == "sh" else "names/") + number)
        for field in self.record.all("024"):
            if field.first("2") in IDENTIFIERS and field.first("a"):
                uris.append(IDENTIFIERS[field.first("2")] + "".join(field.first("a").split()))
        return [{"uri": uri} for uri in dict.fromkeys(uris)]

    def other_names(self):
        return self.record.all("400", "410", "430", "450", "451")

    @staticmethod
    def is_lccn(field):
        return field.first("i").startswith("LCCN:")

    def notes(self, *tags):
        return [text.rstrip(" .") for f in self.record.all(*tags) for text in f.all("ai")]

    def topic(self):
        """``primaryTopic``: what the name is of, for a person, a family or
        a body; None for a place or a work, which have none to use here."""
        tag = self.heading.tag
        if tag not in ("100", "110"):
            return None
        identifier = self.record.control["001"]
        family = tag == "100" and self.heading.indicators[:1] == "3"
        kind = FAMILY if family else FOAF + ("Person" if tag == "100" else "Organization")
        topic = {"uri": ENTITY + identifier, "type": {"uri": kind}}
        if set(self.SUBDIVISIONS) & {code for code, _ in self.heading.subfields}:
            topic["name"] = self.text(self.heading)
        else:
            topic["name"] = self.name()

        dates, said = None, []
        for text in self.heading.all("d"):
            dates = dates or span(text)
        for text in self.notes("678"):
            found = span(text)
            if found is None:
                said.append(text)
            elif dates is None:
                dates = found
        begun, ended = dates or ("", "")
        if tag == "110" or family:
            keys = ("dateOfEstablishment", "dateOfTermination")
            begun, ended = begun and [begun], ended and [ended]
            topic["familyHistory" if family else "corporateHistory"] = [
                t for t in said if not SPANS.fullmatch(t)]
            topic["dateAssociatedWithTheCorporateBody"] = [t for t in said if SPANS.fullmatch(t)]
        else:
            keys = ("dateOfBirth", "dateOfDeath")
            topic["fieldOfActivityOfThePerson"] = [
                ", ".join(f.all("a")) for f in self.record.all("372")]
            topic["fieldOfActivityOfThePerson"] += [
                t[len(SPECIALTY):] for t in said if t.startswith(SPECIALTY)]
            topic["biographicalInformation"] = [t for t in said if not t.startswith(SPECIALTY)]
            topic["professionOrOccupation"] = [
                t for f in self.record.all("374") for t in f.all("a")]
        topic[keys[0]], topic[keys[1]] = begun, ended
        for field in self.record.all("500"):
            if field.first("i") in FAMILY_LINKS and field.first("0"):
                topic.setdefault(FAMILY_LINKS[field.first("i")], []).append(
                    {"uri": self.link(field)["uri"]})
        return {key: value for key, value in topic.items() if value}

    def json(self):
        """The record as NDL's JSON; None for one with no heading."""
        identifier, when = self.record.control.get("001"), self.record.control.get("005", "")
        if not identifier or self.heading is None:
            return None
        data = {"uri": self.namespace + identifier}
        topic = self.topic()
        if topic:
            data["primaryTopic"] = topic
        if re.fullmatch(r"[0-9]{14}(\.[0-9]*)?", when):
            data["modified"] = (f"{when[:4]}-{when[4:6]}-{when[6:8]}"
                                f"T{when[8:10]}:{when[10:12]}:{when[12:14]}")
        data["prefLabel"] = self.label(self.heading)
        data["label"] = data["prefLabel"]["literalForm"]
        lists = {"altLabel": [self.label(f) for f in self.other_names()],
                 "exactMatch": self.matches(),
                 "note": self.notes("680") + (self.notes("678") if topic is None else []), "historyNote": self.notes("682")}
        for field in self.record.all("500", "510"):
            kind, renamed = field.first("i"), RENAMED.get(field.first("w"))
            if not field.first("0") or kind in FAMILY_LINKS:
                continue
            if renamed:
                key = renamed
            elif self.heading.tag == "100" and field.tag == "500" and kind:
                key = OTHER_NAMES.get(kind, "anotherName")
            else:
                # a work's author, or no more than see also
                key = "related"
            lists.setdefault(key, []).append(self.link(field))
        data.update({key: value for key, value in lists.items() if value})
        data["inScheme"] = {"uri": SCHEME + (
            "familyNames" if (topic or {}).get("type", {}).get("uri") == FAMILY
            else self.SCHEMES[self.heading.tag])}
        return data


class JapanLoader(NdlLoader):
    extra_containers = ("marc",)

    def _init_dsl(self):
        super()._init_dsl()
        self.step_functions["marc"] = self.iterate_marc

    def should_process_item(self, child):
        # beside the records in the zip is a text copy of them to check by eye
        return not isinstance(child, Pointer) or child.get_name().endswith(".dat")

    def iterate_marc(self, path, comp, remaining):
        with self.file_opener(path, comp) as fh:
            yield from marc.records(fh)

    def post_process_json(self, data, identifier=None):
        return NameRecord(marc.MarcRecord(data), self.config["namespace"]).json()

    def record_time(self, record):
        return record["data"].get("modified")
