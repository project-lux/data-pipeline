"""NDL (Japan) names and subjects as Linked Art, from NDL's own JSON:
`JapanMapper` the names (``japan``: people, families, bodies and places),
`JapanShMapper` the subject headings (``japansh``)."""

import logging
import re
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.utils.mapper_utils import make_datetime
from cromulent import model, vocab

logger = logging.getLogger("lux_pipeline")


class NdlMapper(Mapper):
    """What a name and a subject heading have in common."""

    def add_name(self, top, cls, content, seen, language=None):
        content = (content or "").strip()
        if not content or content in seen:
            return
        seen.add(content)
        name = cls(content=content)
        if language is not None:
            name.language = language
        top.identified_by = name

    def add_label(self, top, cls, label, seen, language=None):
        """A label and, as alternates, its readings (in kana and in Latin
        letters: Japanese, both)."""
        self.add_name(top, cls, label.get("literalForm"), seen, language)
        for said in label.get("transcription-l") or []:
            japanese = str(said.get("@language", "")).split("-", 1)[0] == "ja"
            self.add_name(top, vocab.AlternateName, said.get("@value"), seen,
                          self.process_langs.get("ja") if japanese else None)


FAMILY = "http://RDVocab.info/uri/schema/FRBRentitiesRDA/Family"
TOPIC_CLASSES = {
    "http://xmlns.com/foaf/0.1/Person": model.Person,
    "http://xmlns.com/foaf/0.1/Organization": model.Group,
    FAMILY: vocab.Family,
}
PLACES = "http://id.ndl.go.jp/auth#geographicNames"
SUBDIVISION = "--"
YEAR = re.compile(r"([0-9]{1,4}|[0-9]{2}\?\?)(\??)( B\.C\.)?")

# the records of a person's other names, which NDL keeps one of for each:
# the same person [RS, KD (2022-07-11)]
SAME_PERSON = ("anotherName", "realName", "pseudonym", "artName", "previousName", "laterName")
# those of a body's earlier and later names: not the same body
RENAMED = {
    "previousName": ("http://www.wikidata.org/entity/Q79030196", "Previous Name"),
    "laterName": ("http://www.wikidata.org/entity/Q79030284", "Later Name"),
}


class JapanMapper(NdlMapper):
    """The names (loader.py). A work, and a name with a subdivision
    (``東京都--歴史``), which is a subject's, are not mapped.

    Not mapped of the others: ``note`` and ``historyNote``, the
    cataloguers' own; ``related``, no more than see also; the link to VIAF,
    which only asks it for the NDL id."""

    def guess_type(self, data):
        if SUBDIVISION in (data.get("label") or ""):
            return None
        topic = data.get("primaryTopic") or {}
        cls = TOPIC_CLASSES.get((topic.get("type") or {}).get("uri"))
        if cls is None and (data.get("inScheme") or {}).get("uri") == PLACES:
            cls = model.Place
        return cls

    def time_span(self, text):
        """A year as NDL writes it: ``1743``, ``993``, ``1663?``, ``18??``,
        ``157 B.C.``."""
        found = YEAR.fullmatch(text)
        if found is None:
            return None
        year = ("-" if found[3] else "") + found[1].zfill(4) + found[2]
        ends = make_datetime(year)
        if not ends:
            return None
        span = model.TimeSpan()
        span.begin_of_the_begin, span.end_of_the_end = ends
        span.identified_by = vocab.DisplayName(content=text)
        return span

    def add_event(self, top, prop, cls, said):
        said = said[0] if isinstance(said, list) else said
        span = self.time_span(said) if said else None
        if span is not None:
            event = cls()
            event.timespan = span
            setattr(top, prop, event)

    def add_statements(self, top, cls, texts):
        for text in dict.fromkeys(texts or []):
            statement = cls(content=text)
            statement.language = self.process_langs.get("ja")
            top.referred_to_by = statement

    def add_equivalents(self, top, links):
        """Each link once, and never the record itself."""
        seen = {top.id}
        for link in links:
            uri = link.get("uri") or ""
            if uri and uri not in seen and "viaf.org/viaf/sourceID/" not in uri:
                seen.add(uri)
                top.equivalent = type(top)(ident=uri, label=link.get("label") or top._label)

    def handle_person(self, rec, topic, top):
        self.add_event(top, "born", model.Birth, topic.get("dateOfBirth"))
        self.add_event(top, "died", model.Death, topic.get("dateOfDeath"))
        self.add_statements(top, vocab.BiographyStatement, [
            *(topic.get("biographicalInformation") or []),
            *(topic.get("professionOrOccupation") or []),
            # only the subjects, so say what they are: "specialty: ..."
            *(f"専攻: {field}" for field in topic.get("fieldOfActivityOfThePerson") or [])])

    def handle_group(self, rec, topic, top):
        self.add_event(top, "formed_by", model.Formation, topic.get("dateOfEstablishment"))
        self.add_event(top, "dissolved_by", model.Dissolution, topic.get("dateOfTermination"))
        self.add_statements(top, vocab.Note, [
            *(topic.get("familyHistory") or []), *(topic.get("corporateHistory") or [])])
        # RS, KD (2022-07-11) The right modeling for laterName / previousName
        # is to make a "super" Group that is the continuing action of all
        # variations of the particular company, regardless of its name.
        # BUT ... it's very hard to implement in the pipeline as there isn't
        # a record externally for the super group, nor can we determine an
        # identifier for it. Best we can do is an AttributeAssignment
        for key, (kind, label) in RENAMED.items():
            for link in rec.get(key) or []:
                if link.get("uri"):
                    assigned = model.AttributeAssignment()
                    assigned.assigned = model.Group(ident=link["uri"], label=link.get("label", ""))
                    assigned.classified_as = model.Type(ident=kind, label=label)
                    top.attributed_by = assigned

    def transform(self, record, rectype=None, reference=False):
        rec = record["data"]
        guess = self.guess_type(rec)
        if guess is None:
            return None
        topcls = guess
        if rectype and rectype != guess(ident="").type:
            logger.debug(f"{self.name}: {record['identifier']} is a {guess.__name__}, "
                         f"asked for as a {rectype}")
            topcls = getattr(model, rectype)
        pref = rec.get("prefLabel") or {}
        label = pref.get("literalForm") or rec.get("label") or ""
        if not label:
            logger.debug(f"{self.name}: no name in {rec.get('uri')}")
            return None
        top = topcls(ident=self.expand_uri(record["identifier"]), label=label)

        if not reference:
            japanese = self.process_langs.get("ja")
            seen = set()
            topic = rec.get("primaryTopic") or {}
            # one with a reading is Japanese (or read as if it were); of
            # the others NDL does not say
            language = japanese if pref.get("transcription-l") else None
            self.add_label(top, vocab.PrimaryName, {**pref, "literalForm": label}, seen, language)
            self.add_name(top, vocab.AlternateName, topic.get("name"), seen, language)
            for alt in rec.get("altLabel") or []:
                self.add_label(top, vocab.AlternateName, alt, seen,
                               japanese if alt.get("transcription-l") else None)
            links = list(rec.get("exactMatch") or [])
            if topcls is model.Person:
                links += [link for key in SAME_PERSON for link in rec.get(key) or []]
            self.add_equivalents(top, links)
            if topcls is guess:
                handle = getattr(self, f"handle_{top.type.lower()}", None)
                if handle is not None:
                    handle(rec, topic, top)

        return {"identifier": record["identifier"], "data": model.factory.toJSON(top),
                "source": self.name}


TOPICAL = "http://id.ndl.go.jp/auth#topicalTerms"
# the classes with a ``broader``; a heading asked for as another class (a
# Wikidata place whose P349 is a topical heading) has no parent to name
CONCEPTS = (model.Type, model.Language, model.Material, model.Currency, model.MeasurementUnit)


class JapanShMapper(NdlMapper):
    """The NDLSH subject headings (loader.py). Only topical headings are
    concepts of their own; a subdivision (``#generalSubdivision``,
    ``#formSubdivision``) is part of a heading, and not mapped.

    Its ``closeMatch`` links to LCSH are not equivalents: a close match is a
    similar concept, not the same one. Its ``exactMatch`` links are."""

    def guess_type(self, data):
        return model.Type if (data.get("inScheme") or {}).get("uri") == TOPICAL else None

    def transform(self, record, rectype=None, reference=False):
        rec = record["data"]
        guess = self.guess_type(rec)
        if guess is None:
            return None
        topcls = getattr(model, rectype) if rectype else guess
        pref = rec.get("prefLabel") or {}
        label = pref.get("literalForm") or rec.get("label") or ""
        if not label:
            logger.debug(f"{self.name}: no name in {rec.get('uri')}")
            return None
        top = topcls(ident=self.expand_uri(record["identifier"]), label=label)

        if not reference:
            seen = set()
            self.add_label(top, vocab.PrimaryName, {**pref, "literalForm": label}, seen,
                           self.process_langs.get("ja"))
            for alt in rec.get("altLabel") or []:
                # one with a reading in kana is Japanese; of the others
                # (mostly English headings, some Japanese in kana already)
                # NDL does not say, so they have no language
                kana = any(t.get("@language") == "ja-Kana" for t in alt.get("transcription-l") or [])
                self.add_label(top, vocab.AlternateName, alt, seen,
                               self.process_langs.get("ja") if kana else None)
            for same in rec.get("exactMatch") or []:
                if same.get("uri"):
                    top.equivalent = topcls(ident=same["uri"], label=label)
            if topcls in CONCEPTS:
                for parent in rec.get("broader") or []:
                    # a parent under ndlna is a place or a body, not a concept
                    if str(parent.get("uri", "")).startswith(self.namespace):
                        top.broader = topcls(ident=parent["uri"], label=parent.get("label", ""))

        return {"identifier": record["identifier"], "data": model.factory.toJSON(top),
                "source": self.name}
