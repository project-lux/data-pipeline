"""NDL (Japan) names and subjects as Linked Art, from NDL's own JSON.
`JapanShMapper` maps the subject headings (``japansh``). `JapanMapper`, the
names, is not configured, and not finished."""

import logging
from lux_pipeline.process.base.mapper import Mapper
from lux_pipeline.process.utils.mapper_utils import make_datetime
from cromulent import model, vocab

logger = logging.getLogger("lux_pipeline")


class GenericJapanMapper(Mapper):
    def __init__(self, config):
        Mapper.__init__(self, config)

    def guess_type(self, data):
        topic = data.get('primaryTopic', {})
        typ = topic.get('type', {})
        typ_uri = typ.get('uri', "")
        if typ_uri == "http://xmlns.com/foaf/0.1/Person":
            topcls = model.Person
        elif typ_uri == "http://xmlns.com/foaf/0.1/Organization":
            topcls = model.Group
        elif typ_uri == "http://RDVocab.info/uri/schema/FRBRentitiesRDA/Family":
            topcls = vocab.Family
        elif data.get('inScheme', {}).get('uri', '') == "http://id.ndl.go.jp/auth#uniformTitles":
            topcls = None
        elif data.get('inScheme', {}).get('uri', '') == "http://id.ndl.go.jp/auth#geographicNames":
            topcls = model.Place
        elif data.get('inScheme', {}).get('uri', '') == "http://id.ndl.go.jp/auth#topicalTerms":
            topcls = model.Type 
        else:
            topcls = None
        return topcls


    def do_setup(self, record, rectype=""):
        rec = record['data']
        guess = self.guess_type(rec)
        if not guess:
            return None
        if not rectype:
            topcls = guess
        elif rectype == "Group" and guess == vocab.Family:
            # this is okay as Family is a Group
            topcls = guess
        else:
            topcls = getattr(model, rectype)
            if topcls != guess:
                logger.debug(f"Data in {rec['uri']} is guessed as a {guess} but calling function wants a {rectype}")

        top = topcls(ident=rec['uri'])
        return (top, topcls)


    def handle_common(self, rec, top):
        # Common Features
        pref = rec.get('prefLabel', {})
        preflbl = pref.get('literalForm', "")
        if not preflbl:
            preflbl = rec.get('label', "")
        dupes = {preflbl:1}

        transcriptions = pref.get('transcription-l', [])
        for txn in transcriptions:
            val = txn.get('@value', '')
            lang = txn.get('@language', '')
            if val and not val in dupes:
                nm = vocab.PrimaryName(content=val)
                lang = lang.split("-", 1)[0]
                lango = self.process_langs.get(lang, None)
                if lango:
                    nm.language = lango
                top.identified_by = nm

        if preflbl:
            top.identified_by = vocab.PrimaryName(content=preflbl)
        else:
            logger.debug(f"No primary name in {rec['uri']}?!")

        altLbls = rec.get('altLabel', [])
        if type(altLbls) != list:
            altLbls = [altLbls]
        for alt in altLbls:
            altTxt = alt.get('literalForm', "")
            if not altTxt in dupes:
                dupes[altTxt] = 1
                if altTxt:
                    top.identified_by = vocab.AlternateName(content=altTxt)
            transcriptions = alt.get('transcription-l', [])
            for txn in transcriptions:
                val = txn.get('@value', '')
                lang = txn.get('@language', '')
                if val and not val in dupes:
                    nm = vocab.AlternateName(content=val)
                    lang = lang.split("-", 1)[0]
                    lango = self.process_langs.get(lang, None)
                    if lango:
                        nm.language = lango
                    top.identified_by = nm


        topcls = top.__class__
        equivs = rec.get('exactMatch', [])
        if type(equivs) != list:
            equivs = [equivs]
        for eq in equivs:
            uri = eq.get('uri', '')
            if uri:
                top.equivalent = topcls(ident=uri, label=preflbl)
        return dupes

class JapanMapper(GenericJapanMapper):
    
    def handle_person(self, rec, top):
        topic = rec.get('primaryTopic', {})
        if not topic:
            return None
        dob = topic.get('dateOfBirth', "")
        if dob:
            ends = make_datetime(dob)
            if ends:
                ts = model.TimeSpan()
                ts.begin_of_the_begin = ends[0]
                ts.end_of_the_end = ends[1]
                ts.identified_by = vocab.DisplayName(content=dob)
                birth = model.Birth()
                birth.timespan = ts
                top.born = birth

        dod = topic.get('dateOfDeath', "")
        if dod:
            ends = make_datetime(dod)
            if ends:
                ts = model.TimeSpan()
                ts.begin_of_the_begin = ends[0]
                ts.end_of_the_end = ends[1]
                ts.identified_by = vocab.DisplayName(content=dod)
                death = model.Death()
                death.timespan = ts
                top.died = death

        fields = topic.get('fieldOfActivityOfThePerson', [])
        if type(fields) != list:
            fields = [fields]
        for field in fields:
            stmt = vocab.BiographyStatement(content=field)
            stmt.language = self.process_langs['ja']  
            top.referred_to_by = stmt 

        biogs = topic.get('biographicalInformation', [])
        if type(biogs) != list:
            biogs = [biogs]
        for biog in biogs:
            stmt = vocab.BiographyStatement(content=biog)
            top.referred_to_by = stmt


    def handle_group(self, rec, top):
        #
        # RS, KD (2022-07-11) The right modeling for laterName / previousName
        # is to make a "super" Group that is the continuing action of all
        # variations of the particular company, regardless of its name.
        # BUT ... it's very hard to implement in the pipeline as there isn't
        # a record externally for the super group, nor can we determine an
        # identifier for it. 
        #

        topic = rec.get('primaryTopic', {})
        if not topic:
            return None
        dob = topic.get('dateOfEstablishment', "")
        if dob:
            ends = make_datetime(dob)
            if ends:
                ts = model.TimeSpan()
                ts.begin_of_the_begin = ends[0]
                ts.end_of_the_end = ends[1]
                ts.identified_by = vocab.DisplayName(content=dob)
                birth = model.Formation()
                birth.timespan = ts
                top.formed_by = birth

        dod = topic.get('dateOfTermination', "")
        if dod:
            ends = make_datetime(dod)
            if ends:
                ts = model.TimeSpan()
                ts.begin_of_the_begin = ends[0]
                ts.end_of_the_end = ends[1]
                ts.identified_by = vocab.DisplayName(content=dod)
                death = model.Dissolution()
                death.timespan = ts
                top.dissolved_by = death

        hist = topic.get('familyHistory', [])
        if hist:
            if type(hist) != list:
                hist = [hist]
            for h in hist:
                nt = vocab.Note(content=h)
                nt.language = self.process_langs['ja']
                top.referred_to_by = nt                

        hist = topic.get('corporateHistory', [])
        if hist:
            if type(hist) != list:
                hist = [hist]
            for h in hist:
                nt = vocab.Note(content=h)
                nt.language = self.process_langs['ja']
                top.referred_to_by = nt  

        otherRecs = rec.get('previousName', [])
        for orec in otherRecs:
            uri = orec.get('uri', "")
            lbl = orec.get('label', preflbl)
            if uri:
                # We don't have a property for previous name
                # Best we can do is an AttributeAssignment
                aa = model.AttributeAssignment()
                ref = model.Group(ident=uri, label=lbl)                
                aa.assigned = ref
                aa.classified_as = model.Type(ident="http://www.wikidata.org/entity/Q79030196", label="Previous Name")
                top.attributed_by = aa

        otherRecs = rec.get('laterName', [])
        for orec in otherRecs:
            uri = orec.get('uri', "")
            lbl = orec.get('label', preflbl)
            if uri:
                # We don't have a property for later name
                # Best we can do is an AttributeAssignment
                aa = model.AttributeAssignment()
                ref = model.Group(ident=uri, label=lbl)                
                aa.assigned = ref
                aa.classified_as = model.Type(ident="http://www.wikidata.org/entity/Q79030284", label="Later Name")
                top.attributed_by = aa


    def handle_place(self, rec, top):
        pass


    def transform(self, record, rectype="", reference=False):
        # Properties to Ignore [RS, KD (2022-07-11)]
        # note - catalogers note, likely to be internal or irrelevant out of context
        # historyNote - history of the record, not the entity described
        # source - not useful
        # inScheme - only useful to the source record, not to the merged entity description
        # created, modified - meta-meta-data about the record, not the entity
        # seeAlso, sameAs, narrower, related, relatedMatch - not relevant or handled by ML
        # dateAssociatedWithCorporateBody - not useful
        # description - not useful

        rec = record['data']
        (top, topcls) = self.do_setup(record, rectype)
        if not rectype:
            rectype = topcls.__name__
        dupes = self.handle_common(rec, top)

        topic = rec.get('primaryTopic', {})
        topic_name = topic.get('name', '')
        if topic_name and not topic_name in dupes:
            top.identified_by = vocab.AlternateName(content=topic_name)

        otherRecs = rec.get('anotherName', [])
        for orec in otherRecs:
            uri = orec.get('uri', "")
            lbl = orec.get('label', preflbl)
            if uri:
                top.equivalent = topcls(ident=uri, label=lbl)  

        realName = rec.get('realName', [])
        for rName in realName:
            uri = rName.get('uri', "")
            lbl = rName.get('label', preflbl)
            if uri:
                top.equivalent = topcls(ident=uri, label=lbl)              

        # Class specific features
        fn = getattr(self, f"handle_{rectype.lower()}", None)
        if fn:
            fn(rec, top)

        data = model.factory.toJSON(top)
        return {'identifier': record['identifier'], 'data': data, 'source': 'japan'}


TOPICAL = "http://id.ndl.go.jp/auth#topicalTerms"
# the classes with a ``broader``; a heading asked for as another class (a
# Wikidata place whose P349 is a topical heading) has no parent to name
CONCEPTS = (model.Type, model.Language, model.Material, model.Currency, model.MeasurementUnit)


class JapanShMapper(Mapper):
    """The NDLSH subject headings (loader.py). Only topical headings are
    concepts of their own; a subdivision (``#generalSubdivision``,
    ``#formSubdivision``) is part of a heading, and not mapped.

    Its ``closeMatch`` links to LCSH are not equivalents: a close match is a
    similar concept, not the same one. Its ``exactMatch`` links are."""

    def guess_type(self, data):
        return model.Type if (data.get("inScheme") or {}).get("uri") == TOPICAL else None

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
