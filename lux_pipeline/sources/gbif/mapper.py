
from lux_pipeline.process.base.mapper import Mapper
from cromulent import model, vocab

class GbifMapper(Mapper):

    def __init__(self, config):
        Mapper.__init__(self, config)
        self.rank_types = {
            "kingdom": "http://www.wikidata.org/entity/Q36732",
            "phylum": "http://www.wikidata.org/entity/Q38348",
            "subphylum": "http://www.wikidata.org/entity/Q1153785",
            "superclass": "http://www.wikidata.org/entity/Q3504061",
            "class": "http://www.wikidata.org/entity/Q37517",
            "subclass": "http://www.wikidata.org/entity/Q5867051",
            "superorder": "http://www.wikidata.org/entity/Q5868144",
            "order": "http://www.wikidata.org/entity/Q36602",
            "family": "http://www.wikidata.org/entity/Q35409",
            "genus": "http://www.wikidata.org/entity/Q34740",
            "species": "http://www.wikidata.org/entity/Q7432",
            "subspecies": "http://www.wikidata.org/entity/Q68947"
        }
        self.altid_types = {
            "World Register of Marine Species":"http://www.wikidata.org/entity/Q604063",
            "The Paleobiology Database":"http://www.wikidata.org/entity/Q17073815",
            "Catalogue of Life Checklist":"http://www.wikidata.org/entity/Q38840",
            "The Interim Register of Marine and Nonmarine Genera":"http://www.wikidata.org/entity/Q51885189",
            "Zoological names. A list of phyla, classes, and orders, prepared for section F, American Association for the Advancement of Science":"http://www.wikidata.org/entity/Q109580022"
        }

    def transform(self, record, rectype=None,reference=False):
        # All should be Type
        data = record['data']

        uri = f"{self.namespace}{data['key']}"
        top = model.Type(ident=uri)
        rank = (data.get('rank') or '').lower()

        names = []

        if 'canonicalName' in data and data['canonicalName']:
            names.append(data['canonicalName'])
        if 'vernacularName' in data and data['vernacularName']:
            names.append(data['vernacularName'])
        if not names and 'scientificName' in data and data['scientificName']:
            names.append(data['scientificName'])
        if not names and rank and rank in data and data[rank]:
            names.append(data[rank])

        if not names:
            return None
        top._label = names[0]
        top.identified_by = vocab.PrimaryName(content=names[0])
        for n in names[1:]:
            top.identified_by = vocab.AlternateName(content=n)

        if 'parentKey' in data and data['parentKey']:
            top.broader = model.Type(ident=f"{self.namespace}{data['parentKey']}")

        if rank in self.rank_types:
            top.classified_as = model.Type(ident=self.rank_types[rank])

        # descriptions and species profiles: added by GBIFFetcher
        if "description" in data and data['description']:
            for d in data['description']:
                desc = d.get('description')
                if not desc:
                    continue
                lo = vocab.Description(content=desc)
                #front end doesn't render AAs here--do something else with this info?
                if d.get('source'):
                    source = d['source']
                    aa = model.AttributeAssignment()
                    aa.referred_to_by = model.LinguisticObject(content=source)
                    lo.assigned_by = aa
                # no language is no language: process_langs has an entry
                # for "" (Serbo-Croatian's notation), and GBIF gives ""
                # for most descriptions
                dlang = d.get('language') or ''
                if len(dlang) == 3:
                    dlang = self.lang_three_to_two.get(dlang, None)
                lang = self.process_langs.get(dlang, None) if dlang else None
                if lang is not None:
                    lo.language = lang
                top.referred_to_by = lo

        if "altids" in data and data['altids']:
            seen = set()
            for a in data['altids']:
                altid = a.get('sourceTaxonKey')
                if altid is None or (str(altid), a.get('source')) in seen:
                    continue
                seen.add((str(altid), a.get('source')))
                # the taxon's key in another checklist: an identifier, not a name
                ident = model.Identifier(content=str(altid))
                #same as descriptions: AAs not handled here. 
                #would be better to add classifications, but...not all in wikidata     
                if a.get('source'):
                    source = a['source']
                    if source in self.altid_types:
                        ident.classified_as = model.Type(ident=self.altid_types[source])
                    else:
                        aa = model.AttributeAssignment()
                        aa.referred_to_by = model.LinguisticObject(content=source)
                        ident.assigned_by = aa
                top.identified_by = ident

        data = model.factory.toJSON(top)
        return {'data': data, 'identifier': record['identifier'], 'source': 'gbif'}
