import logging
from lux_pipeline.process.base.mapper import Mapper
from cromulent import model, vocab
from lux_pipeline.process.utils import safe_xml

logger = logging.getLogger("lux_pipeline")

#<rdf:RDF>
#  <gn:Feature>
#    <properties here>

class GnMapper(Mapper):

    def __init__(self, config):
        Mapper.__init__(self, config)
        self.namespaces = {
            "gn":"http://www.geonames.org/ontology#", 
            "rdf":"http://www.w3.org/1999/02/22-rdf-syntax-ns#",
            "wgs":"http://www.w3.org/2003/01/geo/wgs84_pos#",
            "rdfs":"http://www.w3.org/2000/01/rdf-schema#"
        }

    @classmethod
    def place_from_columns(cls, namespace, columns, parent=None):
        """The Linked Art Place of one ``allCountries`` line (`columns`, as
        the file documents them: geonameid, name, asciiname,
        alternatenames, latitude, longitude, ...), part of GeoNames place
        `parent` when it has one. What `GnLoader` stores; `transform`
        passes such a record through."""
        gnid = columns[0]
        name = columns[1]
        alts = columns[3].split(',')
        lat = columns[4]
        lng = columns[5]

        ident = f"{namespace}{gnid}"
        top = model.Place(ident=ident,label=name)
        top.identified_by = vocab.PrimaryName(content=name)
        for a in alts:
            if a != name:
                top.identified_by = vocab.AlternateName(content=a)
        if lat and lng:
            top.defined_by = f"POINT ( {lng} {lat} )"
        if parent:
            top.part_of = model.Place(ident=f"{namespace}{parent}")
        return model.factory.toJSON(top)

    def guess_type(self, data):
        # every GeoNames record is a Place
        return model.Place

    def transform(self, record, rectype, reference=False):
        if rectype != "Place":
            return None
        try:
            xml = record['data']['value']
        except:
            # a Place GnLoader stored from allCountries (`place_from_columns`,
            # already Linked Art): pass it through
            data = record['data']
            if 'id' in data and 'type' in data and data['type'] == 'Place':
                return {'identifier': record['identifier'], 'data': data, 'source': 'geonames'}
            else:
                return None

        try:
            dom = safe_xml.XML(xml.encode('utf-8'))
        except:
            return None
        nss = self.namespaces
        feature = dom.xpath('/rdf:RDF/gn:Feature', namespaces=nss)[0] # if doesn't exist, v broken
        ident = self.to_plain_string(feature.xpath('./@rdf:about', namespaces=nss)[0]) # ditto
        ident = ident.strip()
        if ident.endswith('/'):
            ident = ident[:-1]
        name = [self.to_plain_string(n) for n in feature.xpath('./gn:name/text()', namespaces=nss)]
        offNames = feature.xpath('./gn:officialName', namespaces=nss) # element, as need xml:lang attrib
        altNames = feature.xpath('./gn:alternateName', namespaces=nss)
        shortNames = feature.xpath('./gn:shortName', namespaces=nss)

        fclass = [self.to_plain_string(fc) for fc in feature.xpath('./gn:featureClass/@rdf:resource', namespaces=nss)] # ignore ... too many to be bothered
        fcode = [self.to_plain_string(fc) for fc in feature.xpath('./gn:featureCode/@rdf:resource', namespaces=nss)]

        ccode = [self.to_plain_string(cc) for cc in feature.xpath('./gn:countryCode/text()', namespaces=nss)]
        lat = [self.to_plain_string(lt) for lt in feature.xpath('./wgs:lat/text()', namespaces=nss)]
        lng = [self.to_plain_string(lg) for lg in feature.xpath('./wgs:long/text()', namespaces=nss)]
        parentFeature = [self.to_plain_string(pf) for pf in feature.xpath('./gn:parentFeature/@rdf:resource', namespaces=nss)]
        parentCountry = [self.to_plain_string(pc) for pc in feature.xpath('./gn:parentCountry/@rdf:resource', namespaces=nss)]
        seeAlso = [self.to_plain_string(sa) for sa in feature.xpath('./rdfs:seeAlso/@rdf:resource', namespaces=nss)]


        pnames = {}
        anames = {}
        if name:
            name = name[0]
        for onm in offNames:
            lang = onm.xpath('./@xml:lang')
            lang = '' if not lang else self.to_plain_string(lang[0])
            txt = self.to_plain_string(onm.xpath('./text()')[0])
            if not lang or lang in self.process_langs:
                pnames[lang] = txt

        for onm in altNames:
            lang = onm.xpath('./@xml:lang')
            lang = '' if not lang else self.to_plain_string(lang[0])
            txt = self.to_plain_string(onm.xpath('./text()')[0])
            if not lang or lang in self.process_langs:
                try:
                    anames[lang].append(txt)
                except:
                    anames[lang] = [txt]
        if not name:
            if 'en' in pnames:
                name = pnames['en']
            elif 'en' in anames:
                name = anames['en'][0]
            elif '' in pnames:
                name = pnames['']
            elif pnames:
                # random pname
                name = next(iter(pnames.values()))
            elif anames:    
                # random aname
                name = next(iter(anames.values()))[0]
            else:
                logger.debug(f"No name found for {ident}")

        top = model.Place(ident=ident,label=name)

        for pl,pv in pnames.items():
            nm = vocab.PrimaryName(content=pv)
            if pl:
                nm.language = self.process_langs[pl]
            top.identified_by = nm

        for al, avs in anames.items():
            for av in avs:
                nm = vocab.AlternateName(content=av)
                if al:
                    nm.language = self.process_langs[al]
                top.identified_by = nm

        if lat and lng:
            lat = lat[0]
            lng = lng[0]
            top.defined_by = f"POINT ( {lng} {lat} )"

        if parentFeature:
            for p in parentFeature:
                top.part_of = model.Place(ident=p)
        elif parentCountry:
            for p in parentCountry:
                top.part_of = model.Place(ident=p)

        if seeAlso:
            for s in seeAlso:
                top.equivalent = model.Place(ident=s, label=name)

        data = model.factory.toJSON(top)
        recid = record['identifier']
        if recid.endswith('/'):
            recid = recid[:-1]
        return {'identifier': recid, 'data': data, 'source': 'geonames'}
