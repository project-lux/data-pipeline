import logging
from lux_pipeline.sources.yale.unit_mapper import UnitMapper
from lux_pipeline.process.utils.mapper_utils import validate_timespans

logger = logging.getLogger("lux_pipeline")


class YpmMapper(UnitMapper):
    ACCESSION_TYPES = (
        "http://vocab.getty.edu/aat/300404620",
        "http://vocab.getty.edu/aat/300404621",
        "http://vocab.getty.edu/aat/300312355",
    )

    def transform(self, rec, rectype=None, reference=False):
        rec = UnitMapper.transform(self, rec, rectype)
        data = rec["data"]

        if "@context" in data:
            data["@context"] = "https://linked.art/ns/v1/linked-art.json"

        if "_last_mod_local" in data:
            del data["_last_mod_local"]

        # A record with no top-level type can't be mapped, classified or
        # given a YUID -- every branch below keys off it. Bailing here says
        # which record was wrong; the bare data["type"] reached the acquirer
        # as an unattributed KeyError printed as just `'type'`.
        rectype_in_data = data.get("type")
        if not rectype_in_data:
            logger.debug(f"ypm {rec.get('identifier', '?')}: record has no type; skipping")
            return None

        if rectype_in_data == "Type" and "classified_as" in data:
            for cxn in data["classified_as"]:
                if "id" in cxn and not cxn["id"]:
                    if cxn["_label"] == "Species":
                        cxn["id"] = "https://www.wikidata.org/entity/Q7432"
                        break

        # names with no content go first: the Place check below reads it
        if "identified_by" in data:
            self.drop_without(data["identified_by"], "content")

        if rectype_in_data == "Place" and "identified_by" in data:
            # check for 'no locality data' as primary name and something else as alternate
            # then make alternate into primary and delete NLD
            p = None
            alt = None
            for n in data["identified_by"]:
                if n.get("type") == "Name" and "classified_as" in n:
                    if n["content"].lower() == "[no locality data]":
                        for c in n["classified_as"]:
                            if c["id"] == "http://vocab.getty.edu/aat/300404670":
                                p = n
                                break
                    elif n["content"].lower() != "[no locality data]":
                        alt = n
                        break
            if p is not None and alt is not None:
                data["identified_by"].remove(alt)
                p["content"] = alt["content"]

        bad_ypm_cxn = "https://lux-front-dev.collections.yale.edu/data/concept/c6fc19d0-44e1-4464-82d0-d08ac1022555"
        # -->  http://vocab.getty.edu/aat/300215302
        if "representation" in data:
            for rep in data["representation"]:
                if "digitally_shown_by" in rep:
                    for do in rep["digitally_shown_by"]:
                        if "classified_as" in do:
                            for cxn in do["classified_as"]:
                                if "id" in cxn and cxn["id"] == bad_ypm_cxn:
                                    cxn["id"] = "http://vocab.getty.edu/aat/300215302"

        for p in ["born", "died"]:
            if p in data:
                if "took_place_at" in data[p]:
                    self.drop_without(data[p]["took_place_at"], "id")
        if "used_for" in data:
            for uf in data["used_for"]:
                for p in ["took_place_at", "carried_out_by"]:
                    if p in uf:
                        self.drop_without(uf[p], "id")

        if "equivalent" in data:
            for eq in data["equivalent"]:
                eq["type"] = rectype_in_data

        # YPM's valid geometries are WKT POLYGON or POINT; anything else is
        # dropped
        if "defined_by" in data:
            defined = data["defined_by"].strip()
            if not defined.startswith(("POLYGON", "POINT")):
                del data["defined_by"]

        validate_timespans(data)

        # 2022-01-14: Add item classified_as to make finding items easier
        # Rely on things in collection having accession numbers
        if rectype_in_data == "HumanMadeObject":
            self.mark_collection_item(data)

        return rec
