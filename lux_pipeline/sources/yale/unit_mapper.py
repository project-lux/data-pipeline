"""Shared base for the mappers of the Yale units whose records arrive as
Linked Art (yuag, ypm, ycba, the library): what each of them did to a
record with its own copy of the same loop."""

from lux_pipeline.process.base.mapper import Mapper


class UnitMapper(Mapper):
    # the classification that makes an Identifier an accession number: a
    # record with one is an item of the unit's collection
    ACCESSION_TYPES = ("http://vocab.getty.edu/aat/300312355",)
    COLLECTION_ITEM = "http://vocab.getty.edu/aat/300404024"

    @staticmethod
    def drop_without(items, key):
        """Drop from the list, in place, the entries that lack `key` (a
        reference with no `id`, a name with no `content`)."""
        items[:] = [item for item in items if key in item]

    def classified_identifiers(self, data):
        """Each (identifier, classification) of the record's Identifiers."""
        for ident in data.get("identified_by", ()):
            if ident.get("type") == "Identifier":
                for cxn in ident.get("classified_as", ()):
                    yield ident, cxn

    def is_collection_item(self, data):
        """Whether the record is an item of the collection: it has an
        accession number. A unit that tells another way overrides this."""
        return any(cxn["id"] in self.ACCESSION_TYPES for ident, cxn in self.classified_identifiers(data))

    def mark_collection_item(self, data):
        """Classify a record that is an item of the collection as a
        Collection Item (2022-01-14: it makes items easier to find)."""
        if not self.is_collection_item(data):
            return False
        classes = data["classified_as"] if "classified_as" in data else []
        classes.append({"id": self.COLLECTION_ITEM, "type": "Type", "_label": "Collection Item"})
        data["classified_as"] = classes
        return True
