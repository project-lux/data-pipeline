"""DNB (GND): two dumps loaded into one datacache, both listed as
``input_files`` records entries:

* entityfacts, ``lines.gz/json`` (``authorities-gnd_entityfacts.ndjson.gz``;
  ``arraylines.gz/json`` for the older dump, a JSON array with a record per
  line): the key is the GND id, the last segment of ``@id``. A line with
  no ``@id`` is skipped and counted: about 4% of the 2026-11 dump are
  stubs with only ``describedBy`` and 0.6% only ``sameAs`` links, neither
  with a name, and the mapper starts from the ``@id`` (the entityfacts
  service redirects them);
* the Sachbegriff (subject headings) ``_lds.jsonld.gz`` file, in its own
  ``sachbegriff.gz/json`` container: a JSON array whose items are
  records or lists of records. Each record whose ``@id`` is a GND id
  (and not the ``.../about`` node) is stored as ``{"list": [record]}``
  under that id, the shape the web fetcher returns for subjects, which
  is what the hand-written loader did.

List entityfacts first: with overwriting on, a GND id present in both
files ends up with its subject form, as it did when the hand-written
loader loaded subjects first and skipped ids already present.
"""

import collections
import logging

from lux_pipeline.process.base.loader import Loader

logger = logging.getLogger("lux_pipeline")

GND = "/d-nb.info/gnd/"
# what an entityfacts line with no @id may hold and still be an empty stub
STUB_KEYS = {"@context", "@type", "describedBy"}


class DnbLoader(Loader):
    extra_containers = ("sachbegriff",)

    def _init_dsl(self):
        super()._init_dsl()
        self.step_functions["sachbegriff"] = self.iterate_sachbegriff
        # entityfacts lines skipped for having no @id: "empty" or "sameAs only"
        self.no_id = collections.Counter()

    def post_process_json(self, data, identifier=None):
        """An entityfacts line with no ``@id`` is no record: skipped and
        counted (module docstring). The subject headings' ``{"list": [...]}``
        wrappers pass."""
        if isinstance(data, dict) and "@id" not in data and "list" not in data:
            self.no_id["empty" if set(data) <= STUB_KEYS else "with only " + "/".join(
                sorted(set(data) - STUB_KEYS))] += 1
            return None
        return data

    def process(self, overwrite=True):
        try:
            return super().process(overwrite)
        finally:
            if self.no_id:
                kinds = ", ".join(f"{n:,} {k}" for k, n in self.no_id.most_common())
                logger.info(f"{self.name}: skipped {sum(self.no_id.values()):,} entityfacts "
                            f"line(s) with no @id ({kinds}): nothing to map")

    def iterate_sachbegriff(self, path, comp, remaining):
        """The subject headings file: an array of records or of lists of
        records, each GND record wrapped as the web form ``{"list": [rec]}``."""
        for member in self.iterate_array(path, comp, remaining):
            items = member if isinstance(member, list) else [member]
            for item in items:
                if not isinstance(item, dict):
                    continue
                ident = item.get("@id", "")
                if GND in ident and not ident.endswith("about"):
                    yield {"list": [item]}

    def extract_identifier(self, data):
        if isinstance(data, dict) and "list" in data:
            data = data["list"][0]
        uri = data.get("@id", "") if isinstance(data, dict) else ""
        return uri.rsplit("/", 1)[-1] or None
