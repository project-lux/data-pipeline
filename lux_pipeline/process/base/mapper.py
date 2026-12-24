import logging
import re

from cromulent import model, vocab
from lxml import etree

from lux_pipeline.log import event
from lux_pipeline.artifacts.stores import entity_judgments, record_fixes, rule_tables
from lux_pipeline.process.utils import safe_xml
from lux_pipeline.process.utils.mapper_utils import make_datetime

logger = logging.getLogger("lux_pipeline")

model.ExternalResource._write_override = None
# monkey patch in members_exemplified_by for Set and Group
mebInfo = model.PropInfo("members_exemplified_by", "la:members_exemplified_by", model.CRMEntity, "", None, 1, 1)
model.Set._all_properties["members_exemplified_by"] = mebInfo
model.Group._all_properties["members_exemplified_by"] = mebInfo


class Mapper(object):
    # the XPath of the root element of an XML record (parse_xml)
    XML_ROOT = None

    def __init__(self, config):
        self.factory = model.factory
        self.factory.auto_assign_id = False
        self.factory.validate_properties = False
        self.factory.validate_profile = False
        self.factory.validate_range = False
        self.factory.validate_multiplicity = False
        self.factory.json_serializer = "fast"
        self.factory.order_json = False
        self.factory.cache_hierarchy()

        self.process_langs = {}
        self.aat_material_ids = []
        self.aat_unit_ids = []
        for i in vocab.instances.values():
            if isinstance(i, model.Language):
                if hasattr(i, "notation"):
                    self.process_langs[i.notation] = i
            elif isinstance(i, model.Material):
                self.aat_material_ids.append(i.id)
            elif isinstance(i, model.MeasurementUnit):
                self.aat_unit_ids.append(i.id)

        self.lang_three_to_two = {
            "por": "pt",
            "deu": "de",
            "ger": "de",
            "eng": "en",
            "fra": "fr",
            "fre": "fr",
            "spa": "es",
            "zho": "zh",
            "chi": "zh",
            "hin": "hi",
            "afr": "af",
            "alb": "sq",
            "sqi": "sq",
            "ara": "ar",
            "bul": "bg",
            "bos": "bs",
            "cat": "ca",
            "ben": "bn",
            "rus": "ru",
            "nld": "nl",
            "dut": "nl",
            "fin": "fi",
            "ile": "is",
            "gle": "ga",
            "ita": "it",
            "fas": "fa",
            "per": "fa",
            "guj": "gu",
            "kor": "ko",
            "lat": "la",
            "lit": "lt",
            "mac": "mk",
            "mkd": "mk",
            "jpn": "ja",
            "hrv": "hr",
            "ces": "cs",
            "cze": "cs",
            "dan": "da",
            "ell": "el",
            "gre": "el",
            "kat": "ka",
            "geo": "ka",
            "heb": "he",
            "hun": "hu",
            "nor": "no",
            "pol": "pl",
            "ron": "ro",
            "rum": "ro",
            "slk": "sk",
            "slo": "sk",
            "slv": "sl",
            "srp": "sr",
            "swe": "sv",
            "tur": "tr",
            "cym": "cy",
            "wel": "cy",
            "urd": "ur",
            "swa": "sw",
            "ind": "id",
            "tel": "te",
            "tam": "ta",
            "tha": "th",
            "mar": "mr",
            "pan": "pa",
        }

        self.must_have = ["en", "es", "fr", "pt", "de", "nl", "zh", "ja", "ar", "hi"]

        self.config = config
        self.configs = config["all_configs"]

        # Mapping might need preferred URI for source
        self.namespace = config["namespace"]
        self.name = config["name"]
        self.globals = self.configs.globals
        self.global_reconciler = self.configs.results["merged"].get("reconciler", None)
        self.debug = False
        self.acquirer = None

        self.single_century_regex = re.compile(
            r"(early|mid|late)?\s*(\d{1,2})(?:st|nd|rd|th) century$", re.IGNORECASE
        )
        self.range_centuries_regex = re.compile(
            r"(early|mid|late)?\s*(\d{1,2})(?:st|nd|rd|th) century\s*-\s*(early|mid|late)?\s*(\d{1,2})(?:st|nd|rd|th) century",
            re.IGNORECASE,
        )

    def make_export_filename(self, name, my_slice):
        """The file this worker's export of `name` goes to, relative to the
        exports directory. Not called by the export phase, which names its
        own files (process/phases/export.export_path); kept for tests."""
        return f"export_{name}_{my_slice}.jsonl"

    def process_period_record(self, record):
        # Add AAT classification
        record.setdefault("classified_as", []).append(
            {
                "id": "http://vocab.getty.edu/aat/300081446",
                "type": "Type",
                "_label": "Period",
            }
        )

        if "timespan" not in record:
            identified_by = record.get("identified_by", [])
            for identifier in identified_by:
                classified_as = identifier.get("classified_as", [])
                for cxn in classified_as:
                    if cxn.get("id") == "http://vocab.getty.edu/aat/300404670":
                        content = identifier.get("content", "").strip()

                        # Each test below overrides the one before; with
                        # none, try the string itself
                        dates = content

                        # Dates are at end of string separated by a comma e.g.
                        # "Five Hu and the Sixteen kingdoms, 304-439"
                        if "," in content:
                            dates = content.rsplit(",", 1)[-1].strip()

                        # String is a single century e.g. "19th century"
                        match = self.single_century_regex.match(content)
                        if match:
                            try:
                                century = int(match.group(2))
                            except:
                                logger.debug(f"content: {content}")
                                logger.debug(match.groups())
                                raise
                            start_year, end_year = (century - 1) * 100, (century - 1) * 100 + 99
                            dates = f"{start_year} - {end_year}"

                        # String is century range e.g. "12th century - 15th century"
                        match = self.range_centuries_regex.match(content)
                        if match:
                            try:
                                start_century, end_century = int(match.group(2)), int(match.group(4))
                            except:
                                logger.debug(f"content for range: {content}")
                                logger.debug(match.groups())
                                raise
                            start_year, end_year = (start_century - 1) * 100, (end_century - 1) * 100 + 99
                            dates = f"{start_year} - {end_year}"

                        try:
                            begin, end = make_datetime(dates)
                        except:
                            begin = end = None
                        if begin or end:
                            record["timespan"] = {
                                "type": "TimeSpan",
                                "begin_of_the_begin": begin if begin else "",
                                "end_of_the_end": end if end else "",
                                "identified_by": [
                                    {
                                        "type": "Name",
                                        "classified_as": [
                                            {
                                                "id": "http://vocab.getty.edu/aat/300404669",
                                                "type": "Type",
                                                "_label": "Display Title",
                                            }
                                        ],
                                        "content": content,
                                    }
                                ],
                            }
                        break
        return record

    def returns_multiple(self, record=None):
        return False

    def should_merge_into(self, base, merge):
        return True

    def should_merge_from(self, base, merge):
        return True

    def fix_identifier(self, identifier):
        return identifier

    def expand_uri(self, identifier):
        return self.namespace + identifier

    def to_plain_string(self, value):
        return str(value) if isinstance(value, etree._ElementUnicodeResult) else value

    def parse_xml(self, xml):
        """The root element of a record's XML: the first match of the
        mapper's `XML_ROOT` in its namespaces (`self.nss`). None when the
        XML has no such element (a redirection record, likely); XML that
        does not parse raises."""
        if "<?xml" in xml:
            # lxml refuses a str with an encoding declaration
            xml = bytes(xml, "utf-8")
        dom = safe_xml.XML(xml)
        try:
            return dom.xpath(self.XML_ROOT, namespaces=self.nss)[0]
        except Exception:
            return None

    def extract_index_data(self, record):
        """From a datacache record, the entries the loader writes to
        per-slice TSV files while loading:

            {"label": [(key, value), ...], "equiv": [...], "diff": [...]}

        Any key may be absent. Default: nothing to index. No mapper
        implements it and nothing reads these files yet; the wikidata and
        viaf loaders still write their own equivs CSVs."""
        return {}

    def get_reference(self, identifier):
        if not self.acquirer:
            self.acquirer = self.config["acquirer"]
        try:
            fetchedrec = self.acquirer.acquire(identifier, reference=True)
        except:
            return None
        if fetchedrec is not None:
            rectype = fetchedrec["data"]["type"]
            crmcls = getattr(model, rectype)
            return crmcls(ident=self.expand_uri(identifier), label=fetchedrec["data"].get("_label", ""))
        else:
            return None

    def _walk_fix_links(self, node, topid):
        if "id" in node and node["id"] != topid:
            uri = self.configs.canonicalize(node["id"])
            if uri != node["id"]:
                if not uri:
                    # print(f"Unsetting bad node id: {node['id']} in {topid}")
                    del node["id"]
                else:
                    node["id"] = uri

        for k, v in node.items():
            if k in ["equivalent", "access_point", "conforms_to"]:
                continue
            if type(v) == list:
                for vi in v:
                    if type(vi) == dict:
                        self._walk_fix_links(vi, topid)
            elif type(v) == dict:
                self._walk_fix_links(v, topid)

    def fix_links(self, record, walk=True):
        if record is not None:
            if "data" in record:
                data = record["data"]
            else:
                data = record
            if "equivalent" in data:
                new_eqs = []
                for eq in data["equivalent"]:
                    if "id" in eq:
                        uri = self.configs.canonicalize(eq["id"])
                        if uri:
                            # ensure type and _label while we're at it
                            neq = {"id": uri}
                            neq["type"] = eq.get("type", data["type"])
                            neq["_label"] = eq.get("_label", data.get("_label", "Equivalent"))
                            new_eqs.append(neq)
                data["equivalent"] = new_eqs
            if walk:
                if "id" in data:
                    self._walk_fix_links(data, data["id"])
                else:
                    event("maps", f"Found record without a URI?? {str(data)[:500]}",
                          failure="no_uri", type=data.get("type"),
                          label=data.get("_label"))
        return record

    def trash_different_from(self, record):
        if self.global_reconciler is None:
            self.global_reconciler = self.configs.results["merged"]["reconciler"]
        try:
            recid = record["data"]["id"]
        except:
            return record
        if "equivalent" in record["data"]:
            hsh = {e["id"]: e for e in record["data"]["equivalent"]}
            diffs = self.global_reconciler.reconcile(recid, "diffs")
            for d in diffs:
                if d in hsh:
                    origin = None
                    find = getattr(self.global_reconciler, "diff_origin", None)
                    if find is not None:
                        try:
                            origin = find(recid, d)
                        except Exception:
                            origin = None
                    event("diffs", f"Removed a different from: {d} from {recid}",
                          conflict="own_id", uri=recid, equivalent=d, origin=origin)
                    record["data"]["equivalent"].remove(hsh[d])
        return record

    def record_fixes_identifier(self, record):
        """The identifier a record's ``<source>:<identifier>`` fixes are
        filed under: the record's (the merged mapper: its YUID's UUID)."""
        return record.get("identifier")

    def resolve_yuid(self, uri, rectype):
        """For ``UNLINK`` on a record whose references are YUIDs (the merged
        mapper's): the YUID of `uri` as a `rectype`, or None. A source's
        references are external URIs, so here always None."""
        return None

    def apply_record_fixes(self, record):
        """Apply the record fixes (docs/artifacts.md, "Record edits") for
        this source's record: those filed under its identifier, and under
        its own URI and its equivalents' for this source or ``*``, of its
        class (`FixesStore.rows_for`), in order. None when a ``DELETE /``
        drops it. The store is read on first use in the process, never in
        ``__init__``; without one nothing is changed."""
        if not record:
            return record
        data = record.get("data")
        if not isinstance(data, dict):
            return record
        store = record_fixes.FixesStore.opened(self.configs)
        if store is None:
            return record
        rows = store.rows_for(self.name, self.record_fixes_identifier(record), data)
        if not rows:
            return record
        resolve = self.resolve_yuid if type(self).resolve_yuid is not Mapper.resolve_yuid else None
        if record_fixes.apply(data, rows, resolve) is None:
            logger.debug(f"{self.name}: {data.get('id')} dropped by a record fix "
                         f"({record_fixes.describe(rows[-1])})")
            return None
        if self.debug:
            for row in rows:
                logger.debug(f"{self.name}: {data.get('id')}: {record_fixes.describe(row)}")
        return record

    def post_mapping(self, record, xformtype=None):
        record = self.fix_links(record)
        if record is None and self.debug:
            logger.error(f"fix_links killed record")
        record = self.trash_different_from(record)
        if record is None and self.debug:
            logger.error(f"trash_different killed record")
        # after trash_different_from: an equivalent known to be something
        # else gives the record no class
        record = self.apply_judgments(record)
        if record is None:
            return None
        # the record rules: on ids and classes the judgments have settled
        record = self.apply_rules(record)
        # last: the curators' fixes win over everything above
        return self.apply_record_fixes(record)

    def apply_rules(self, record):
        """Apply the record rules (docs/artifacts.md, "Record rules") that
        list this source, for the record's class (`rule_tables.RuleSet`), from the
        ``rule_tables`` store: every key they could use read in one
        transaction. The rules are built on first use, never in
        ``__init__``; without any, or without the store, nothing changes."""
        if not record:
            return record
        data = record.get("data")
        if not isinstance(data, dict):
            return record
        rule_set = getattr(self, "_rule_set", None)
        if rule_set is None:
            rule_set = self._rule_set = rule_tables.RuleSet(self.configs, self.name)
        if not rule_set:
            return record
        mine = rule_set.for_class(data.get("type"))
        if not mine:
            return record
        store = rule_tables.TableStore.opened(self.configs)
        if store is None:
            return record
        done = store.apply(mine, data)
        if self.debug:
            for name, what in done:
                logger.debug(f"{self.name}: {data.get('id')}: rule {name}: {what}")
        return record

    def apply_judgments(self, record):
        """Apply the entity judgments (docs/artifacts.md) to the record:
        after `fix_links`, so its ids are canonical, and
        `trash_different_from`; before the record fixes, which still win.
        None when the record is dropped: its own URI is replaced by
        another, or judged to be nothing. Reads the store's entries for the record's ids in one
        transaction (`entity_judgments.record_ids`); a record none of whose ids is
        judged is not changed."""
        if not record:
            return record
        data = record.get("data")
        if not isinstance(data, dict):
            return record
        store = entity_judgments.JudgmentStore.opened(self.configs)
        if store is None:
            return record
        found = store.get_many(entity_judgments.record_ids(data))
        if not found:
            return record
        changed = entity_judgments.apply(data, found)
        if changed is None:
            j = found.get(data.get("id"))
            logger.debug(f"{self.name}: {data.get('id')} dropped: "
                         + (f"replaced by {j['id']}" if j.get("id") else "judged to be nothing")
                         + f" ({', '.join(o.get('artifact', '?') for o in j.get('origin', []))})")
            return None
        if changed["record_class"]:
            logger.debug(f"{self.name}: {data.get('id')} retyped "
                         f"{changed['record_class'][0]} to {changed['record_class'][1]}")
        return record

    def post_reconcile(self, record):
        """A hook after a record is reconciled. Nothing stores what it
        changes, so it changes nothing: the type overrides it used to apply
        are applied as the record is mapped (`apply_judgments`)."""
        return None

    def time_span(self, text, display=True, require_end=False):
        """The TimeSpan of the date in `text`, or None when `make_datetime`
        reads no date from it. `display` keeps the text as the TimeSpan's
        display name; `require_end` also refuses a date read without an
        end. A source whose dates are not text (Wikidata's, which carry a
        precision) overrides this."""
        try:
            begin, end = make_datetime(text)
        except Exception:
            begin = None
        if not begin or (require_end and not end):
            return None
        ts = model.TimeSpan()
        ts.begin_of_the_begin = begin
        ts.end_of_the_end = end
        if display:
            ts.identified_by = vocab.DisplayName(content=text)
        return ts

    def dated_event(self, top, prop, cls, text, display=True, require_end=False):
        """Give `top` an event of class `cls` (a Birth, a Formation, ...) as
        its `prop`, dated by `text` (`time_span`), and return the event;
        None, and `top` untouched, when the text holds no date."""
        ts = self.time_span(text, display=display, require_end=require_end)
        if ts is None:
            return None
        dated = cls()
        dated.timespan = ts
        setattr(top, prop, dated)
        return dated

    def transform(self, record, rectype, reference=False):
        # No op
        # This almost certainly needs to be overridden
        return record


class MultiMapper(Mapper):
    # A mapper that will return a list of extracted records via transform_all
    # Or only the "main" record via transform

    def returns_multiple(self, record=None):
        return True

    def transform_all(self, record):
        return [record]
