"""The ``periods_by_name`` artifact: LCSH's period components, resolved to
period records, and the period records that are one period
(docs/artifacts.md, "Record rules").

An LCSH heading such as ``France--History--1789-1799`` lists its components;
its period, a blank node (``madsrdf:Temporal``) with only a label, has no
URI. The LCSH mapper maps it as a placeholder and the ``PeriodComponents``
rule (`lux_pipeline.artifacts.rules.periods`) gives it a URI from the table this
artifact makes, keyed by the label as LCSH writes it (stripped and
lower-cased, `artifacts.rules.periods.period_key`).

`PeriodsByName` makes it from two datacaches, the library's (``ils``) and
LCSH's (``lcsh``):

* the library's Period records, each by its primary name;
* LCSH's period labels, the ``madsrdf:Temporal`` blank nodes of its
  headings' component lists, and its own period records (a record whose
  type is ``madsrdf:Temporal``, such as ``sh2002012453`` "10th century").

Every name is read into the span it says (`process.utils.period_spans`,
``1800-1900`` = ``19th century``), else kept as written, cleaned
(`period_spans.name_key`). Names with one key are one period:

* the table (the ``.json`` file, ``{label: URI}``) gives each LCSH label the
  first (lowest) URI of the library's records with its key, else the LCSH
  period record's; a label nothing has is not in it, and the rule leaves that
  component out;
* the pairs (the ``.csv`` file, ``from,to,key``) make the records with one
  key ``equivs``: the first library record's URI with each of the others and
  each LCSH period record with that key, so they reconcile together.

Only labels LCSH uses are keys, so a library record named "New York" typed
Period never becomes one. A member of ``rule_tables`` (`table_rows`) and of
``pairs`` (`pairs`).
"""

import collections
import csv
import json
import logging

from lux_pipeline.process.utils.period_spans import name_key, show
from lux_pipeline.artifacts.rules.periods import period_key

from .base import ArtifactError, ArtifactGenerator
from .pairs import file_pairs

logger = logging.getLogger("lux_pipeline")

# the AAT term a Linked Art name is classified as when it is the primary one
PRIMARY_NAME = "http://vocab.getty.edu/aat/300404670"
TEMPORAL = "madsrdf:Temporal"


def primary_name(record):
    """A Linked Art record's primary name, else its ``_label``, else ''."""
    for name in record.get("identified_by") or []:
        if not isinstance(name, dict) or name.get("type") != "Name":
            continue
        if any(isinstance(c, dict) and c.get("id") == PRIMARY_NAME
               for c in name.get("classified_as") or []):
            content = name.get("content")
            if isinstance(content, str) and content.strip():
                return content
    label = record.get("_label")
    return label if isinstance(label, str) else ""


def mads_label(node):
    """A MADS node's ``madsrdf:authoritativeLabel`` as text, as the LCSH
    mapper reads it ('' when it has none)."""
    lbl = node.get("madsrdf:authoritativeLabel", "")
    if isinstance(lbl, list):
        lbl = lbl[0] if lbl else ""
    if isinstance(lbl, dict):
        lbl = lbl.get("@value", "")
    return lbl if isinstance(lbl, str) else ""


def mads_types(node):
    typ = node.get("@type") or []
    return [typ] if isinstance(typ, str) else list(typ)


def lcsh_periods(data, top_uri):
    """``(component labels, own label)`` of one LCSH record (its datacache
    ``data``, a JSON-LD ``@graph`` or ``value``): the labels of its
    headings' ``madsrdf:Temporal`` blank components, and its own label when
    the record is itself a period (else None)."""
    graph = data.get("@graph") or data.get("value") or []
    if isinstance(graph, dict):
        graph = [graph]
    nodes = {n.get("@id"): n for n in graph if isinstance(n, dict)}
    top = nodes.get(top_uri)
    if top is None:
        return [], None
    comps = top.get("madsrdf:componentList") or []
    if isinstance(comps, dict):
        comps = comps.get("@list") or []
    labels = []
    for c in comps if isinstance(comps, list) else []:
        if not isinstance(c, dict) or not str(c.get("@id", "")).startswith("_"):
            continue
        node = nodes.get(c["@id"], c)
        if TEMPORAL in mads_types(node):
            labels.append(mads_label(node))
    own = mads_label(top) if TEMPORAL in mads_types(top) else None
    return labels, own


class PeriodsByName(ArtifactGenerator):
    """``{"files": ["periods_by_name.json", "sameAs/periods.csv"],
    "sources": ["ils", "lcsh"]}``: the table (the ``.json`` file) and the
    pairs (the ``.csv`` file) from the `library` and `subjects` sources'
    datacaches (module docstring); `table` names the rule table."""

    # note: a remark for people reading the record, read by nothing
    optional_keys = {"library": "ils", "subjects": "lcsh", "table": "periods_by_name", "note": None}
    needs_sources = ("ils", "lcsh")

    @classmethod
    def record_problems(cls, record):
        problems = super().record_problems(record)
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        if len([f for f in files if f.endswith(".json")]) != 1 or \
                len([f for f in files if f.endswith(".csv")]) != 1 or len(files) != 2:
            problems.append("files should be one .json (the table) and one .csv (the pairs)")
        return problems

    def _files(self):
        files = self.config.get("files") or []
        table = [f for f in files if f.endswith(".json")]
        pairs = [f for f in files if f.endswith(".csv")]
        if len(table) != 1 or len(pairs) != 1 or len(files) != 2:
            raise ArtifactError(f"{self.name}: files should be one .json (the table) and one "
                                f".csv (the pairs), not {files}")
        return table[0], pairs[0]

    def _datacache(self, source):
        if source not in self.sources:
            raise ArtifactError(f"{self.name}: source {source} is not in the record's sources")
        return self.configs.artifacts_cache.datacache(source)

    def _canonical(self, uri):
        return self.configs.canonicalize(uri) if isinstance(uri, str) else None

    def read_library(self):
        """``{key: [URI, ...]}`` of the library's Period records."""
        source = self.option("library")
        namespace = self.sources[source].get("namespace", "") if source in self.sources else ""
        keys = collections.defaultdict(set)
        read = no_uri = no_name = 0
        for row in self._datacache(source).iter_records_type("Period"):
            read += 1
            data = row.get("data") or {}
            uri = self._canonical(data.get("id") or f"{namespace}{row.get('identifier')}")
            if not uri:
                no_uri += 1
                continue
            key = name_key(primary_name(data))
            if key is None:
                no_name += 1
                continue
            keys[key].add(uri)
        logger.info(f"{self.name}: {read:,} {source} Period records"
                    + (f", {no_uri} with no URI it can use" if no_uri else "")
                    + (f", {no_name} with no name" if no_name else ""))
        return {k: sorted(v) for k, v in keys.items()}

    def read_subjects(self):
        """``(label uses, {key: [URI, ...]})``: how often each period label
        is a component, and the subject source's own period records."""
        source = self.option("subjects")
        namespace = self.sources[source].get("namespace", "") if source in self.sources else ""
        uses = collections.Counter()
        records = collections.defaultdict(set)
        read = 0
        for row in self._datacache(source).iter_records():
            read += 1
            data = row.get("data")
            if not isinstance(data, dict):
                continue
            ident = row.get("identifier")
            labels, own = lcsh_periods(data, f"{namespace}{ident}")
            for label in labels:
                if label.strip():
                    uses[label] += 1
            if own is not None:
                uri = self._canonical(f"{namespace}{ident}")
                key = name_key(own)
                if uri and key is not None:
                    records[key].add(uri)
        logger.info(f"{self.name}: {read:,} {source} records, {sum(uses.values()):,} period "
                    f"components ({len(uses):,} labels), "
                    f"{sum(len(v) for v in records.values())} period records")
        return uses, {k: sorted(v) for k, v in records.items()}

    def generate(self, out_dir):
        table_rel, pairs_rel = self._files()
        library = self.read_library()
        uses, subjects = self.read_subjects()

        table = {}
        found = collections.Counter()
        missing = collections.Counter()
        for label, n in uses.items():
            key = name_key(label)
            uris = library.get(key) or subjects.get(key)
            if not uris:
                missing[label] += n
                continue
            found["library" if key in library else "subjects"] += n
            table.setdefault(period_key(label), uris[0])
        with open(self.out_path(out_dir, table_rel), "w", encoding="utf-8") as fh:
            json.dump(dict(sorted(table.items())), fh, ensure_ascii=False, indent=2)

        pairs = []
        for key in sorted(set(library) | set(subjects), key=repr):
            uris = library.get(key, []) + [u for u in subjects.get(key, []) if u not in library.get(key, [])]
            for other in uris[1:]:
                pairs.append((uris[0], other, show(key)))
        with open(self.out_path(out_dir, pairs_rel), "w", newline="", encoding="utf-8") as fh:
            out = csv.writer(fh)
            out.writerow(["from", "to", "key"])
            out.writerows(pairs)

        total = sum(uses.values()) or 1
        logger.info(f"{self.name}: {len(table):,} labels in the table; component uses found "
                    f"{found['library']:,} in the library's records, {found['subjects']:,} in the "
                    f"subjects' own, {sum(missing.values()):,} ({sum(missing.values()) / total:.1%}) "
                    f"found in neither, so left out; {len(pairs):,} pairs of records with one key")
        if missing:
            logger.info(f"{self.name}: most used labels found in neither: "
                        + "; ".join(f"{l!r} ({n})" for l, n in missing.most_common(10)))
        return {table_rel: len(table), pairs_rel: len(pairs)}

    # --- as a member of rule_tables and pairs ------------------------------------------

    def table_rows(self, files):
        """``(table, label, URI, {"entry": n})`` for every entry of the table."""
        table_rel, _ = self._files()
        with open(files[table_rel], encoding="utf-8") as fh:
            data = json.load(fh)
        for n, (key, value) in enumerate(data.items(), 1):
            yield self.option("table"), key, value, {"entry": n}

    def pairs(self, files):
        """Every pair as ``equivs``, its origin its line."""
        _, pairs_rel = self._files()
        return file_pairs("equivs", {pairs_rel: files[pairs_rel]})
