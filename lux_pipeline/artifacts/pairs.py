"""Files of pairs as members of the ``pairs`` store (docs/artifacts.md,
"Pairs").

`csv_pairs` reads a CSV of pairs: the first two cells of each line, a
first line that is not two URIs (a header, ``s,o``) skipped. The sheet's
Same As and Different From tabs (`artifacts.sheets.SheetArtifact.pairs`)
and every `PairFile` are read with it.

`PairFile` is the stopgap for a file of pairs made outside the pipeline
(an LLM run, a file a person made) until it has a generator of its own.
`SparqlPairs` asks a SPARQL endpoint for them instead (Wikidata's
different-from pairs). Making it copies the file from ``data_dir`` into the artifacts, so the
store is built from a copy the manifest describes (size, md5, rows, and in
``from`` the file it was copied from, its md5 and the record's ``note``)::

    {"name": "yul_wiki_recon", "type": "artifact",
     "generatorClass": "lux_pipeline.artifacts.pairs.PairFile",
     "relation": "sameAs",
     "files": ["sameAs/yul-wiki-recon.csv"],
     "note": "YUL nodes reconciled to Wikidata, a run of 2024",
     "maxAgeDays": null}

``relation`` is ``sameAs`` or ``differentFrom``, for every file of the
record. Each file is copied from ``<data_dir>/<file>``, or from where
``from`` says (``{file: path}``): a path relative to ``data_dir``, an
absolute one, or ``package:<package>/<path>``, a file kept in the codebase
(`package_path`; ``yul-wiki-recon.csv``, curated by hand and not to be made
again, is ``package:lux_pipeline.sources.yale.library/data/yul-wiki-recon.csv``).
Copy a new version there and ``lux artifact --type <name>`` makes it again,
and its stores after it; until then the artifact is stale (a warning:
`PairFile.changed`).
"""

import csv
import gzip
import importlib.util
import logging
import os
import re
import shutil

from .base import ArtifactError, ArtifactGenerator, sparql_tsv, tsv_iri
from .cache import md5_file
from .download import Download
from .stores import RELATIONS

logger = logging.getLogger("lux_pipeline")

PACKAGE = "package:"


def package_path(spec):
    """The file ``package:<package>/<path>`` names: `path` under the
    directory of the (namespace) package, wherever it is installed. An
    `ArtifactError` when the package cannot be found."""
    pkg, _, rel = spec[len(PACKAGE):].partition("/")
    if not pkg or not rel:
        raise ArtifactError(f"{spec}: a package file is package:<package>/<path>")
    try:
        found = importlib.util.find_spec(pkg)
    except (ImportError, ValueError) as e:
        raise ArtifactError(f"{spec}: no package {pkg}: {e}")
    places = list(getattr(found, "submodule_search_locations", None) or []) if found else []
    if not places:
        raise ArtifactError(f"{spec}: no package {pkg}")
    for place in places:
        path = os.path.join(place, rel)
        if os.path.isfile(path):
            return path
    return os.path.join(places[0], rel)


def is_uri(text):
    return isinstance(text, str) and text.strip().startswith("http")


def csv_pairs(path):
    """Yield ``(line, a, b, rest)`` for each line of the CSV at `path` with
    any text: its first two cells (``""`` for a cell it lacks; the store
    says what is wrong with them) and its later cells (labels, scores, the
    sheet's row). A first line neither of whose first two cells is a URI
    is a header, skipped."""
    with open(path, newline="", encoding="utf-8") as fh:
        for n, row in enumerate(csv.reader(fh), 1):
            if not any(c.strip() for c in row):
                continue
            a = row[0].strip() if row else ""
            b = row[1].strip() if len(row) > 1 else ""
            if n == 1 and not is_uri(a) and not is_uri(b):
                continue
            yield n, a, b, row[2:]


def count_pairs(path):
    """The lines of pairs `csv_pairs` gives for the file at `path`."""
    return sum(1 for _ in csv_pairs(path))


class PairFile(ArtifactGenerator):
    """A file of pairs made outside the pipeline, copied in from
    ``data_dir`` (module docstring)."""

    required_keys = ("relation",)
    optional_keys = {"from": None, "note": None}

    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self.made_from = None

    @classmethod
    def record_problems(cls, record):
        problems = relation_problems(record)
        frm = record.get("from")
        files = record.get("files") or []
        if frm is not None:
            if not isinstance(frm, dict) or not all(isinstance(v, str) and v for v in frm.values()):
                problems.append("from should be {file: path}, each path relative to data_dir, "
                                "absolute, or package:<package>/<path>")
            else:
                extra = sorted(set(frm) - set(files))
                if extra:
                    problems.append(f"from names {', '.join(extra)}, not one of its files")
                for v in frm.values():
                    if v.startswith(PACKAGE):
                        try:
                            if not os.path.isfile(package_path(v)):
                                problems.append(f"from: {v} is not in the codebase")
                        except ArtifactError as e:
                            problems.append(f"from: {e}")
        bad = [f for f in files if isinstance(f, str) and not f.endswith(".csv")]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a .csv; PairFile copies CSVs of pairs")
        return problems

    def which(self):
        return relation_which(self.name, self.config.get("relation"))

    def source_path(self, rel):
        """Where file `rel` is copied from."""
        frm = (self.option("from") or {}).get(rel) or rel
        if frm.startswith(PACKAGE):
            return package_path(frm)
        return frm if os.path.isabs(frm) else os.path.join(self.configs.data_dir, frm)

    def changed(self, entry):
        """A file copied in whose source is gone, or differs from the copy
        (by md5), since the artifact was made."""
        made = ((entry or {}).get("from") or {}).get("files") or {}
        for rel in self.config.get("files") or []:
            md5 = (made.get(rel) or {}).get("md5")
            if md5 is None:
                continue
            src = self.source_path(rel)
            if not os.path.isfile(src):
                return f"{src}, which {rel} is copied from, is gone"
            if md5_file(src) != md5:
                return f"{src} changed since {rel} was copied from it"
        return None

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        self.which()
        rows = {}
        made_from = {}
        for rel in self.config.get("files") or []:
            src = self.source_path(rel)
            if not os.path.isfile(src):
                raise ArtifactError(f"{self.name}: {src} does not exist; put the file there, or "
                                    f"say where it is with the record's from")
            dest = self.out_path(out_dir, rel)
            shutil.copyfile(src, dest)
            rows[rel] = count_pairs(dest)
            made_from[rel] = {"path": src, "md5": md5_file(dest)}
            logger.info(f"{self.name}: {rel}: {rows[rel]:,} pairs from {src}")
        self.made_from = {"files": made_from}
        if self.option("note"):
            self.made_from["note"] = self.option("note")
        return rows

    def pairs(self, files):
        return file_pairs(self.which(), files)


def relation_which(name, rel):
    """The store's database for a record's ``relation`` (`RELATIONS`)."""
    if rel not in RELATIONS:
        raise ArtifactError(f"{name}: relation is {rel!r}, not one of {', '.join(RELATIONS)}")
    return RELATIONS[rel]


def relation_problems(record):
    rel = record.get("relation")
    if rel is not None and rel not in RELATIONS:
        return [f"relation is {rel!r}, not one of {', '.join(RELATIONS)}"]
    return []


def file_pairs(which, files):
    """Every pair in the CSVs `files` ({file: path}) as `which`, its origin
    its line (and its file, when there are several)."""
    several = len(files) > 1
    for rel, path in files.items():
        for n, a, b, _ in csv_pairs(path):
            yield which, a, b, ({"file": rel, "line": n} if several else {"line": n})


PAIR_HEADER = ["from", "to"]


class SparqlPairs(ArtifactGenerator):
    """Pairs a SPARQL endpoint gives, a file per query::

        {"name": "wikidata_differents", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.pairs.SparqlPairs",
         "relation": "differentFrom",
         "files": ["differentFrom/wikidata.csv"],
         "endpoint": "https://query-next.wikidata.org/sparql",
         "queries": {"differentFrom/wikidata.csv":
                     "SELECT ?from ?to WHERE { ?from <...P1889> ?to }"}}

    Each query selects ``?from`` and ``?to``; the answer is fetched as TSV,
    streamed to disk (`sparql_tsv`), and written as a ``from,to`` CSV,
    sorted, each pair once whichever way round it came (both relations go
    both ways). A row that is not two IRIs (a literal, Wikidata's unknown
    value) is left out with a warning; better, the query filters them. A
    query that gives no pair is an error: a mistake in it would otherwise
    make an empty file. Members of the pairs store as ``relation``, each
    pair's origin its file and line."""

    required_keys = ("relation", "endpoint", "queries")
    optional_keys = {"timeout": 600, "note": None}
    row_kind = "IRIs"

    @classmethod
    def record_problems(cls, record):
        problems = relation_problems(record)
        queries = record.get("queries")
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        if queries is None:
            return problems
        if not isinstance(queries, dict) or not all(
                isinstance(q, str) and "?from" in q and "?to" in q for q in queries.values()):
            return problems + ["queries should be {file: SPARQL query selecting ?from and ?to}"]
        missing = [f for f in files if f not in queries]
        if missing:
            problems.append(f"queries has none for {', '.join(missing)}")
        extra = sorted(set(queries) - set(files))
        if extra:
            problems.append(f"queries names {', '.join(extra)}, not one of its files")
        bad = [f for f in files if not f.endswith(".csv")]
        if bad:
            problems.append(f"files: {', '.join(bad)} is not a .csv; SparqlPairs writes CSVs of "
                            f"pairs")
        return problems

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        relation_which(self.name, self.config.get("relation"))
        endpoint = self.option("endpoint")
        rows = {}
        for rel in self.config.get("files") or []:
            dest = self.out_path(out_dir, rel)
            pairs = self.ask(endpoint, self.query_for(rel), dest + ".tsv", rel,
                             self.value_for(rel))
            with open(dest, "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(PAIR_HEADER)
                w.writerows(sorted(pairs))
            rows[rel] = len(pairs)
            logger.info(f"{self.name}: {rel}: {len(pairs):,} pairs from {endpoint}")
        self.made_from = {"endpoint": endpoint}
        if self.option("note"):
            self.made_from["note"] = self.option("note")
        return rows

    def query_for(self, rel):
        """The query that gives file `rel`'s pairs."""
        return self.config["queries"][rel]

    def value_for(self, rel):
        """What makes a cell of `rel`'s answer a URI (None: left out)."""
        return tsv_iri

    def ask(self, endpoint, query, tsv, rel, value=tsv_iri):
        """The set of pairs `query` gives, each ``(a, b)`` with ``a < b``:
        each cell made a URI by `value` (default: the IRI it holds), a row
        it makes None of left out."""
        try:
            names = sparql_tsv(endpoint, query, tsv, timeout=self.option("timeout"))
            if "from" not in names or "to" not in names:
                raise ArtifactError(f"{self.name}: {rel}: the answer has {', '.join(names)}, "
                                    f"not from and to")
            i, j = names.index("from"), names.index("to")
            pairs, skipped, example = set(), 0, None
            with open(tsv, encoding="utf-8") as fh:
                next(fh)
                for line in fh:
                    cells = line.rstrip("\r\n").split("\t")
                    a = value(cells[i]) if len(cells) > i else None
                    b = value(cells[j]) if len(cells) > j else None
                    if a is None or b is None:
                        skipped += 1
                        example = example or line.strip()
                        continue
                    if a != b:
                        pairs.add((a, b) if a < b else (b, a))
        finally:
            if os.path.exists(tsv):
                os.remove(tsv)
        if skipped:
            logger.warning(f"{self.name}: {rel}: {skipped:,} rows not two {self.row_kind} left "
                           f"out (the first: {example[:200]})")
        if not pairs:
            raise ArtifactError(f"{self.name}: {endpoint} gives no pair for {rel}; is the query "
                                f"right?")
        return pairs

    def pairs(self, files):
        return file_pairs(relation_which(self.name, self.config.get("relation")), files)



# --- pairs in downloaded N-Triples --------------------------------------------------------------

# an N-Triples line whose object is an IRI: subject, predicate, object
NT_TRIPLE = re.compile(r"^\s*<([^>]*)>\s+<([^>]*)>\s+<([^>]*)>\s*\.\s*$")


def nt_triples(path):
    """Yield ``(line, subject, predicate, object)`` for each line of the
    N-Triples file at `path` (gzipped or not) whose object is an IRI."""
    opener = gzip.open if str(path).endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8", errors="replace") as fh:
        for n, line in enumerate(fh, 1):
            m = NT_TRIPLE.match(line)
            if m:
                yield (n, *m.groups())


class NtPairs(Download):
    """Downloaded N-Triples files whose links are pairs (DNB's subject
    mappings: GND to LCSH and RAMEAU, the old ``macs.nt``, and GND to
    BNE)::

        {"name": "dnb_mappings", "type": "artifact",
         "generatorClass": "lux_pipeline.artifacts.pairs.NtPairs",
         "files": ["dnb/mapping-authorities-gnd-lcsh-ram_lds.nt.gz"],
         "input_files": {"records": [{"url": "https://data.dnb.de/opendata/mapping-authorities-gnd-lcsh-ram_lds.nt.gz",
                                      "path": "dnb/mapping-authorities-gnd-lcsh-ram_lds.nt.gz"}]},
         "relations": {"http://www.w3.org/2004/02/skos/core#closeMatch": "sameAs",
                       "http://www.w3.org/2004/02/skos/core#exactMatch": "sameAs"}}

    Made as `Download` makes any downloaded artifact. A member of the pairs
    store: every triple whose predicate ``relations`` names is a pair of
    its relation (``sameAs`` or ``differentFrom``), its origin the file and
    line; other triples (labels, notes) are passed over. An IRI with
    whitespace in it is not one (DNB's file has a few,
    ``https://data.bnf.fr/ ark:/…``): its triple is left out with a warning
    here, not listed as a bad pair, since nobody here can correct it."""

    required_keys = ("relations",)
    optional_keys = {**Download.optional_keys, "note": None}

    @classmethod
    def record_problems(cls, record):
        rels = record.get("relations")
        if rels is None:
            return []
        if not isinstance(rels, dict) or not rels or not all(
                isinstance(k, str) and k.startswith("http") for k in rels):
            return ["relations should be {predicate URI: sameAs or differentFrom}"]
        return [f"relations: {k} is {v!r}, not one of {', '.join(RELATIONS)}"
                for k, v in rels.items() if v not in RELATIONS]

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        rows = super().generate(out_dir)
        if self.option("note"):
            self.made_from = {"note": self.option("note")}
        return rows

    def pairs(self, files):
        which = {p: relation_which(self.name, r) for p, r in self.config["relations"].items()}
        several = len(files) > 1
        for rel, path in files.items():
            spaced = []
            for n, s, p, o in nt_triples(path):
                if p not in which:
                    continue
                if any(c.isspace() for c in s + o):
                    spaced.append(n)
                    continue
                yield which[p], s, o, ({"file": rel, "line": n} if several else {"line": n})
            if spaced:
                logger.warning(f"{self.name}: {rel}: {len(spaced)} triples with whitespace in an "
                               f"IRI left out (lines {', '.join(map(str, spaced[:10]))})")
