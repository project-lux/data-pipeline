"""Artifacts from the Getty vocabularies (docs/artifacts.md).

`ReplacementUris` makes ``getty_replacement_uris.json``: every AAT, ULAN and
TGN id Getty has replaced, with its replacement, as Getty's SPARQL endpoint
returns it (a SPARQL JSON result, ``from`` and ``to``). Nothing reads it
directly: as a member of the entity judgments store each replaced id is the
judgment ``{"id": replacement}`` (`ReplacementUris.judgments`), and every
reference to it names the replacement from the moment it is mapped
(`Mapper.apply_judgments`).

`DistinguishedFrom` makes the AAT, TGN and ULAN different-from pairs from
Getty's "distinguished from" predicates (``gvp:aat2100_distinguished_from``,
``gvp:tgn3001_distinguished_from``, ``gvp:ulan1007_distinguished_from``):
one CSV per predicate, a member of the pairs store (`DistinguishedFrom.pairs`).
"""

import csv
import json
import logging

from .base import ArtifactError, ArtifactGenerator, sparql_json

logger = logging.getLogger("lux_pipeline")

ENDPOINT = "https://vocab.getty.edu/sparql.json"
QUERY = "SELECT ?from ?to WHERE { ?from <http://purl.org/dc/terms/isReplacedBy> ?to }"

GVP = "http://vocab.getty.edu/ontology#"
# Getty's predicates for two of its records that are not the same, per vocabulary
DISTINGUISHED_FROM = {"aat": GVP + "aat2100_distinguished_from",
                      "tgn": GVP + "tgn3001_distinguished_from",
                      "ulan": GVP + "ulan1007_distinguished_from"}
# the header of each file DistinguishedFrom writes (csv_pairs skips it)
PAIR_HEADER = ["from", "to"]


class ReplacementUris(ArtifactGenerator):
    """``{"files": ["getty_replacement_uris.json"]}``, with `endpoint` and
    `query` to use other than Getty's and the replaced-ids query."""

    optional_keys = {"endpoint": ENDPOINT, "query": QUERY, "timeout": 600}

    def generate(self, out_dir):
        files = self.config.get("files") or []
        if len(files) != 1:
            raise ArtifactError(f"{self.name}: ReplacementUris writes one file, not {len(files)}")
        endpoint = self.option("endpoint")
        text, bindings = sparql_json(endpoint, self.option("query"), timeout=self.option("timeout"))
        for b in bindings:
            if "from" not in b or "to" not in b:
                raise ArtifactError(f"{endpoint}: a row without from and to: {b}")
        with open(self.out_path(out_dir, files[0]), "w", encoding="utf-8") as fh:
            fh.write(text)
        logger.info(f"{self.name}: {len(bindings):,} replaced ids from {endpoint}")
        return {files[0]: len(bindings)}

    def judgments(self, files):
        """``(replaced id, {"id": replacement})`` for every row."""
        for path in files.values():
            with open(path, encoding="utf-8") as fh:
                js = json.load(fh)
            for b in js["results"]["bindings"]:
                yield b["from"]["value"], {"id": b["to"]["value"]}


class DistinguishedFrom(ArtifactGenerator):
    """``{"files": [...], "predicates": {file: predicate URI}}``: for each
    file, every pair of Getty ids the predicate joins (`DISTINGUISHED_FROM`),
    asked of `endpoint` (`ENDPOINT`) as ``SELECT ?from ?to``, written as a CSV
    with a ``from,to`` header, sorted, each pair once. A predicate that gives
    no pair, or a row that is not two URIs, is an error: a typo in a
    predicate would otherwise make an empty file. Members of the pairs store
    as different-from pairs, each with its file and line as its origin."""

    required_keys = ("predicates",)
    optional_keys = {"endpoint": ENDPOINT, "timeout": 600}

    @classmethod
    def record_problems(cls, record):
        preds = record.get("predicates")
        files = [f for f in record.get("files") or [] if isinstance(f, str)]
        if preds is None:
            return []
        if not isinstance(preds, dict) or not all(
                isinstance(v, str) and v.startswith("http") for v in preds.values()):
            return ["predicates should be {file: predicate URI}"]
        problems = []
        missing = [f for f in files if f not in preds]
        if missing:
            problems.append(f"predicates has none for {', '.join(missing)}")
        extra = sorted(set(preds) - set(files))
        if extra:
            problems.append(f"predicates names {', '.join(extra)}, not one of its files")
        return problems

    @staticmethod
    def query(predicate):
        return f"SELECT ?from ?to WHERE {{ ?from <{predicate}> ?to }}"

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        endpoint = self.option("endpoint")
        rows = {}
        for rel in self.config.get("files") or []:
            predicate = self.config["predicates"][rel]
            _, bindings = sparql_json(endpoint, self.query(predicate),
                                      timeout=self.option("timeout"))
            pairs = set()
            for b in bindings:
                a, z = b.get("from") or {}, b.get("to") or {}
                if a.get("type") != "uri" or z.get("type") != "uri":
                    raise ArtifactError(f"{endpoint}: {predicate}: a row that is not two URIs: {b}")
                pairs.add((a["value"], z["value"]))
            if not pairs:
                raise ArtifactError(f"{self.name}: {endpoint} has no pair for {predicate}; is the "
                                    f"predicate right?")
            with open(self.out_path(out_dir, rel), "w", newline="", encoding="utf-8") as fh:
                w = csv.writer(fh)
                w.writerow(PAIR_HEADER)
                w.writerows(sorted(pairs))
            rows[rel] = len(pairs)
            logger.info(f"{self.name}: {rel}: {len(pairs):,} pairs for {predicate}")
        return rows

    def pairs(self, files):
        """Every pair as different-from, its origin ``{"file", "line"}``."""
        from .pairs import csv_pairs
        for rel, path in files.items():
            for n, a, b, _ in csv_pairs(path):
                yield "diffs", a, b, {"file": rel, "line": n}
