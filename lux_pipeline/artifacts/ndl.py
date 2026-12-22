"""The ``ndl_subject_redirects`` artifact: NDL (Japan) subject headings
that are named as if they were name authorities.

NDL's names (``http://id.ndl.go.jp/auth/ndlna/<id>``) and its subject
headings (``.../ndlsh/<id>``) share no id, and its web site redirects from
the wrong one. Wikidata has one property for both (P349), so its URI is
always made the ``ndlna`` one, and nothing in the id says which it is
(issue #12).

`SubjectRedirects` lists the ids the subjects source (``japansh``) has
loaded and, as a member of ``entity_judgments``, replaces each one's
``ndlna`` URI with its ``ndlsh`` URI in every record that is mapped,
whichever source named it. An id it does not have stays a name.
"""

import csv
import logging

from .base import ArtifactError, ArtifactGenerator

logger = logging.getLogger("lux_pipeline")

NAMES = "http://id.ndl.go.jp/auth/ndlna/"


class SubjectRedirects(ArtifactGenerator):
    """``{"files": ["ndl_subject_redirects.csv"], "sources": ["japansh"]}``:
    ``from,to`` for each id in the `subjects` source's datacache, from its
    URI under `names` (the name authorities' namespace) to its own."""

    optional_keys = {"subjects": "japansh", "names": NAMES, "note": None}
    needs_sources = ("japansh",)

    @classmethod
    def record_problems(cls, record):
        problems = super().record_problems(record)
        files = record.get("files") or []
        if len(files) != 1 or not str(files[0]).endswith(".csv"):
            problems.append("files: SubjectRedirects writes one .csv")
        return problems

    def generate(self, out_dir):
        problems = self.record_problems(self.config)
        if problems:
            raise ArtifactError(f"{self.name}: {'; '.join(problems)}")
        source = self.option("subjects")
        if source not in self.sources:
            raise ArtifactError(f"{self.name}: source {source} is not in the record's sources")
        namespace = self.sources[source]["namespace"]
        names = self.option("names")
        idents = sorted(set(self.configs.artifacts_cache.datacache(source).iter_keys()))
        if not idents:
            raise ArtifactError(f"{self.name}: {source} has no records")
        rel = self.config["files"][0]
        with open(self.out_path(out_dir, rel), "w", newline="", encoding="utf-8") as fh:
            out = csv.writer(fh)
            out.writerow(["from", "to"])
            out.writerows((names + i, namespace + i) for i in idents)
        logger.info(f"{self.name}: {len(idents):,} subject headings from {source}")
        return {rel: len(idents)}

    def judgments(self, files):
        """``(names URI, {"id": subjects URI})`` for every row."""
        for path in files.values():
            with open(path, newline="", encoding="utf-8") as fh:
                rows = csv.reader(fh)
                next(rows, None)
                for frm, to in rows:
                    yield frm, {"id": to, "origin": {"line": rows.line_num}}
