"""Generators the artifact tests configure (tests/test_artifacts.py). Not a
test module: a record's generatorClass names these by module path, which
works because pytest puts tests/ on sys.path."""

from lux_pipeline.artifacts.base import ArtifactGenerator


class Lines(ArtifactGenerator):
    """Writes each of the record's files with `rows` lines (``<file> <n>``);
    `fail` raises after writing them."""

    required_keys = ("rows",)
    optional_keys = {"fail": False}

    def generate(self, out_dir):
        out = {}
        for rel in self.config["files"]:
            with open(self.out_path(out_dir, rel), "w") as fh:
                for n in range(self.config["rows"]):
                    fh.write(f"{rel} {n}\n")
            out[rel] = self.config["rows"]
        if self.option("fail"):
            raise RuntimeError("the generator failed")
        return out


class FromWikidata(Lines):
    needs_sources = ("wikidata",)


class Lines2(Lines):
    """Lines under another name: a changed generatorClass."""


from lux_pipeline.process.base.downloader import BaseDownloader


class SplashDownloader(BaseDownloader):
    """Finds the real URL in the JSON at the record's `splash` (as the ror
    and orcid downloaders find theirs on Zenodo or figshare)."""

    def get_urls(self, type="all"):
        real = self.fetch_json(self.config["splash"])["url"]
        return [{"url": real, "path": self.resolve_path(self.config["files"][0])}]


import json


class Judged(ArtifactGenerator):
    """A member of the entity judgments store: writes the record's
    `judgments` (``[[uri, judgment], ...]``) to its one file, and gives them
    back as `judgments`."""

    required_keys = ("judgments",)

    def generate(self, out_dir):
        rel = self.config["files"][0]
        with open(self.out_path(out_dir, rel), "w") as fh:
            json.dump(self.config["judgments"], fh)
        return {rel: len(self.config["judgments"])}

    def judgments(self, files):
        for path in files.values():
            with open(path) as fh:
                for uri, judgment in json.load(fh):
                    yield uri, judgment


class Fixed(ArtifactGenerator):
    """A member of the record fixes store: writes the record's `rows`
    (``[row, ...]``) to its one file, and gives them back as `fix_rows`,
    each with ``origin`` ``{"row": n}``."""

    required_keys = ("rows",)

    def generate(self, out_dir):
        rel = self.config["files"][0]
        with open(self.out_path(out_dir, rel), "w") as fh:
            json.dump(self.config["rows"], fh)
        return {rel: len(self.config["rows"])}

    def fix_rows(self, files):
        for path in files.values():
            with open(path) as fh:
                for n, row in enumerate(json.load(fh), 1):
                    yield {"origin": {"row": n}, **row}


from lux_pipeline.artifacts.base import ArtifactError


class JudgedDown(Judged):
    """Judged whose service is down: `generate` fails, but a file published
    as a stand-in is read by `judgments` as Judged's own."""

    required_keys = ()

    def generate(self, out_dir):
        raise ArtifactError("https://vocab.example/sparql answered 499: Service temporarily degraded")


class Tabled(ArtifactGenerator):
    """A member of the rule tables store: writes the record's `rows`
    (``[[table, key, value], ...]``) to its one file, and gives them back as
    `table_rows`, each with ``origin`` ``{"row": n}``."""

    required_keys = ("rows",)

    def generate(self, out_dir):
        rel = self.config["files"][0]
        with open(self.out_path(out_dir, rel), "w") as fh:
            json.dump(self.config["rows"], fh)
        return {rel: len(self.config["rows"])}

    def table_rows(self, files):
        for path in files.values():
            with open(path) as fh:
                for n, (table, key, value) in enumerate(json.load(fh), 1):
                    yield table, key, value, {"row": n}


class Reader(Lines):
    """Reads its inputs: writes its one file with each input's files'
    lines, in the record's order, after a line naming the input."""

    required_keys = ()

    def generate(self, out_dir):
        rel = self.config["files"][0]
        n = 0
        with open(self.out_path(out_dir, rel), "w") as fh:
            for name, files in self.inputs.items():
                fh.write(f"{name}\n")
                for path in files.values():
                    with open(path) as src:
                        for line in src:
                            fh.write(line)
                            n += 1
        if self.option("fail"):
            raise RuntimeError("the generator failed")
        return {rel: n}


from lux_pipeline.artifacts.ai import AiProcessor


class SameAsLinks(AiProcessor):
    """A processor feeding the pairs store: each ``{"relation": "sameAs",
    "other": uri}`` value an equivs pair of its subject and `other`."""

    def pairs(self, store):
        for subject, values in self.items(store):
            for v in values:
                if v["value"].get("relation") == "sameAs":
                    yield ("equivs", subject, v["value"]["other"], self.origin(v))
