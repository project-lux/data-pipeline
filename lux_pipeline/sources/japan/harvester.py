"""NDL's names kept up to date from its weekly files: the records added,
changed and deleted in a week, as MARC (`loader.NameRecord` reads both these
and the whole file). A page of NDL's web site lists a year of them."""

import io
import logging
import re
import zipfile
from urllib.parse import urljoin

from lux_pipeline.process.base.downloader import USER_AGENT
from lux_pipeline.process.base.harvester import HarvestProtocol, OwnFeedHarvester
from lux_pipeline.process.utils import marc

from .loader import NameRecord

logger = logging.getLogger("lux_pipeline")


class JapanProtocol(HarvestProtocol):
    """The changes in the weekly files that the datacache does not have.

    The files are read newest first, and a record's newest change is the one
    that counts, so one added in one week and deleted in a later one is never
    stored. The first file with nothing new ends it: it and those before it
    are in the datacache. A row's ``record_time`` is NDL's own time of
    change, from the loader too, so there is no time of the last harvest to
    keep.

    The changes are made oldest file first, once every file is read: a
    harvest that is stopped goes on where it was, and one that cannot read a
    file changes nothing."""

    PAGE = "https://www.ndl.go.jp/data/data_service/jnb_product"
    FILE = re.compile(r"""href=["']([^"']*/jma([0-9]{6})\.zip)["']""")

    def __init__(self, config):
        super().__init__(config)
        self.page_url = self.PAGE
        self.session.headers["User-Agent"] = USER_AGENT

    def set_endpoint(self, url):
        self.page_url = url

    def get(self, url):
        resp = self.session.get(url, timeout=(10, 120))
        resp.raise_for_status()
        return resp

    def files(self):
        """The weekly files' URLs, newest first."""
        found = {number: urljoin(self.page_url, href)
                 for href, number in self.FILE.findall(self.get(self.page_url).text)}
        if not found:
            raise ValueError(f"{self.prefix}: no weekly file (jma<year><week>.zip) is linked "
                             f"from {self.page_url}")
        return [found[number] for number in sorted(found, reverse=True)]

    def records(self, url):
        """Each (status, record as NDL's JSON) of one weekly file."""
        with zipfile.ZipFile(io.BytesIO(self.get(url).content)) as zh:
            for name in zh.namelist():
                if name.endswith(".dat"):
                    with zh.open(name) as fh:
                        for raw in marc.records(fh):
                            record = marc.MarcRecord(raw)
                            data = NameRecord(record, self.namespace).json()
                            if data is not None and data.get("modified"):
                                yield record.status, data

    def changes(self, url, seen):
        """What one file changes; `seen` is the identifiers of the newer
        files, and gets this one's."""
        found = {}
        for status, data in self.records(url):
            ident = data["uri"][len(self.namespace):]
            if ident not in seen:
                found[ident] = (status, data)
        seen.update(found)
        held = self.datacache.metadata_multi(list(found), "record_time")
        out = []
        for ident, (status, data) in found.items():
            when = data["modified"]
            if status == "d":
                if ident in held:
                    out.append(("delete", ident, None, when))
            elif ident not in held or when > held[ident].isoformat():
                record = {"identifier": ident, "data": data, "source": self.prefix}
                out.append(("update", ident, record, when))
        return out

    def crawl(self, last_harvest=None, refsonly=False):
        """As every protocol's, but always with the records (`refsonly`):
        the file has them."""
        self.prepare(last_harvest)
        if self.datacache.latest().startswith("0000"):
            logger.warning(f"{self.prefix}: nothing is loaded, and the weekly files are only "
                           f"changes: load the whole file first")
            return
        files, seen, weeks = self.files(), set(), []
        for url in files:
            changes = self.changes(url, seen)
            logger.info(f"{self.prefix}: {url.rsplit('/', 1)[-1]}: {len(changes):,} changes")
            if not changes:
                break
            weeks.append(changes)
        else:
            logger.warning(f"{self.prefix}: even the oldest file listed has changes the datacache "
                           f"did not: if what is loaded is older than that, the changes between "
                           f"are missing, and the whole file is needed again")
        self.progress(total=sum(len(changes) for changes in weeks))
        for changes in reversed(weeks):
            for change in changes:
                yield change
                self.progress(advance=1)


class JapanHarvester(OwnFeedHarvester):
    protocol_class = JapanProtocol
