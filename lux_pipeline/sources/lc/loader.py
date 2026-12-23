"""LC (lcsh, lcnaf): the madsrdf JSON-LD dump, with LC's external links
merged in.

The dump files still lack links the individual records on id.loc.gov have
(2024-04), so the loader adds each record's close and exact external
authorities from LC's ``external_links.nt``
(https://id.loc.gov/download/externallinks.nt.zip, whose one member it
is). The source's ``externalLinksPath`` (default ``external_links.nt``)
names it: absolute, or under ``data_dir``, else under ``dumps_dir``; at
each place the ``.nt`` is read, else ``<path>.zip`` in place, as ``lux
download`` leaves it (lcsh's ``input_files``, downloads only:
``reads_own_files``). Without either the records are loaded without the
links, with a warning.

The dump is one JSON-LD record per line (``lines.gz/json``, the class's
``dump_type``), read by the DSL and sliced across the workers by a hash of
each record's identifier (`slice_of`), not by its position: a worker then
keeps only the links of its own records, of its own source's namespace,
and the memory the links take is shared out with the records.
"""

import io
import logging
import os
import sys
import zipfile
import zlib

import ujson as json

from lux_pipeline.process.base.loader import Loader

logger = logging.getLogger("lux_pipeline")

# a dump line ends with the record's own id: ..., "@id": "/authorities/names/n1"}
LAST_ID = b'"@id": "'


def slice_of(identifier, max_slice):
    """The slice an identifier's record (and its links) belong to: the
    same in every worker, unlike ``hash()``."""
    return zlib.crc32(identifier.encode("utf-8")) % max_slice


def line_identifier(line):
    """The identifier of a dump line from its text: its last key, the
    record's own ``@id``, when the line ends with it; else None."""
    end = line.rstrip()
    if not end.endswith(b'"}'):
        return None
    pos = end.rfind(LAST_ID)
    if pos < 0:
        return None
    value = end[pos + len(LAST_ID):-2]
    if b'"' in value or b"/" not in value:
        return None
    return value.rsplit(b"/", 1)[1].decode("utf-8") or None


def links_file(path, configs):
    """``(found, tried)``: the external links file `path` names,
    ``<path>`` else ``<path>.zip``, absolute or under ``data_dir`` then
    ``dumps_dir``; found is None when there is none."""
    if os.path.isabs(path):
        bases = [""]
    else:
        bases = [getattr(configs, d, None) for d in ("data_dir", "dumps_dir")]
    tried = []
    for base in bases:
        if not isinstance(base, str):
            continue
        full = os.path.join(base, path)
        for candidate in (full, full + ".zip"):
            tried.append(candidate)
            if os.path.isfile(candidate):
                return candidate, tried
    return None, tried


def open_links(path):
    """The text of the links file: a ``.zip`` is read in place, its one
    ``.nt`` member."""
    if not path.endswith(".zip"):
        return open(path, encoding="utf-8")
    zf = zipfile.ZipFile(path)
    members = [n for n in zf.namelist() if n.endswith(".nt")]
    if len(members) != 1:
        zf.close()
        raise ValueError(f"{path} should hold one .nt file, not {zf.namelist()}")
    return io.TextIOWrapper(zf.open(members[0]), encoding="utf-8")


class LcLoader(Loader):
    # its input_files (the links zip) are downloads, never the records
    reads_own_files = True
    dump_type = "lines.gz/json"
    # filled by process(); empty until then (another entry point maps
    # records without the links rather than failing)
    extAuths = {}
    # the links read: lc/equivalents.py says what each is worth
    EXTERNAL = ("hasExactExternalAuthority", "hasCloseExternalAuthority")

    # 2024-04: Data is still missing from dump files
    # but present in the individual records from LC
    # this code syncs the dump file records with the online record
    def process(self, overwrite=True):
        self.read_external_links()
        try:
            return super().process(overwrite)
        finally:
            self.extAuths = {}

    def sliced(self):
        return self.max_slice is not None and self.max_slice > 1

    def mine(self, identifier):
        return not self.sliced() or slice_of(identifier, self.max_slice) == self.my_slice

    def should_make_record(self, path):
        """This slice's records by identifier (`slice_of`); a line that
        does not end with its id is parsed to find it."""
        if not self.sliced():
            return True
        line = path.getvalue() if isinstance(path, io.BytesIO) else None
        ident = line_identifier(line) if line is not None else None
        if ident is None and line is not None:
            try:
                ident = self.get_identifier_json(json.loads(line))
            except Exception:
                ident = None
        if ident is None:
            # nothing to hash: by position, and its links may be elsewhere
            return Loader.should_make_record(self, path)
        return self.mine(ident)

    def read_external_links(self):
        """``extAuths``, identifier -> ``{property: [external authority
        URIs]}`` for the exact and the close ones (`EXTERNAL`), from LC's
        external links file: this source's records only (its
        ``namespace``), and of those this slice's; empty, with a warning,
        when there is none."""
        self.extAuths = {}
        name = self.config.get('externalLinksPath', 'external_links.nt')
        elp, tried = links_file(name, self.config.get('all_configs'))
        if elp is None:
            logger.warning(f"{self.name}: LC's external links file is not there "
                           f"(tried {', '.join(tried)}); loading the records without "
                           f"their external authorities (lux download --source lcsh)")
            return
        ns = self.config.get("namespace") or "http://id.loc.gov/authorities/"
        prefix = "<" + ns
        logger.info(f"{self.name}: reading LC's external links from {elp}")
        with open_links(elp) as fh:
            for line in fh:
                if line.startswith(prefix) and any(p in line for p in self.EXTERNAL):
                    # Split into triples
                    (s,p,o) = line[:-2].split(' ', 2)
                    identifier = s.rsplit('/', 1)[1][:-1]
                    if not self.mine(identifier):
                        continue
                    # one string for the millions of records that have it
                    prop = sys.intern("madsrdf:" + p.rsplit('#', 1)[-1].rstrip('>'))
                    tgt = o.strip()[1:-1]
                    self.extAuths.setdefault(identifier, {}).setdefault(prop, []).append(tgt)
        which = f" in slice {self.my_slice} of {self.max_slice}" if self.sliced() else ""
        logger.info(f"{self.name}: external authorities for {len(self.extAuths):,} records{which}")

    def get_identifier_raw(self, l):
        return line_identifier(l if isinstance(l, bytes) else l.encode("utf-8"))

    def get_identifier_json(self, js):
        try:
            uri = js['@id']
            return uri.rsplit('/', 1)[1]
        except:
            uri = js['@context']['about']
            return uri.rsplit('/', 1)[1]

    def extract_identifier(self, data):
        return self.get_identifier_json(data)


    def post_process_json(self, js):

        ident = self.get_identifier_json(js)

        # don't process records with a URI ending in -781
        # these are geographic subdivisions, the real record is w/o 781        
        if ident.endswith('-781'):
            return None

        # Add the external authorities of extAuths to the record's own
        if ident in self.extAuths:
            graph = js['@graph']
            if type(graph) != list:
                graph = [graph]
            for chunk in graph:                
                if '@id' in chunk and chunk['@id'].endswith(ident):
                    for prop, uris in self.extAuths[ident].items():
                        own = chunk.get(prop) or []
                        own = list(own) if isinstance(own, list) else [own]
                        have = {v if isinstance(v, str) else v.get("@id") for v in own}
                        chunk[prop] = own + [{"@id": x} for x in uris if x not in have]

        #Don't process undifferentiated records
        for chunk in js['@graph']:
            if 'madsrdf:isMemberOfMADSCollection' in chunk:
                imc = chunk['madsrdf:isMemberOfMADSCollection']
                if type(imc) != list:
                    imc = [imc]
                for c in imc:
                    if '@id' in c and c['@id'] == 'http://id.loc.gov/authorities/names/collection_NamesUndifferentiated':
                        return None
        return js
