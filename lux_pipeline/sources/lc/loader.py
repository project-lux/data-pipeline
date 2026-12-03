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
"""

import io
import logging
import os
import re
import zipfile

from lux_pipeline.process.base.loader import Loader

logger = logging.getLogger("lux_pipeline")
aboutre = re.compile('"about": "(.+?)"')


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
    # its input_files (the links zip) are downloads; load() reads the dump
    reads_own_files = True
    # filled by load(); empty until then (another entry point maps records
    # without the links rather than failing)
    extAuths = {}

    # 2024-04: Data is still missing from dump files
    # but present in the individual records from LC
    # this code syncs the dump file records with the online record
    def load(self):
        self.read_external_links()
        return Loader.load(self)

    def read_external_links(self):
        """``extAuths``, identifier -> external authority URIs, from LC's
        external links file; empty, with a warning, when there is none."""
        self.extAuths = {}
        name = self.config.get('externalLinksPath', 'external_links.nt')
        elp, tried = links_file(name, self.config.get('all_configs'))
        if elp is None:
            logger.warning(f"{self.name}: LC's external links file is not there "
                           f"(tried {', '.join(tried)}); loading the records without "
                           f"their external authorities (lux download --source lcsh)")
            return
        logger.info(f"{self.name}: reading LC's external links from {elp}")
        with open_links(elp) as fh:
            for line in fh:
                # FIXME:  This needs to test for narrower / broader external authority and omit
                if line.startswith('<http://id.loc.gov/authorities/') and \
                    ("CloseExternalAuthority" in line or "ExactExternalAuthority" in line):
                    # Split into triples
                    (s,p,o) = line[:-2].split(' ', 2)
                    identifier = s.rsplit('/', 1)[1][:-1]
                    tgt = o.strip()[1:-1]
                    try:
                        self.extAuths[identifier].append(tgt)
                    except:
                        self.extAuths[identifier] = [tgt]
        logger.info(f"{self.name}: external authorities for {len(self.extAuths):,} records")

    def get_identifier_raw(self, l):
        try:
            pos = l.rfind('"@id":')
            end = l[pos:]
            rest, ident = end.rsplit('/',1)
            ident = ident.replace('"}', '')
            return ident
        except:
            m = aboutre.search(l.decode('utf-8'))
            if m:
                uri = m.group(1)
                ident = uri.rsplit('/', 1)[1]
                return ident
        return None

    def get_identifier_json(self, js):
        try:
            uri = js['@id']
            return uri.rsplit('/', 1)[1]
        except:
            uri = js['@context']['about']
            return uri.rsplit('/', 1)[1]            


    def post_process_json(self, js):

        ident = self.get_identifier_json(js)
        # idt = js['@id']

        # don't process records with a URI ending in -781
        # these are geographic subdivisions, the real record is w/o 781        
        if ident.endswith('-781'):
            return None

        # Add in madsrdf:hasCloseExternalAuthority to the record from extAuths        
        if ident in self.extAuths:
            closeAuths = self.extAuths[ident]
            graph = js['@graph']
            if type(graph) != list:
                graph = [graph]
            for chunk in graph:                
                if '@id' in chunk and chunk['@id'].endswith(ident):
                    chunk['madsrdf:hasCloseExternalAuthority'] = [{"@id": x} for x in closeAuths]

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
