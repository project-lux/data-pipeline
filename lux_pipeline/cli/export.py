"""Export records: the merged records, or any caches, as JSONL, tabjson, N-Triples or LMDB.

    lux export --max-workers 24                      # the merged records: export_merged_recordcache_<n>.jsonl.gz
    lux export --type marklogic --max-workers 24     # MarkLogic documents: export_merged_recordcache_marklogic_<n>.jsonl.gz
    lux export --type nt --max-workers 24            # N-Triples for QLever, in nt_dir
    lux export --type nt --source aat                # one source's Linked Art records as N-Triples
    lux export --type refs --max-workers 24          # the merged records' reference graph, in nt_dir
    lux export --type refs,nt --max-workers 24       # both of those, reading the merged records once
    lux export --source wikidata --cache datacache --format tabjson --max-workers 24   # the whole datacache
    lux export --source external --cache datacache --used --format tabjson   # the external records the build used
    lux export --format lmdb --max-workers 24        # export_merged_recordcache.lmdb in distribution_dir
    lux export --source external --cache datacache --used --format lmdb     # export_datacache_used.lmdb
    lux export --type marklogic --my-worker 3 --max-workers 24 --no-ui      # one slice, shell-orchestrated

Replaces `run-export.py`, `manage-data.py --nt`, export-source.py,
exportExternal.py, make_dataset_lmdb.py, make_external_lmdb.py and the
`export_parallel.sh` / `nt_parallel.sh` loops.

An export reads the ``--cache`` caches (default ``recordcache``; several
separated by commas) of each ``--source`` (default ``merged``, the merged
results; a name, a list, a group, or ``all`` for every internal and
external source), each cache split across ``--max-workers``. ``--type``
maps the records first: ``marklogic`` (the merged records only), ``nt``
(any Linked Art records, never a datacache) or ``refs`` (the merged
records' reference graph as N-Triples: each record's type, the merged
records it references, its member URIs and whether one is internal; what
an incremental update loads into QLever to find the records no internal
record reaches any more); ``refs,nt`` writes both files from one reading
of the merged records. Without it the records are
written as they are, as ``--format jsonl`` (the record per line, the
default), ``tabjson`` (``<key><TAB>{"data": <record>}``, which ``lux load
--source S --file <dir> --file-type dir/lines.gz/tabjson`` reads back) or
``lmdb``. ``--used`` (with ``--cache datacache`` only) narrows each
source's datacache to the records its recordcache was built from; each
source is one worker's.

Every file is ``export_<source>_<cache>[_used][_<type>][_<n>].<ext>``,
``_<n>`` only with several workers, gzipped (``--no-gz`` not) at level
``--gzip-level`` (default ``LUX_EXPORT_GZIP``, else 5). A run over every
slice first removes what an earlier run of the same names left. Files go to
``exports_dir``, N-Triples (``nt``, ``refs``) to ``nt_dir`` (falling back
to ``exports_dir``); ``--out-dir`` sends everything to one directory. See
`lux_pipeline.process.tasks.export_task` for how the work is shared out.

``--format lmdb`` builds one LMDB distribution store per cache instead of
files, in ``distribution_dir`` (falling back to ``exports_dir``;
``--out-dir`` overrides). A store holds every record zlib-compressed under
its key, and an index of the keys by class, in key order, so one class can
be walked without reading the rest; see `lux_pipeline.storage.lmdb.distribution`
for the layout. Keys are the record's UUID as 16 bytes for the merged
records and ``<source>:<identifier>`` text otherwise (what ``lux load
--type lmdb`` reads); ``--lmdb-keys`` chooses. The workers write sorted runs
and the store is built from them in key order when they are done. Run as
``--my-worker`` slices, finish with the same command and ``--merge-only``.
"""

from lux_pipeline.process.tasks.export_task import DEFAULT_CACHE, FORMATS, TYPES, ExportManager

from ._handler import CommandHandler as CH
from ._handler import add_profile_arg, enable_profiling


class CommandHandler(CH):
    def __init__(self, cfgs):
        super().__init__(cfgs)
        self.default_source = "merged"

    def add_args(self, ap):
        ap.add_argument("--type", dest="export_type", default=None, choices=TYPES,
                        help="Map the records first: marklogic (the merged records), nt "
                             "(N-Triples of Linked Art records), refs (the merged records' "
                             "reference graph as N-Triples) or refs,nt (both, reading the "
                             "merged records once). Without it, the records as they are")
        ap.add_argument("--cache", default=DEFAULT_CACHE,
                        help="The caches of each --source to export, separated by commas "
                             "(default recordcache: with --source merged, the merged records)")
        ap.add_argument("--format", default="jsonl", choices=FORMATS,
                        help="jsonl: the record per line (default); tabjson: <key><TAB>"
                             "{\"data\": record} per line, which lux load reads back; lmdb: an "
                             "LMDB distribution store")
        ap.add_argument("--used", action="store_true",
                        help="With --cache datacache: only the records each source's "
                             "recordcache was built from")
        ap.add_argument("--lmdb-keys", dest="lmdb_keys", default=None, choices=("uuid", "text"),
                        help="Store keys: 16-byte UUIDs (default for the merged records) or "
                             "<source>:<identifier> text (default otherwise)")
        ap.add_argument("--merge-only", dest="merge_only", action="store_true",
                        help="Only build the LMDB stores from the runs --my-worker slices wrote")
        ap.add_argument("--no-gz", dest="no_gz", action="store_true",
                        help="Do not gzip the files")
        ap.add_argument("--gzip-level", dest="gzip_level", type=int, default=None,
                        help="Compression level (default LUX_EXPORT_GZIP, else 5)")
        ap.add_argument("--chunk", type=int, default=None,
                        help="Records per cache query (default LUX_EXPORT_CHUNK, else 1000)")
        ap.add_argument("--out-dir", dest="out_dir", default=None,
                        help="Write every file here instead of exports_dir / nt_dir")
        add_profile_arg(ap)
        self.extra_args = {"export_type": "export_type", "cache": "cache", "format": "format",
                           "used": "used", "lmdb_keys": "lmdb_keys", "merge_only": "merge_only",
                           "no_gz": "no_gz", "gzip_level": "gzip_level", "chunk": "chunk",
                           "out_dir": "out_dir"}

    def make_manager(self, wks, args):
        enable_profiling(args)
        return ExportManager(self.configs, wks, args)
