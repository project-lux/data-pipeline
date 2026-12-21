"""The export phase: what each ``lux export`` worker writes.

Every export reads the records of some caches of some sources -- by
default the merged records, ``("results", "merged", "recordcache")`` --
and writes them out, optionally through a mapper, as one of three
formats. Every file has one name, `export_path`::

    export_<source>_<cache>[_used][_<mapper>][_<slice>].<jsonl|tabjson|nt>[.gz]

``_<slice>`` only when the work is split between several workers.

`export_cache_slice` writes the records as they are, as ``jsonl`` (the
record per line) or ``tabjson`` (``<key><TAB>{"data": <record>}``, what
``lux load``'s ``tabjson`` format reads back). `export_slice` is
run-export.py's body: the merged records through the MarkLogic mapper,
every record transformed as it is read, as `export_nt_slice` does; there
is no cache of MarkLogic documents. `export_nt_slice` (manage-data.py's
``--nt``) maps Linked Art records to N-Triples with `QleverMapper`.
`export_refs_slice` writes the merged records' reference graph as
N-Triples (`lux_pipeline.process.refgraph_triples`): what each references,
its members, whether it has an internal one; the data an incremental update
asks which records are still reachable.
`export_used` writes the datacache records a source's recordcache was
built from (``--used``). `export_lmdb_runs` is the worker's half of
``--format lmdb`` (see `lux_pipeline.storage.distribution`): the records of
`cache_records` or `used_records`, compressed into sorted runs that the
driver merges into a store.

The loop in `export_slice` is run-export.py's, less the marklogic cache:
it looked every chunk up in ``marklogic_merged_record_cache`` and stored
each document it transformed back there, so that a later export could skip
the transform for a merged record that had not changed. A build clears the
merged records, so every one is new and nothing was ever skipped: the
build of 2026-12-16 transformed all 44,195,734 and wrote 197 GB of cache
that nothing read. An incremental export (not written yet) would be the
merged records changed since the last one, transformed as they are read,
which needs no cache either.

Export has no resume. The only way to resume a slice exactly is to fix the
order the rows come back in, and the only cheap way to do that is
``synchronize_seqscans = off`` -- which is what lets 24 workers scanning
the merged table share buffer reads instead of each doing its own full
scan. Paying that on every run to save an occasional rerun is the wrong
trade on a box that is bound by random reads.
"""

import gzip
import logging
import os

import ujson

from lux_pipeline import events
from lux_pipeline.process.merge_batch import in_batches
from lux_pipeline.process.refgraph_triples import LUX_DATA, refgraph_triples
from lux_pipeline.process.utils.timing import PhaseTimer, timing_out_dir
from lux_pipeline.progress import null_progress
from lux_pipeline.sources.lux.qlever.mapper2 import QleverMapper
from lux_pipeline.storage.cache.postgres import PoolManager

logger = logging.getLogger("lux_pipeline")

# Records per batch: per datacache lookup for --used, and per progress
# step when exporting.
CHUNK = 1000

# The default compression level for the files; ExportManager reads
# --gzip-level or LUX_EXPORT_GZIP over it. These
# records are repetitive JSON and compress roughly an order of magnitude;
# past 5 the files hardly shrink and the workers spend far longer.
GZIP_LEVEL = 5

# The merged records: what an export reads when told nothing else.
MERGED = ("results", "merged", "recordcache")

# A format's file extension, before any .gz.
EXTENSIONS = {"jsonl": ".jsonl", "tabjson": ".tabjson", "nt": ".nt"}


def dumps(obj):
    return ujson.dumps(obj, escape_forward_slashes=False)


def export_stem(source, cache, mapper=None, used=False):
    """``export_<source>_<cache>[_used][_<mapper>]``: a file's name before
    its slice and extension, and an LMDB store's name before ``.lmdb``."""
    return "_".join(["export", source, cache, *(["used"] if used else []),
                     *([mapper] if mapper else [])])


def export_path(out_dir, stem, fmt, gz=True, my_slice=-1, max_slice=-1):
    """The one name every export file has: `stem`, ``_<my_slice>`` when the
    work is split between workers (``max_slice > 1``), the format's
    extension, and ``.gz`` when compressed."""
    tag = f"_{my_slice}" if my_slice is not None and my_slice > -1 and max_slice > 1 else ""
    return os.path.join(out_dir, f"{stem}{tag}{EXTENSIONS[fmt]}{'.gz' if gz else ''}")


def stale_patterns(out_dir, stem, fmt):
    """Globs for every file of `stem` in `fmt` an earlier run may have left
    in `out_dir`: unsliced or any slice, compressed or not. ``_[0-9]*``
    keeps another stem that starts with this one (``..._used``,
    ``..._marklogic``) out."""
    ext = EXTENSIONS[fmt]
    return [os.path.join(out_dir, f"{stem}{tag}{ext}{gz}")
            for tag in ("", "_[0-9]*") for gz in ("", ".gz")]


def _open(fn, gz, gzip_level):
    if gz:
        return gzip.open(fn, "wt", compresslevel=gzip_level, encoding="utf-8")
    return open(fn, "w", encoding="utf-8")


def _line(fmt, key, text):
    """One record's line: the JSON text alone (``jsonl``), or its key, a tab
    and ``{"data": ...}`` (``tabjson``)."""
    if fmt == "tabjson":
        return f'{key}\t{{"data":{text}}}\n'
    return f"{text}\n"


def export_slice(cfgs, my_slice, max_slice, *, no_ml=False, gz=True, chunk_size=CHUNK,
                 gzip_level=GZIP_LEVEL, out_dir=None, progress=null_progress):
    """Export slice `my_slice` of `max_slice` of the merged records through
    the MarkLogic mapper to one JSONL file in `out_dir`
    (``cfgs.exports_dir``),
    ``export_merged_recordcache_marklogic[_<n>].jsonl[.gz]``.

    Every record is transformed as it is read and nothing is stored: the
    marklogic results record is the mapper's configuration, not a cache
    (see the module's docstring). Progress moves `chunk_size` records at a
    time. ``no_ml`` writes the merged records straight out,
    ``export_merged_recordcache[_<n>].jsonl[.gz]``, as `export_cache_slice`
    does, with no transform (``lux export`` itself uses
    `export_cache_slice` for that). The line is then the merged document
    itself, not the ``{"json": ...}`` envelope the marklogic export
    writes. ``gz`` compresses on the way out at `gzip_level` and adds
    ``.gz``.

    `progress` is a ``lux_pipeline.progress`` callable. Returns
    ``{"records": <PhaseTimer summary>, "written": n, "path": fn}``;
    `written` leaves out the records the mapper could not transform.
    """
    idmap = cfgs.get_idmap()
    merged = cfgs.results["merged"]["recordcache"]
    mapper = cfgs.results["marklogic"]["mapper"]

    # Only reading from idmap, not writing, so can cache
    idmap.enable_memory_cache()

    if out_dir is None:
        out_dir = cfgs.exports_dir
    os.makedirs(out_dir, exist_ok=True)

    stem = export_stem("merged", "recordcache", None if no_ml else "marklogic")
    fn = export_path(out_dir, stem, "jsonl", gz, my_slice, max_slice)

    timer = PhaseTimer("export", slice_n=my_slice, max_slice=max_slice,
                       out_dir=timing_out_dir(cfgs),
                       progress=progress)
    progress(total=_estimate(merged) // max(max_slice, 1))

    logger.info(f"writing {fn}" + (" (merged records, no marklogic mapping)" if no_ml else ""))
    written = 0

    outh = _open(fn, gz, gzip_level)

    with outh:
        # raw: the merged data column arrives as JSON text, parsed by ujson
        # for the transform and not at all for no_ml
        records = merged.iter_records_slice(my_slice, max_slice, raw=True)
        # the cursor's fetches, timed: what was most of "(unattributed)"
        records = timer.timed("read", records)
        for chunk in in_batches(records, chunk_size):
            if no_ml:
                # already the JSON text postgres stored: no parse, no re-serialise
                for rec in chunk:
                    outh.write(rec["data"])
                    outh.write("\n")
                    written += 1
            else:
                for rec in chunk:
                    yuid = str(rec["yuid"])
                    with timer.stage("transform"):
                        rec["data"] = ujson.loads(rec["data"])
                        try:
                            rec2 = mapper.transform(rec, rec["data"]["type"])
                        except Exception as e:
                            events.event("exports", f"{yuid} errored in marklogic mapper: {e}",
                                         failure="record", mapper="marklogic", yuid=yuid,
                                         error=f"{type(e).__name__}: {e}")
                            continue
                        jstr = dumps(rec2)
                    with timer.stage("write"):
                        outh.write(jstr)
                        outh.write("\n")
                    written += 1
            # one progress line per interval, not the per-record dot-and-flush
            # this used to do 168M times
            timer.step(len(chunk))

    summary = timer.finish()

    # Explicitly force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")

    logger.info(f"{written:,} records -> {fn} ({os.path.getsize(fn) / 1e9:.1f} GB"
                + (f" at gzip -{gzip_level})" if gz else ")"))

    return {"records": summary, "written": written, "path": fn}


def export_nt_slice(cfgs, my_slice, max_slice, targets=None, out_dir=None, gz=True,
                    gzip_level=GZIP_LEVEL, progress=null_progress):
    """manage-data.py ``--nt``, for any Linked Art records: slice `my_slice`
    of `max_slice` of each ``(group, source, cache)`` in `targets` (default
    the merged records) as N-Triples from `QleverMapper`, one file per
    target in `out_dir` (``cfgs.exports_dir``),
    ``export_<source>_<cache>_nt[_<n>].nt[.gz]``. The merged records are
    mapped with the marklogic results' configuration, as they always were,
    any other source's with its own. ``my_slice == -1`` is unsliced. A
    record the mapper cannot express is logged and skipped rather than
    ending the slice.

    Returns ``{"records": <summary>, "written": n, "paths": [fn, ...]}``.
    """
    if targets is None:
        targets = [MERGED]
    if out_dir is None:
        out_dir = cfgs.exports_dir
    os.makedirs(out_dir, exist_ok=True)
    caches = [getattr(cfgs, group)[name][ctype] for group, name, ctype in targets]

    timer = PhaseTimer("export-nt", slice_n=my_slice, max_slice=max_slice,
                       out_dir=timing_out_dir(cfgs),
                       progress=progress)
    progress(total=sum(_estimate(rc) for rc in caches) // max(max_slice, 1))
    written = 0
    paths = []

    for (group, name, ctype), rc in zip(targets, caches):
        fn = export_path(out_dir, export_stem(name, ctype, "nt"), "nt", gz, my_slice, max_slice)
        cfg = (cfgs.results["marklogic"] if (group, name) == ("results", "merged")
               else getattr(cfgs, group)[name])
        mpr = QleverMapper(cfg)
        if len(targets) > 1:
            timer.mark(f"{name} {ctype}")
        with _open(fn, gz, gzip_level) as fh:
            # Iterate whole records rather than keys-then-fetch-each-key: the rows
            # arrive in the server-side cursor that found them, so this drops a
            # round trip per record -- tens of millions of them. Nothing here
            # writes back, so there is no reason to go and re-read each row.
            #
            # The jsonb -> dict parse already runs through ujson: postgres.py
            # registers it as the global jsonb loads, so raw=True plus an explicit
            # ujson.loads would be the same work in a different place. It only
            # pays where the JSON is passed straight through unparsed, as in
            # export_slice, and the mapper needs the dict.
            if my_slice == -1:
                itr = rc.iter_records()
            else:
                itr = rc.iter_records_slice(my_slice, max_slice)

            for rec in itr:
                try:
                    res = mpr.transform(rec)
                except Exception as e:
                    # One unmappable record used to end the whole slice's export
                    events.event("exports", f"*** {row_key(rec) or '?'} failed in the qlever mapper: {e}",
                                 failure="record", mapper="qlever", key=row_key(rec),
                                 error=f"{type(e).__name__}: {e}")
                    timer.skip()
                    continue
                # One write per record rather than one per triple: there are tens
                # of triples each, and every write goes through gzip
                if res:
                    fh.write("\n".join(res))
                    fh.write("\n")
                written += 1
                timer.step()
        logger.info(f"{name} {ctype} -> {fn}")
        paths.append(fn)

    summary = timer.finish()

    # force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")

    logger.info(f"{written:,} records -> {', '.join(paths)}")
    return {"records": summary, "written": written, "paths": paths}


def export_refs_slice(cfgs, my_slice, max_slice, out_dir=None, gz=True,
                      gzip_level=GZIP_LEVEL, progress=null_progress):
    """Slice `my_slice` of `max_slice` of the merged records (``-1``:
    unsliced) as their reference graph, `refgraph_triples`, to
    ``export_merged_recordcache_refs[_<n>].nt[.gz]`` in `out_dir`
    (``cfgs.exports_dir``): for each record its type, the merged records
    it references, its members and whether one is internal; no labels, no
    text. The data an incremental update (``lux update``) loads into QLever
    to ask which merged records are still reachable from an internal
    record. A record that raises is an ``exports`` event and is skipped;
    an IRI that is not usable is left out and counted.

    Returns ``{"records": <summary>, "written": n, "paths": [fn],
    "triples": n, "skipped_iris": n}``.
    """
    if out_dir is None:
        out_dir = cfgs.exports_dir
    os.makedirs(out_dir, exist_ok=True)
    rc = cfgs.results["merged"]["recordcache"]
    prefix = getattr(cfgs, "internal_uri", None) or LUX_DATA
    namespaces = tuple(src["namespace"] for src in (getattr(cfgs, "internal", None) or {}).values()
                       if src.get("namespace"))

    timer = PhaseTimer("export-refs", slice_n=my_slice, max_slice=max_slice,
                       out_dir=timing_out_dir(cfgs),
                       progress=progress)
    progress(total=_estimate(rc) // max(max_slice, 1))
    fn = export_path(out_dir, export_stem("merged", "recordcache", "refs"), "nt", gz,
                     my_slice, max_slice)
    written = triples = skipped_iris = 0

    with _open(fn, gz, gzip_level) as fh:
        # whole records from the cursor, as export_nt_slice: never
        # keys-then-fetch
        itr = rc.iter_records() if my_slice == -1 else rc.iter_records_slice(my_slice, max_slice)
        for rec in itr:
            try:
                lines, skipped = refgraph_triples(rec["data"], namespaces, prefix)
            except Exception as e:
                events.event("exports", f"*** {row_key(rec) or '?'} failed in the refs export: {e}",
                             failure="record", mapper="refs", key=row_key(rec),
                             error=f"{type(e).__name__}: {e}")
                timer.skip()
                continue
            skipped_iris += skipped
            if lines:
                # one write per record, as export_nt_slice
                fh.write("\n".join(lines))
                fh.write("\n")
                triples += len(lines)
            written += 1
            timer.step()

    summary = timer.finish()

    # force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")

    logger.info(f"{written:,} records, {triples:,} triples -> {fn}"
                + (f"; {skipped_iris:,} unusable IRIs left out" if skipped_iris else ""))
    return {"records": summary, "written": written, "paths": [fn], "triples": triples,
            "skipped_iris": skipped_iris}


def used_identifiers(cfgs, rc, progress=null_progress):
    """Each identifier `rc` holds a record for, once: a recordcache has one
    record per identifier and type (``<identifier>##qua<type>``).
    `progress` advances once per key read."""
    seen = set()
    for key in rc.iter_keys():
        progress(advance=1)
        ident = cfgs.split_qua(key)[0]
        if ident not in seen:
            seen.add(ident)
            yield ident


def export_used(cfgs, name, group="external", fmt="tabjson", out_dir=None, chunk_size=CHUNK,
                gz=True, gzip_level=GZIP_LEVEL, progress=null_progress):
    """The datacache records source `name`'s recordcache was built from, to
    ``export_<name>_datacache_used.<tabjson|jsonl>[.gz]`` in `out_dir`
    (``cfgs.exports_dir``). As ``tabjson`` (the default), one
    ``<identifier>\t{"data": ...}`` line per record, which ``lux load``'s
    ``tabjson`` format reads back: another instance can then load just the
    records a build used instead of whole dumps.

    Each identifier is written once (`used_identifiers`). A key whose
    datacache record has gone is counted as `missing` and skipped. The
    datacache is read `chunk_size` identifiers per query, and the JSON text
    is passed through unparsed. An empty recordcache leaves no file. The
    work is not sliced: a source is one worker's.

    Returns ``{"source": name, "written": n, "missing": n, "path": fn}``,
    with ``path`` None when nothing was written.
    """
    src = getattr(cfgs, group)[name]
    rc = src["recordcache"]
    dc = src["datacache"]

    if out_dir is None:
        out_dir = cfgs.exports_dir
    os.makedirs(out_dir, exist_ok=True)
    fn = export_path(out_dir, export_stem(name, "datacache", used=True), fmt, gz)

    progress(description=name, total=_estimate(rc))

    written = missing = 0
    with _open(fn, gz, gzip_level) as fh:
        for chunk in in_batches(used_identifiers(cfgs, rc, progress), chunk_size):
            got = _fetch_multi(dc, chunk)
            for ident in chunk:
                rec = got.get(ident)
                if rec is None:
                    missing += 1
                    continue
                fh.write(_line(fmt, ident, _text(rec["data"])))
                written += 1

    # force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")

    if missing:
        logger.warning(f"{name}: {missing:,} identifiers in the recordcache have no datacache record")
    if not written:
        os.remove(fn)
        logger.info(f"{name}: nothing to export")
        return {"source": name, "written": 0, "missing": missing, "path": None}
    logger.info(f"{written:,} records -> {fn}")
    return {"source": name, "written": written, "missing": missing, "path": fn}


def row_key(rec):
    """A cache row's key: ``identifier``, or ``yuid`` in the merged
    cache."""
    key = rec.get("identifier")
    return rec.get("yuid") if key is None else key


def _text(data):
    return data if isinstance(data, str) else dumps(data)


def cache_records(cfgs, targets, my_slice=-1, max_slice=-1):
    """``(source, key, JSON text)`` for every record of each ``(group,
    source, cache type)`` in `targets`, or one slice of each."""
    for group, name, ctype in targets:
        cache = getattr(cfgs, group)[name][ctype]
        rows = (cache.iter_records_slice(my_slice, max_slice, raw=True) if my_slice > -1
                else cache.iter_records(raw=True))
        for rec in rows:
            yield name, row_key(rec), _text(rec["data"])


def used_records(cfgs, sources, chunk_size=CHUNK):
    """``(source, identifier, JSON text)`` for the datacache records each
    ``(group, source)`` in `sources` had its recordcache built from, as
    `export_used` writes them: each identifier once, a missing datacache
    record skipped."""
    for group, name in sources:
        src = getattr(cfgs, group)[name]
        rc, dc = src["recordcache"], src["datacache"]
        for chunk in in_batches(used_identifiers(cfgs, rc), chunk_size):
            got = _fetch_multi(dc, chunk)
            for ident in chunk:
                rec = got.get(ident)
                if rec is not None:
                    yield name, ident, _text(rec["data"])


def export_lmdb_runs(cfgs, records, runs_dir, worker, key_format, total=0,
                     progress=null_progress, description="lmdb"):
    """This worker's half of an LMDB store: `records` (``(source,
    identifier, JSON text)``) compressed into sorted runs in `runs_dir`
    (`storage.distribution.RunWriter`), for the driver's `build_store`.
    Returns the writer's statistics."""
    from lux_pipeline.storage.distribution import RunWriter
    progress(description=description, total=total, completed=0)
    with RunWriter(runs_dir, worker, key_format) as rw:
        for source, ident, text in records:
            rw.add(source, ident, text)
            progress(advance=1)
    stats = rw.stats
    if stats["too_long"]:
        logger.warning(f"{description}: {stats['too_long']:,} keys too long for LMDB, skipped")
    logger.info(f"{description}: {stats['records']:,} records in {stats['runs']} sorted run(s)")
    # force all postgres connections to close
    PoolManager.get_instance().put_all("localsocket")
    return stats


def export_cache_slice(cfgs, targets, my_slice=-1, max_slice=-1, fmt="jsonl", out_dir=None,
                       gz=True, gzip_level=GZIP_LEVEL, progress=null_progress):
    """Every record of each ``(group, source name, cache type)`` in
    `targets` -- or, with ``my_slice > -1``, slice `my_slice` of
    `max_slice` of each -- as it is, to
    ``export_<source>_<cache>[_<n>].<jsonl|tabjson>[.gz]`` in `out_dir`
    (``cfgs.exports_dir``): one line per record, the record (``jsonl``) or
    ``<key>\t{"data": ...}`` (``tabjson``, which ``lux load --file ...
    --file-type dir/lines.gz/tabjson`` reads back); the key is the
    identifier, or the YUID for the merged records. The records come out of
    the cache as JSON text and are written without being parsed. An empty
    slice leaves no file.

    Returns ``[{"source", "cache", "written", "path"}, ...]``, ``path``
    None where nothing was written.
    """
    if out_dir is None:
        out_dir = cfgs.exports_dir
    os.makedirs(out_dir, exist_ok=True)
    sliced = my_slice is not None and my_slice > -1
    results = []
    for group, name, ctype in targets:
        cache = getattr(cfgs, group)[name][ctype]
        fn = export_path(out_dir, export_stem(name, ctype), fmt, gz,
                         my_slice if sliced else -1, max_slice)
        total = _estimate(cache)
        progress(description=f"{name} {ctype}",
                 total=total // max_slice if sliced and max_slice > 0 else total, completed=0)
        records = (cache.iter_records_slice(my_slice, max_slice, raw=True) if sliced
                   else cache.iter_records(raw=True))
        written = 0
        with _open(fn, gz, gzip_level) as fh:
            for rec in records:
                fh.write(_line(fmt, row_key(rec), _text(rec["data"])))
                written += 1
                progress(advance=1)
        if not written:
            os.remove(fn)
            fn = None
            logger.info(f"{name} {ctype}: nothing to export")
        else:
            logger.info(f"{name} {ctype}: {written:,} records -> {fn}")
        results.append({"source": name, "cache": ctype, "written": written, "path": fn})

    # force all postgres connections to close
    poolman = PoolManager.get_instance()
    poolman.put_all("localsocket")
    return results


def _fetch_multi(cache, keys):
    """``{key: record}`` for those of `keys` that `cache` holds, with the
    data as JSON text where the backend can hand it over unparsed: one query
    for Postgres, a lookup per key for anything else."""
    get_multi = getattr(cache, "get_multi", None)
    if get_multi is not None:
        return get_multi(keys, raw=True)
    got = {}
    for k in keys:
        rec = cache[k]
        if rec is not None:
            got[k] = rec
    return got


def _estimate(cache):
    """How many records `cache` holds, for the progress total: Postgres
    estimates, FsCache counts its files; ``0`` for a store without
    len_estimate (progress is advisory)."""
    est = getattr(cache, "len_estimate", None)
    return est() if est is not None else 0
