
import logging
from lux_pipeline.process.base.loader import Loader, Pointer
from lux_pipeline.process.utils.io import Replacing
from lux_pipeline.progress import null_progress
import glob
import os
import re
import tarfile
import time
import ujson as json

logger = logging.getLogger("lux_pipeline")

# The 2025 dump has ~26.3M members. Only used for the progress ETA, and only
# when the source config doesn't give a totalRecords.
TOTAL_MEMBERS = 26300000

# Measured on the 2025 dump: level 3 compresses at 329MB/s into 84GB of
# shards, against 351MB/s / 104GB at level 1 and 123MB/s / 65GB at level 6.
# Compression is the expensive half of split(), so this wants to stay off the
# steep end of that curve.
GZIP_LEVEL = 3

#
# An empty record looks like this:
# <person:person path="/0009-0009-9733-1001/person">
#     <person:name visibility="public" path="0009-0009-9733-1001">
#         <common:created-date>2023-04-21T05:28:48.830Z</common:created-date>
#         <common:last-modified-date>2023-04-21T05:28:48.830Z</common:last-modified-date>
#         <personal-details:given-names>Shyamala</personal-details:given-names>
#         <personal-details:family-name>A</personal-details:family-name>
#     </person:name>
#     <other-name:other-names path="/0009-0009-9733-1001/other-names"/>
#     <researcher-url:researcher-urls path="/0009-0009-9733-1001/researcher-urls"/>
#     <email:emails path="/0009-0009-9733-1001/email"/>
#     <address:addresses path="/0009-0009-9733-1001/address"/>
#     <keyword:keywords path="/0009-0009-9733-1001/keywords"/>
#     <external-identifier:external-identifiers path="/0009-0009-9733-1001/external-identifiers"/>
# </person:person>
# <activities:activities-summary path="/0009-0009-9733-1001/activities">
#     <activities:distinctions path="/0009-0009-9733-1001/distinctions"/>
#     <activities:educations path="/0009-0009-9733-1001/educations"/>
#     <activities:employments path="/0009-0009-9733-1001/employments"/>
#     <activities:fundings path="/0009-0009-9733-1001/fundings"/>
#     <activities:invited-positions path="/0009-0009-9733-1001/invited-positions"/>
#     <activities:memberships path="/0009-0009-9733-1001/memberships"/>
#     <activities:peer-reviews path="/0009-0009-9733-1001/peer-reviews"/>
#     <activities:qualifications path="/0009-0009-9733-1001/qualifications"/>
#     <activities:research-resources path="/0009-0009-9733-1001/research-resources"/>
#     <activities:services path="/0009-0009-9733-1001/services"/>
#     <activities:works path="/0009-0009-9733-1001/works"/>
# </activities:activities-summary>


class OrcidLoader(Loader):
    # a shard of the archive, as `split` writes it
    SHARD_TYPE = "lines.gz/tabjson"

    def should_load(self, data):
        # Only care if there are one or more fields beyond name and orcid
        # And then only things we really care about, which is -not- works

        # Biography
        if data.find(b'<person:biography') != -1: return True

        # Identifiers
        if data.find(b'/researcher-urls"/>') == -1: return True
        if data.find(b'/email"/>') == -1: return True
        # if data.find(b'/address"/>') == -1: return True
        if data.find(b'/keywords"/>') == -1: return True
        if data.find(b'/external-identifiers"/>') == -1: return True

        # Links (fundings keep a record, though the mapper does not map them)
        if data.find(b'/employments"/>') == -1: return True
        if data.find(b'/fundings"/>') == -1: return True
        if data.find(b'/memberships"/>') == -1: return True

        # Otherwise we don't really care?
        return False

    
    def _shard_base(self):
        base = self.in_path
        for ext in (".tgz", ".tar.gz"):
            if base.endswith(ext):
                base = base[: -len(ext)]
                break
        return base

    def shard_path(self, n):
        # Shards sit beside the dump they were split from and are named after
        # it, so next year's dump can't quietly load this year's records --
        # they simply aren't found under its own name.
        return f"{self._shard_base()}_{n:03d}.jsonl.gz"

    def existing_shards(self):
        """Every complete shard file of this dump, by number."""
        found = {}
        for fn in glob.glob(f"{self._shard_base()}_*.jsonl.gz"):
            m = re.search(r"_(\d+)\.jsonl\.gz$", fn)
            if m:
                found[int(m.group(1))] = fn
        return found

    def shards_ready(self, count):
        """Whether exactly shards 0..count-1 of this dump exist, written
        no earlier than the dump itself."""
        found = self.existing_shards()
        if sorted(found) != list(range(count)):
            return False
        dump = os.path.getmtime(self.in_path) if os.path.exists(self.in_path) else 0
        return all(os.path.getmtime(fn) >= dump for fn in found.values())

    def remove_shards(self):
        """Delete this dump's shards, finished or not: a new dump makes
        them stale, and a stale shard would be loaded in place of it."""
        for fn in [*self.existing_shards().values(), *glob.glob(f"{self._shard_base()}_*.jsonl.gz*.tmp")]:
            os.remove(fn)
            logger.info(f"Removed {fn}")

    def find_shards(self):
        # Shards are written to a .tmp name and renamed once complete, so
        # anything visible here is a whole shard.
        found = self.existing_shards()
        if not found:
            return []
        missing = [n for n in range(max(found) + 1) if n not in found]
        if missing:
            # Loading the rest would look like it worked and silently drop
            # every record those slices held
            raise ValueError(
                f"orcid shards {missing} are missing from {self._shard_base()}_*.jsonl.gz; "
                f"re-run lux download --source orcid (or OrcidLoader.split for those slices), "
                f"or delete the shards to load from {self.in_path} instead"
            )
        return [found[n] for n in range(max(found) + 1)]

    def prepare(self, my_slice=-1, max_slice=-1, load_type="records", max_records=-1,
                progress=null_progress, path=None, path_type=None):
        """As the base class (the archive, ``tar.gz/other``, is the
        source's ``dumpFileType``); then, when the archive has been split
        (`split`), its shards are read in its place: each is one file of
        ``<identifier><TAB><JSON>`` lines holding only the members with
        data, and a worker takes every N-th shard whole, so none reads
        another's. The number of shards and of workers need not match.
        `path` (``lux load --file``) names another archive, whose own
        shards are looked for."""
        super().prepare(my_slice, max_slice, load_type, max_records,
                        progress=progress, path=path, path_type=path_type)
        if self.load_type != "records" or path_type:
            return self
        if path is not None:
            self.in_path = path
        if self.total <= 0:
            # for the bar only
            self.total = TOTAL_MEMBERS
            self.increment_total = False
        shards = self.find_shards() if self.in_path else []
        if shards:
            fmt = self.process_fmt(self.SHARD_TYPE)
            self.my_files = [{"path": fn, "fmt": fmt, "slice": "files"} for fn in shards]
            logger.info(f"{self.name}: loading the {len(shards)} shards of {self.in_path}")
        return self

    def should_process_item(self, child):
        """Of the archive's members, the XML ones."""
        if isinstance(child, Pointer):
            return child.get_name().endswith("xml")
        return True

    def post_process_other(self, data):
        """A member of the archive: kept as ``{"xml": ...}`` when it has
        data (`should_load`), as `split` writes it to a shard."""
        if not self.should_load(data.encode("utf-8")):
            return None
        return {"xml": data}

    def split(self, slicen=None, maxSlice=None):
        """Write the archive out as JSONL shards, ready to load.

        The archive is one gzip stream, so it can't be seeked into: every
        loader worker has to walk all 57GB to find its own slice, and 56% of
        what it decompresses is then dropped by should_load(). Doing that walk
        once per environment is the cost this removes -- afterwards each worker
        reads only the records it will store, out of a file of its own.

        With a slice, this writes that one shard, so the walk can be run in
        parallel; without one it writes all maxSlice shards in a single pass.
        Either way shard n holds the same records, so the two can be mixed.

        The filter is baked into the shards, so re-run this if should_load()
        changes. A single pass first removes every shard of this dump, so
        none from an earlier split (or a larger shard count) is left to be
        loaded beside the new ones."""
        if maxSlice is None:
            maxSlice = 1
        mine = [slicen] if slicen is not None else list(range(maxSlice))
        if slicen is None:
            self.remove_shards()

        # Shards are written under a .tmp name (`Replacing`) and renamed
        # once the walk finishes, so a split that dies partway leaves
        # nothing that find_shards() will mistake for a complete shard.
        paths = {n: self.shard_path(n) for n in mine}
        writers = {}
        try:
            for n in mine:
                writers[n] = Replacing(paths[n], gz=True, compresslevel=GZIP_LEVEL)
        except BaseException:
            for w in writers.values():
                w.discard()
            raise
        handles = {n: w.fh for n, w in writers.items()}
        kept = {n: 0 for n in mine}
        logger.info(f"Writing {len(mine)} of {maxSlice} shards: {', '.join(paths[n] for n in mine)}")

        ttl = self.total if self.total > 0 else TOTAL_MEMBERS
        # the bar counts every member walked past: each pass reads them all
        self.progress(total=ttl, completed=0, description=f"orcid: splitting into {maxSlice} files")
        tf = tarfile.open(self.in_path, "r:gz")
        nxt = tf.next()
        x = 0
        mine_x = 0
        done_x = 0
        start = time.time()
        try:
            while nxt is not None:
                if not nxt.name.endswith('xml'):
                    nxt = tf.next()
                    continue
                # Which shard a record belongs to is decided by its place among
                # the XML members: shard n holds every maxSlice-th from the n-th
                self.progress(advance=1)
                fh = handles.get(x % maxSlice)
                if fh is None:
                    x += 1
                    nxt = tf.next()
                    continue
                mine_x += 1
                ident = nxt.name.rsplit('/', 1)[-1].replace('.xml', '')
                rech = tf.extractfile(nxt)
                data = rech.read()
                rech.close()
                if self.should_load(data):
                    done_x += 1
                    kept[x % maxSlice] += 1
                    fh.write(f"{ident}\t{json.dumps({'xml': data.decode('utf-8')})}\n")
                nxt = tf.next()
                x += 1
        except BaseException:
            for w in writers.values():
                w.discard()
            raise
        finally:
            tf.close()

        for n, path in paths.items():
            writers[n].commit()
            logger.info(f"Wrote {kept[n]} records to {path} "
                  f"({os.path.getsize(path)/1e9:.1f}GB)")
        pct = f" ({done_x / mine_x * 100:.1f}%)" if mine_x else ""
        logger.info(f"{done_x} records with data{pct} from {mine_x} members in "
                    f"{time.time() - start:.0f}s")
