"""Deterministic identity resolution for the reconcile phase.

Replaces per-record, in-flight YUID minting/merging (the reference
manager's old ``manage_identifiers``, since removed) with a four step
flow whose output is a pure function of the input assertions,
independent of worker count and scheduling:

1. During reconciliation each worker slice logs sameAs *assertions*
   (subject, object, asserter) to an append-only file, its `AssertionLog`.
   URIs are shortened to the same curie form the idmap stores internally
   (``aat:300010001##quaType``) and each line is written in canonical order
   -- lesser URI, greater URI, then the asserting record -- so the file can
   be sorted and streamed without loading it into memory. No idmap writes
   happen during reconciliation.
2. After all slices finish, identify (`phases/identify.resolve_identity`:
   ``lux identify``, or the reconcile driver's tail) resolves the assertion files
   into voted pair-edges and clusters them with a constrained union-find:
   edges are processed most-voted-first (lexicographic tie-break) and a
   union is refused when any differentFrom pair spans the two clusters --
   the constraint applies to the whole cluster regardless of which records
   contributed the links. Refused assertions are reported with their
   asserters so conflict policy can evolve without touching the engine.
3. Each cluster is assigned a YUID: members vote to reuse the YUID they
   held in the previous build (so adding a URI to a cluster never changes
   its identity); competing claims after a cluster split are resolved by
   voter count with deterministic tie-breaks; only clusters with no prior
   YUID mint uuid5(min member). The resulting map is written to the idmap
   in batches (``assign_bulk``) for the merge phase to read.
4. Presence: the idmap's registry is dumped and diffed against the YUIDs
   assigned. A registered YUID no cluster took is marked missing (its
   ``missing_since``), one that came back is marked present again
   (``record_presence``). The members the same way, from the map dump the
   prior lookup took: a member URI no cluster took is marked missing on
   the member table, one that came back cleared
   (``record_member_presence``).

At production scale (~45M records, tens of millions of URIs) the whole flow
is executed by ``resolve_identity`` as a sequence of unix ``sort`` passes
over temporary files with streaming Python in between, so peak memory
scales with the *non-singleton* subgraph (URIs that share a cluster with at
least one other URI) rather than with the total record count. The bulk of
records are singletons -- a URI with no equivalents -- and never enter the
in-memory union-find at all.

"""

import logging
import os
import shutil
import subprocess
import tempfile
import time
import uuid
from collections import defaultdict
from contextlib import contextmanager


from lux_pipeline.log import event
from lux_pipeline.process.utils.batches import in_batches
from lux_pipeline.process.utils.io import size_text
from lux_pipeline.process.utils.timing import PhaseTimer, timing_out_dir
from lux_pipeline.process.work_files import WorkFiles
from lux_pipeline.config import CONTROL_CHARS

logger = logging.getLogger("lux_pipeline")

def live_cluster(idmap, key):
    """``(yuid, members)`` of `key` (a full ``##qua`` URI) in the live map,
    or ``(None, None)`` when the map does not hold it: its YUID, then the
    YUID's members, each asked with ``get_multi(..., strict=True)``, so a
    failed lookup raises rather than reading as "not in the map"
    (`get_cluster` falls back to `get` on an error, which could hide one).
    Members are full URIs, `key` among them; update tokens are not
    members."""
    yuid = idmap.get_multi([key], strict=True).get(key)
    members = idmap.get_multi([yuid], strict=True).get(yuid) if isinstance(yuid, str) and yuid else None
    if not isinstance(yuid, str) or not yuid:
        return None, None
    members = {m for m in (members or ()) if not (m.startswith("__") and m.endswith("__"))}
    members.add(key)
    return yuid, members


# ---------------------------------------------------------------------------
# Union-find implementation
# ---------------------------------------------------------------------------


class DSU:
    def __init__(self):
        self.parent = {}
        self.size = {}

    def add(self, x):
        if x not in self.parent:
            self.parent[x] = x
            self.size[x] = 1

    def find(self, x):
        root = x
        while self.parent[root] != root:
            root = self.parent[root]
        while self.parent[x] != root:
            self.parent[x], x = root, self.parent[x]
        return root

    def union(self, x, y):
        rx, ry = self.find(x), self.find(y)
        if rx == ry:
            return rx
        # Union by size; ties keep the lexicographically smaller root so
        # the representative is schedule-independent too.
        if (self.size[rx], ry) < (self.size[ry], rx):
            rx, ry = ry, rx
        self.parent[ry] = rx
        self.size[rx] += self.size[ry]
        return rx


class _AssertionFiles(object):
    """What the assertion log and its resolver share: the files' URI form
    (the idmap's short curies, `shorten` / `expand` over its prefix maps),
    where the files are (`work_dir`, `work_files`) and the byte order they
    are sorted in (`_sort_env`)."""

    # where the assertion logs are instead of temp_dir (an update's
    # ``P/work``): the log writes there, `apply_incremental` reads there;
    # `resolve_identity` does not read it
    work_dir = None

    def __init__(self, configs, idmap, work_dir=None):
        self.configs = configs
        self.idmap = idmap
        self.work_dir = work_dir
        self.prefix_in = idmap.prefix_map_in
        self.prefix_out = idmap.prefix_map_out

    @property
    def work_files(self):
        """The `WorkFiles` the assertion logs are in: `work_dir`'s, else
        ``temp_dir``'s."""
        return WorkFiles.for_run(self.configs, self.work_dir)

    def shorten(self, uri):
        if uri.startswith("http"):
            for k, v in self.prefix_in.items():
                if uri.startswith(k):
                    return uri.replace(k, f"{v}:")
        return uri
    
    
    def expand(self, uri):
        if not uri.startswith("http"):
            for k, v in self.prefix_out.items():
                if uri.startswith(k):
                    return uri.replace(f"{k}:", v)
        return uri


    @staticmethod
    def _sort_env():
        """``LC_ALL=C``: byte order == Python str order for UTF-8, so the
        on-disk order matches every in-memory min/max the code does."""
        env = dict(os.environ)
        env["LC_ALL"] = "C"
        return env


class AssertionLog(_AssertionFiles):
    """One reconcile slice's append-only log of sameAs assertions
    (`reconcile_slice`), which identify's `IdentityResolver` reads.

    The log is ``work_files.assertions(my_slice)``: assertions-{slice}.tsv
    in temp_dir, or in `work_dir` for an update. Each line is
    ``lo<TAB>hi<TAB>asserter`` where (lo, hi) are the two URIs of the
    assertion in sorted order and asserter is the record that made it (one
    of the two, in short form). A record with no equivalents logs a
    self-assertion (``s  s  s``) so it still receives a YUID. `close`
    presorts the file.
    """

    # assertions not written because a URI had a control character in it
    # (a tab or newline would split the line into lines nobody wrote);
    # canonicalize refuses such identifiers, so this guards the record's own
    # key and anything that reached here another way
    refused = 0
    refused_example = None

    def __init__(self, configs, idmap, my_slice=-1, work_dir=None):
        super().__init__(configs, idmap, work_dir)
        self.my_slice = my_slice
        self.filename = self.work_files.assertions(my_slice)
        # opened on the first write, not here -- see _writer()
        self.fh = None


    def _writer(self):
        """Open the assertion log on the first write, never in __init__.

        Until 2026-12 the log and the resolver were one class,
        `IdentityResolver`, and identify (`phases/identify.resolve_identity`)
        constructed it purely to *resolve*, with no slice. When __init__
        opened the log, it took the `my_slice == -1` branch and opened
        "assertions-single.tsv" in "w" mode as a side effect. In an
        unsliced build that is exactly the file the reconcile slice had just
        written, so identify truncated its own input before reading it, then
        resolved an empty assertion set: nodes=0, pairs=0, clusters=0,
        nothing written to the idmap, exit 0. Silent, because the zero-byte
        file it had just created was enough to satisfy resolve_identity's
        "did reconcile run?" glob guard, which counts files rather than
        bytes.

        A resolver has no log to open now, and a log that is never written
        never creates a file. That also sharpens the guard: a build where
        every slice emitted nothing leaves no files at all and raises,
        instead of succeeding with an empty map.
        """
        if self.fh is None:
            if self.work_dir:
                os.makedirs(self.work_dir, exist_ok=True)
            self.fh = open(self.filename, "w", buffering=1024 * 1024)
        return self.fh


    def write_record(self, rec):
        """Log the record's equivalence assertions (with the qua handling
        the old ``manage_identifiers`` had). A record with no equivalents logs a
        self-assertion so it still receives a YUID."""
        if not rec or "data" not in rec or "id" not in rec["data"]:
            return
        recid = rec["data"]["id"]
        typ = rec["data"]["type"]
        qrecid = self.shorten(self.configs.make_qua(recid, typ))
        if CONTROL_CHARS.search(qrecid):
            self._refuse(qrecid)
            return
        fh = self._writer()
        wrote = False
        for eq in rec["data"].get("equivalent", []):
            eqid = eq.get("id")
            if not eqid or eqid == recid:
                continue
            qeq = self.shorten(self.configs.make_qua(eqid, typ))
            if CONTROL_CHARS.search(qeq):
                self._refuse(qeq)
                continue
            lo, hi = (qrecid, qeq) if qrecid <= qeq else (qeq, qrecid)
            fh.write(f"{lo}\t{hi}\t{qrecid}\n")
            wrote = True
        if not wrote:
            fh.write(f"{qrecid}\t{qrecid}\t{qrecid}\n")
        # No flush per record: that was a write syscall for every one of tens
        # of millions of records. close() flushes, and a worker that dies
        # mid-slice has to be re-run anyway -- its assertions are only
        # consumed once every slice has finished.

    def _refuse(self, uri):
        self.refused += 1
        if self.refused_example is None:
            self.refused_example = uri

    def close(self):
        if self.refused:
            logger.warning(f"{self.refused} assertion(s) not written: a URI with a control "
                           f"character in it, as {self.refused_example!r}")
            self.refused, self.refused_example = 0, None
        # None when nothing was ever written -- there is no handle to close
        # and, deliberately, no file on disk either
        if self.fh is not None:
            self.fh.close()
            self.fh = None
            self._presort()

    def _presort(self):
        """Sort the slice's own assertion file in place, so the resolver's
        first and largest sort -- every slice's assertions together --
        becomes a merge. The slices run in parallel and each file is a
        worker's share, so the sorting happens on 24 cores during reconcile
        instead of on one afterwards. Whole-line byte order, as the
        resolver sorts (see `_sort`). Best effort: the resolver checks
        every input with ``sort -c`` and sorts it itself when one is not."""
        try:
            subprocess.run(["sort", "-o", self.filename, self.filename],
                           env=self._sort_env(), check=True,
                           stderr=subprocess.PIPE)
        except (OSError, subprocess.CalledProcessError) as e:
            logger.warning(f"could not presort {self.filename}: {e}")


class IdentityResolver(_AssertionFiles):
    """Resolves every reconcile slice's assertion log (`AssertionLog`) into
    the identity map: identify's `resolve_identity`, and an update's
    `apply_incremental`.
    """

    # Built by resolve_identity() only: apply_incremental and the pure
    # helpers run with none, and the timing helpers below are harmless then.
    _timer = None
    # The step currently running, so _sort can record itself as nested inside
    # it. The name matters: split_stages() treats a dotted name as a child of
    # its prefix, and a sort recorded under a name that does not start with
    # its enclosing step's would be summed alongside it -- which is the
    # double-count that made a phase report -53% unattributed.
    _step_label = None
    # the assertion files `apply_incremental` reads (None:
    # `work_files.assertion_files`); `resolve_identity` does not read it
    files = None

    def __init__(self, configs, idmap, work_dir=None, files=None):
        super().__init__(configs, idmap, work_dir)
        self.files = list(files) if files is not None else None

        self.batch_size = 5000
        # `sort -S`: a share of physical memory, not a fixed 1G. The inputs
        # are 45M-line files, several GB each; a buffer smaller than the
        # input means temporary runs on the disk the build is already bound
        # by, and identify runs alone on the box. `sort` takes a percentage
        # (GNU and BSD both); LUX_SORT_BUFFER overrides.
        self.sort_buffer_size = os.getenv("LUX_SORT_BUFFER", "25%")
        # `sort --parallel`: GNU sort stops at 8 threads on its own
        self.sort_parallel = os.getenv("LUX_SORT_PARALLEL") or str(min(os.cpu_count() or 1, 16))

        self.sorted_path = "assertions.sorted"
        self.edges_path = "edges.tsv"
        self.selfs_path = "selfs.tsv"
        self.selfs_sorted_path = "selfs.sorted"
        self.edges_by_vote_path = "edges.byvote"
        self.clusters_path = "clusters.tsv"
        self.clusters_sorted_path = "clusters.sorted"
        self.prior_path = "clusters.prior"
        self.map_dump_path = "map.tsv"
        self.map_sorted_path = "map.sorted"
        self.members_by_member_path = "clusters.bymember"
        self.prior_by_member_path = "prior.bymember"
        self.claims_path = "claims.tsv"
        self.claims_sorted_path = "claims.sorted"
        self.detail_path = "detail.tsv"
        self.detail_sorted_path = "detail.sorted"
        self.won_path = "won.tsv"
        self.won_sorted_path = "won.sorted"
        self.touched_path = "touched.tsv"
        self.touched_sorted_path = "touched.sorted"
        self.seen_path = "seen.tsv"
        self.seen_sorted_path = "seen.sorted"
        self.registry_dump_path = "registry.tsv"
        self.registry_sorted_path = "registry.sorted"
        # whether map_sorted_path carries the members' missing_since (the
        # bulk prior path, on a map that keeps member presence)
        self._map_has_presence = False

    # --- merge assertion files and load clusters ---
    
    def load_diff_pairs(self, nodes):
        """differentFrom pairs from the pairs store's ``diffs`` (URI ->
        URIs; none with no ``pairs`` record), lifted onto the qua'd node forms present in the graph.
    
        The raw table has no types; a diff between two URIs constrains every
        qua'd form of those URIs, matching how the GlobalReconciler applies
        diffs against equivalent ids irrespective of type.
    
        ``nodes`` are in the idmap's curie form; the full-URI diff keys are
        shortened with ``self.prefix_in`` (`shorten`) to meet them.
        """

        prefix_in = self.prefix_in
        diffs = set()
        by_uri = defaultdict(list)

        # the pairs store's different-from pairs (docs/artifacts.md, Pairs)
        from lux_pipeline.artifacts.stores.pairs import PairsStore
        if not PairsStore.configured(self.configs):
            logger.warning("No pairs artifact configured; clustering without different-from "
                           "pairs")
            return diffs
        store = PairsStore.opened(self.configs)
        if store is None:
            logger.error("the pairs artifact is not made: clustering without different-from "
                         "pairs (lux artifact --type pairs)")
            return diffs
        diff_items = store.items("diffs")

        for n in nodes:
            by_uri[n.split("##qua")[0]].append(n)
        
        def key_of(uri):
            return self.shorten(uri).split("##qua")[0]
    
        # items() is one cursor scan; keys() plus a lookup per key was a
        # scan and then a fresh transaction and B-tree descent per entry.
        for k, vals in diff_items:
            if isinstance(vals, str):
                vals = [vals]
            ks = key_of(k)
            srcs = by_uri.get(ks)
            if not srcs:
                continue
            for v in vals:
                for qa in srcs:
                    for qb in by_uri.get(key_of(v), ()):
                        if qa == qb:
                            continue
                        diffs.add((qa, qb) if qa < qb else (qb, qa))
        return diffs
    
    def _constrained_union(self, dsu, edge_stream, diffs, want_conflicts=True):
        """Run the constrained union-find, consuming ``edge_stream`` -- an
        iterable of ``(a, b, votes)`` already ordered most-voted-first, then by
        pair -- against the ``diffs`` enemy set. Shared by the in-memory
        ``cluster`` and the streaming path so both refuse the same links.
    
        Returns a list of conflict dicts (without asserters filled in, since the
        streaming caller attaches those from disk). ``dsu`` must already contain
        every node that can be unioned.
        """
        enemies = defaultdict(set)
        for (a, b) in diffs:
            ra, rb = dsu.find(a), dsu.find(b)
            if ra != rb:
                enemies[ra].add(rb)
                enemies[rb].add(ra)
    
        conflicts = []
        for a, b, votes in edge_stream:
            if a == b:
                continue
            ra, rb = dsu.find(a), dsu.find(b)
            if ra == rb:
                continue
            if rb in enemies[ra]:
                if want_conflicts:
                    conflicts.append({
                        "pair": [a, b],
                        "votes": votes,
                        "cluster_sizes": [dsu.size[ra], dsu.size[rb]],
                    })
                continue
            merged = dsu.union(a, b)
            loser = rb if merged == ra else ra
            if enemies[loser]:
                for e in enemies.pop(loser):
                    enemies[e].discard(loser)
                    enemies[e].add(merged)
                    enemies[merged].add(e)
        return conflicts
    
    
    def cluster(self, edges, diffs):
        """Constrained union-find over voted edges (in-memory reference).
    
        Returns (clusters keyed by min member, refused-assertion report).
        Processing order is fixed (votes desc, then pair) so the partition is
        deterministic; when an assertion conflicts with a differentFrom
        constraint, the side with more independent support wins the disputed
        node and the refused link is reported rather than silently dropped.
        """
        dsu = DSU()
        for (a, b) in edges:
            dsu.add(a)
            dsu.add(b)
        for (a, b) in diffs:
            dsu.add(a)
            dsu.add(b)
    
        order = sorted(edges.items(), key=lambda kv: (-len(kv[1]), kv[0]))
        stream = ((a, b, len(asserters)) for (a, b), asserters in order)
        conflicts = self._constrained_union(dsu, stream, diffs)
        # attach asserters for the (rare) refused links
        want = {(c["pair"][0], c["pair"][1]): c for c in conflicts}
        for (a, b), asserters in edges.items():
            c = want.get((a, b))
            if c is not None:
                c["asserters"] = sorted(asserters)
        for c in conflicts:
            c.setdefault("asserters", [])
    
        clusters = defaultdict(list)
        for node in dsu.parent:
            clusters[dsu.find(node)].append(node)
        out = {}
        for members in clusters.values():
            members.sort()
            out[members[0]] = members
        conflicts.sort(key=lambda c: (c["pair"][0], c["pair"][1]))
        return out, conflicts
    
    
    # ---------------------------------------------------------------------------
    # YUID assignment
    # ---------------------------------------------------------------------------
    
    def mint_yuid(self, cluster_key):
        """Deterministic mint for clusters with no prior YUID:
        uuid5 of the cluster's canonical (min) member, in the same
        {internal_uri}{slug}/{uuid} shape as IdMap.mint."""
        base = self.configs.internal_uri
        typ = ""
        if self.configs.is_qua(cluster_key):
            typ = self.configs.split_qua(cluster_key)[1]
        # The qua carries the parent type, so subtypes (e.g. Material) share
        # their parent's slug; cosmetic difference only from IdMap.mint.
        slug = self.configs.ok_record_types.get(typ, "")
        namespace = uuid.uuid5(uuid.NAMESPACE_URL, base)
        uu = str(uuid.uuid5(namespace, cluster_key))
        if slug:
            return f"{base}{slug}/{uu}"
        else:
            raise ValueError(f"no slug for cluster key {cluster_key}")    
    
    def _best_claim(self, prior_values):
        """Given the prior YUIDs held by a cluster's members (Nones/blanks
        allowed), return (best_yuid, votes) or None if no member had a prior.
        Most votes wins; ties break to the lexicographically smallest YUID --
        identical for the in-memory and streaming assignment paths."""
        tally = defaultdict(int)
        for y in prior_values:
            if y:
                tally[y] += 1
        if not tally:
            return None
        top = max(tally.values())
        best = min(y for y, n in tally.items() if n == top)
        return best, tally[best]
    
    
    def assign(self, clusters, prior):
        """cluster (keyed by min member) -> YUID (in-memory reference).
    
        Members vote for the YUID they held in the prior idmap; most voters
        wins (tie: lexicographically smallest YUID), so adding new URIs to a
        cluster never changes its identity. If a cluster split leaves two
        clusters claiming one YUID, the claim with more voters (tie: smaller
        cluster key) keeps it and the loser mints.
        """
        claims = defaultdict(list)
        for key, members in clusters.items():
            claim = self._best_claim(prior.get(m) for m in members)
            if claim:
                best, votes = claim
                claims[best].append((votes, key))
    
        assigned = {}
        for yuid, claimants in claims.items():
            claimants.sort(key=lambda vc: (-vc[0], vc[1]))
            assigned[claimants[0][1]] = yuid
    
        result = {}
        for key in clusters:
            y = assigned.get(key)
            if y is None:
                y = self.mint_yuid(key)
            result[key] = y
        return result
    
    
    # ---------------------------------------------------------------------------
    # idmap interaction
    # ---------------------------------------------------------------------------
    

    def fetch_prior(self, members):
        """Member -> YUID lookup from the current idmap, in batches.
        In-memory reference for the streaming path (`_fetch_prior_stream`);
        not called by the pipeline."""
        prior = {}
        for chunk in in_batches(members, self.batch_size):
            for m, val in self.idmap.get_multi(chunk).items():
                # A member key resolves to a single YUID; anything else here
                # would be a yuid key, which members never are
                if isinstance(val, str) and val:
                    prior[m] = val
        return prior
    
    
    def apply_assignments(self, clusters, yuids, prior):
        """Load the resolved identity map into the idmap. In-memory
        reference for `_apply_stream`, which resolve_identity uses; not
        called by the pipeline.

        Writes through ``assign_bulk`` as `_apply_stream` does: member ->
        yuid and yuid -> members. Members that moved between YUIDs leave
        their old one; YUIDs left with no members are deleted
        (`_delete_dead_yuids`).
        """
        touched_old = set()
        stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}

        for part in in_batches(clusters.items(), self.batch_size):
            batch = []
            for key, members in part:
                yuid = yuids[key]
                for m in members:
                    old = prior.get(m)
                    if old and old != yuid:
                        touched_old.add(old)
                batch.append((yuid, list(members), prior))
            got = self.idmap.assign_bulk(batch)
            for k in stats:
                stats[k] += got.get(k, 0)

        stats["deleted_yuids"] = self._delete_dead_yuids(sorted(touched_old))
        return stats
    
    
    def _delete_dead_yuids(self, old_keys):
        """Remove YUIDs that lost all their real members.

        ``old_keys`` is an iterable of full YUID URIs. What "empty" means
        differs per backend -- a redis set holding only update tokens, a
        postgres registry row with no member rows -- so the backend decides."""
        return self.idmap.delete_empty_yuids(list(old_keys))
    
    
    # ---------------------------------------------------------------------------
    # Streaming resolution 
    # ---------------------------------------------------------------------------
    
    # ---------------------------------------------------------- progress
    # resolve_identity used to print nothing until it was completely done, so
    # a two-hour run was indistinguishable from a hung one -- you could not
    # tell whether it was still on the first sort or most of the way through.
    # The step boundaries were already marked in commented-out print()s; these
    # make them observable, and add them up into the same timing JSON every
    # other phase writes so lux timing-report can roll it in.

    @contextmanager
    def _step(self, label):
        """One stage of resolve_identity: announced, timed, and reported."""
        self._say(f"  {label} ...")
        t0 = time.time()
        stage = self._timer.stage(label) if self._timer else None
        if self._timer:
            self._timer.mark(label)
        if stage is not None:
            stage.__enter__()
        outer, self._step_label = self._step_label, label
        try:
            yield
        finally:
            self._step_label = outer
            if stage is not None:
                stage.__exit__(None, None, None)
            self._say(f"  {label} done in {self._hms(time.time() - t0)}")

    def _say(self, line):
        """Logged at INFO; the handler flushes each line, because the whole
        point is watching it from outside."""
        logger.info(line)

    @staticmethod
    def _hms(seconds):
        m, s = divmod(int(seconds), 60)
        h, m = divmod(m, 60)
        return f"{h}h{m:02d}m{s:02d}s" if h else (f"{m}m{s:02d}s" if m else f"{s}s")

    def _sort(self, inputs, output, keys, tmpdir, merge=False):
        """Run ``LC_ALL=C sort`` (byte order == Python str order for UTF-8, so
        the on-disk order matches every in-memory min/max the code does).

        `keys` is empty for a file whose order is its whole line. Every file
        here is tab-separated with no tab inside a field, and a tab sorts
        below every other byte, so field-by-field order on all the fields is
        whole-line order -- and without keys `sort` compares lines with one
        memcmp instead of locating fields in every comparison. Keys are
        only given where the order really is not the line: most-voted-first
        edges, claims, the member column of a root/member file.

        `merge` is ``sort -m``: the inputs are already sorted (every one
        checked by `_all_sorted`) and only need interleaving, one linear
        pass with no buffer and no temporary runs.

        Announces itself before starting rather than after finishing: a dozen
        of these run per phase and one of them is usually where the time goes, so
        the useful line is the one that tells you what you are waiting for.
        """
        size = 0
        for i in inputs:
            try:
                size += os.path.getsize(i)
            except OSError:
                pass
        name = os.path.basename(str(output))
        how = "merge" if merge else f"-S {self.sort_buffer_size}"
        self._say(f"    sort -> {name} ({size_text(size)}, {how}) ...")
        t0 = time.time()
        cmd = ["sort", *keys, "-t", "\t", "-T", tmpdir, "-S", self.sort_buffer_size,
               f"--parallel={self.sort_parallel}"]
        if merge:
            cmd.append("-m")
        cmd += ["-o", output, *[str(i) for i in inputs]]
        subprocess.run(cmd, env=self._sort_env(), check=True)
        el = time.time() - t0
        rate = f", {size_text(size / el)}/s" if el > 0.5 and size else ""
        self._say(f"    sort -> {name} done in {self._hms(el)}{rate}")
        if self._timer:
            # nested under the step that contains it, so the stage table adds
            # up -- see the note on _step_label
            prefix = self._step_label or "sort"
            self._timer.add(f"{prefix}.sort:{name}", el)

    def _all_sorted(self, inputs):
        """Whether every input is already in whole-line byte order: ``sort
        -c`` on each, all at once (one linear read apiece, in parallel), so
        `_sort` can merge instead of sort. A slice presorts its file when
        it closes; this is what makes that safe to rely on, since ``sort
        -m`` over an unsorted input silently produces nonsense."""
        env = self._sort_env()
        procs = [subprocess.Popen(["sort", "-c", str(i)], env=env,
                                  stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
                 for i in inputs]
        unsorted = [str(i) for i, pr in zip(inputs, procs) if pr.wait() != 0]
        if unsorted:
            self._say(f"    {len(unsorted)} of {len(inputs)} assertion files not presorted "
                      f"(e.g. {os.path.basename(unsorted[0])}); sorting")
        return not unsorted
    
    
    def _iter_tsv(self, path):
        with open(path) as fh:
            for line in fh:
                yield line.rstrip("\n").split("\t")
    
    
    def _grouped(self, path):
        """Yield (key, [rows]) for runs of rows sharing the first column. The
        file must already be sorted on that column."""
        cur = None
        batch = []
        for parts in self._iter_tsv(path):
            k = parts[0]
            if cur is None:
                cur = k
            if k != cur:
                yield cur, batch
                cur, batch = k, []
            batch.append(parts)
        if batch:
            yield cur, batch
    
    
    def _aggregate_edges(self):
        """Stream the sorted assertions; collapse each (a,b) run to one voted
        edge (distinct asserters = votes). Real edges (a!=b) go to edges_path
        and their endpoints into the returned dsu_nodes set (the one large
        in-memory structure -- non-singleton nodes only); self-markers (a==b)
        have their node written to selfs_path for the singleton pass."""
        dsu_nodes = set()
        n_edges = 0
        with open(self.edges_path, "w") as fe, open(self.selfs_path, "w") as fs:
            cur = None
            votes = 0
            last_as = None
            for parts in self._iter_tsv(self.sorted_path):
                if len(parts) != 3:
                    continue
                a, b, asserter = parts
                key = (a, b)
                if key != cur:
                    if cur is not None:
                        if cur[0] == cur[1]:
                            fs.write(f"{cur[0]}\n")
                        else:
                            fe.write(f"{cur[0]}\t{cur[1]}\t{votes}\n")
                            dsu_nodes.add(cur[0])
                            dsu_nodes.add(cur[1])
                            n_edges += 1
                    cur = key
                    votes = 0
                    last_as = None
                if asserter != last_as:
                    votes += 1
                    last_as = asserter
            if cur is not None:
                if cur[0] == cur[1]:
                    fs.write(f"{cur[0]}\n")
                else:
                    fe.write(f"{cur[0]}\t{cur[1]}\t{votes}\n")
                    dsu_nodes.add(cur[0])
                    dsu_nodes.add(cur[1])
                    n_edges += 1
        return dsu_nodes, n_edges
    
    
    def _attach_asserters(self, conflicts):
        """Fill in the asserter lists for the (rare) refused links by a single
        scan of the sorted assertions -- the vote aggregation dropped asserter
        identities, but conflicts are few so we recover them by pair."""
        want = {(c["pair"][0], c["pair"][1]): set() for c in conflicts}
        if want:
            for parts in self._iter_tsv(self.sorted_path):
                if len(parts) != 3:
                    continue
                a, b, asserter = parts
                s = want.get((a, b))
                if s is not None:
                    s.add(asserter)
        for c in conflicts:
            c["asserters"] = sorted(want.get((c["pair"][0], c["pair"][1]), ()))
    
    
    def _build_clusters(self, dsu_nodes, diffs):
        """Constrained union-find over the vote-ordered edge file; write
        ``root<TAB>member`` for every non-singleton node, grouped by root,
        and return the conflict report (asserters not yet attached).

        Grouped, not sorted: everything that reads the clusters file either
        wants its groups (`_grouped`, the probe prior path) or re-sorts it
        by member (the bulk prior path), so writing the groups here is what
        lets the 45M-line sort by root that used to follow go."""
        dsu = DSU()
        for n in dsu_nodes:
            dsu.add(n)
        stream = ((a, b, int(v)) for a, b, v in self._iter_tsv(self.edges_by_vote_path))
        conflicts = self._constrained_union(dsu, stream, diffs)
        groups = defaultdict(list)
        for node in dsu.parent:
            groups[dsu.find(node)].append(node)
        with open(self.clusters_path, "w") as fh:
            for root, members in groups.items():
                for node in members:
                    fh.write(f"{root}\t{node}\n")
        conflicts.sort(key=lambda c: (c["pair"][0], c["pair"][1]))
        return conflicts


    def _append_singletons(self, dsu_nodes):
        """Every distinct self-marked node that is not in a real cluster is its
        own singleton cluster: appended to the clusters file as a group of
        one, so the file stays grouped by root."""
        n = 0
        prev = None
        with open(self.clusters_path, "a") as fh:
            for parts in self._iter_tsv(self.selfs_sorted_path):
                node = parts[0]
                if node == prev:
                    continue
                prev = node
                if node not in dsu_nodes:
                    fh.write(f"{node}\t{node}\n")
                    n += 1
        return n
    
    
    def _fetch_prior_stream(self, tmpdir):
        """member -> prior YUID for every member, as
        ``root<TAB>member<TAB>prior`` grouped by root (prior blank when the
        member had none).

        Two implementations with identical output. The probe version asks the
        backend a thousand keys at a time; the bulk version takes the whole
        map in one scan and merge-joins it. Which one runs depends on whether
        the backend's own table is the whole answer -- redis cannot dump at
        all, and the subsidiary map's is a partial view of its master -- and
        on LUX_PRIOR_PROBE, which forces the probe version if the bulk path
        ever needs to be taken out of the line."""
        if os.getenv("LUX_PRIOR_PROBE") or not getattr(
                self.idmap, "supports_member_dump", False):
            return self._fetch_prior_probe()
        return self._fetch_prior_bulk(tmpdir)

    def _fetch_prior_probe(self):
        """Batched member -> prior-YUID lookup, streamed. Reads the by-root
        clusters file and writes ``root<TAB>member<TAB>prior`` (prior blank when
        the member had none), preserving order so the file stays grouped."""
        with open(self.prior_path, "w") as fout:
            for chunk in in_batches(self._iter_tsv(self.clusters_path), self.batch_size):
                got = self.idmap.get_multi([member for _root, member in chunk])
                for (root, member) in chunk:
                    val = got.get(member)
                    prior = val if isinstance(val, str) and val else ""
                    fout.write(f"{root}\t{member}\t{prior}\n")

    def _fetch_prior_bulk(self, tmpdir):
        """The same file, from one scan of the map instead of 45M probes.

        This phase looks up every member of every cluster, every run -- that
        is how it discovers what changed, so its cost does not fall when a
        build changes almost nothing. Probing for all of them costs a btree
        descent into idmap_pkey per key plus a heap fetch per hit, and was
        measured at 2.63 hours. Here it is a sequential scan, two sorts of
        the map dump and the member list, a linear merge, and one sort back
        into root order for the consumer.

        The two versions produce the same groups with the same rows; the
        order of the groups differs (this one's are sorted by root, the
        probe's follow the clusters file) and nothing downstream reads
        order, only grouping -- claims and detail are sorted afresh."""
        t0 = time.time()
        # On a map that keeps member presence the dump carries each
        # member's missing_since as a third column, which _merge_prior
        # ignores and the member presence step reads: one scan of the
        # member table for both.
        presence = self._keeps_member_presence()
        with open(self.map_dump_path, "w") as fh:
            n = self.idmap.dump_members(fh, presence=True) if presence \
                else self.idmap.dump_members(fh)
        self._map_has_presence = presence
        self._say(f"    dumped {n:,} map rows in {self._hms(time.time() - t0)}")
        if self._timer:
            self._timer.add("fetch_prior.dump:map", time.time() - t0)
        self._sort([self.map_dump_path], self.map_sorted_path, [], tmpdir)
        self._sort([self.clusters_path], self.members_by_member_path,
                   ["-k2,2"], tmpdir)
        self._merge_prior(self.members_by_member_path, self.map_sorted_path,
                          self.prior_by_member_path)
        self._sort([self.prior_by_member_path], self.prior_path, [], tmpdir)

    def _merge_prior(self, members_path, map_path, out_path):
        """Merge-join two files sorted on the member column, one pass each.

        Both were sorted by LC_ALL=C `sort`, and UTF-8 byte order is python
        str order, so a plain `<` advances the map side correctly. The map
        holds the short form of the yuid, which expand() turns into the full
        URI the probe version got back from get_multi."""
        t0 = time.time()
        rows = self._iter_tsv(map_path)
        cur = next(rows, None)
        with open(out_path, "w") as fout:
            for parts in self._iter_tsv(members_path):
                root, member = parts[0], parts[1]
                while cur is not None and cur[0] < member:
                    cur = next(rows, None)
                prior = ""
                if cur is not None and cur[0] == member and len(cur) > 1 and cur[1]:
                    prior = self.expand(cur[1])
                fout.write(f"{root}\t{member}\t{prior}\n")
        if self._timer:
            self._timer.add("fetch_prior.merge:prior", time.time() - t0)
        
    def _emit_claims(self):
        """Per cluster (grouped by root): compute the full-URI cluster key (min
        over expanded members -- byte-identical to the in-memory min member),
        tally prior YUIDs into one claim, and write the detail rows the apply
        pass needs. Returns the cluster count."""

        n_clusters = 0
        with open(self.claims_path, "w") as fc, open(self.detail_path, "w") as fd:
            for _root, rows in self._grouped(self.prior_path):
                members = [(r[1], r[2] if len(r) > 2 else "") for r in rows]
                full_key = min(self.expand(m) for m, _ in members)
                claim = self._best_claim(p for _, p in members)
                if claim:
                    best, votes = claim
                    fc.write(f"{best}\t{votes}\t{full_key}\n")
                for m, p in members:
                    fd.write(f"{full_key}\t{m}\t{p}\n")
                n_clusters += 1
        return n_clusters
    
    def _resolve_claims(self):
        """Claims are sorted (yuid asc, votes desc, key asc), so the first row of
        each yuid group is the winner; it keeps the YUID, everyone else mints."""
        with open(self.won_path, "w") as fh:
            for yuid, rows in self._grouped(self.claims_sorted_path):
                winner = rows[0]  # (yuid, votes, full_key)
                fh.write(f"{winner[2]}\t{yuid}\n")
    
    
    def _apply_stream(self):
        """Merge the by-key detail with the by-key winners, minting where a
        cluster kept no prior YUID, and bulk-load the result into the idmap.
        Old yuid keys that lost a member are appended to touched_path for the
        final dead-set sweep; every yuid assigned goes to seen_path (short
        form, one per cluster) for the presence diff."""
        stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}

        won = self._grouped(self.won_sorted_path)
        won_key = None
        won_yuid = None
    
        def advance_to(key):
            nonlocal won_key, won_yuid
            while True:
                if won_key is not None and won_key >= key:
                    return
                try:
                    k, rows = next(won)
                except StopIteration:
                    won_key = None
                    won_yuid = None
                    return
                won_key, won_yuid = k, rows[0][1]
    
        # One batch of clusters at a time, handed to the backend whole: it
        # knows whether that is a redis pipeline or a pair of upserts. Batched
        # by member count, as before, so memory does not scale with the file.
        batch = []
        pending = 0

        def flush():
            nonlocal batch, pending
            if not batch:
                return
            got = self.idmap.assign_bulk(batch)
            for k in stats:
                stats[k] += got.get(k, 0)
            batch = []
            pending = 0

        with open(self.touched_path, "w") as ftouched, open(self.seen_path, "w") as fseen:
            for full_key, rows in self._grouped(self.detail_sorted_path):
                advance_to(full_key)
                if won_key == full_key:
                    yuid = won_yuid
                else:
                    yuid = self.mint_yuid(full_key)
                fseen.write(f"{self.shorten(yuid)}\n")
                members = []
                prior_map = {}
                for r in rows:
                    member = r[1]
                    prior = r[2] if len(r) > 2 else ""
                    members.append(member)
                    if prior:
                        # Every prior, not just the ones that moved. A member
                        # whose prior already equals the yuid being assigned
                        # needs no write at all, and the backend can only know
                        # that if it is told -- which is 10 of the 14 hours a
                        # measured run spent. apply_assignments has always
                        # handed over the whole prior map; this is the
                        # streaming path catching up with it.
                        prior_map[member] = prior
                        if prior != yuid:
                            # full URI now, not the internal short form: the
                            # sweep takes what every other public call takes
                            ftouched.write(f"{prior}\n")
                    pending += 1
                batch.append((yuid, members, prior_map))
                pending += 1
                if pending >= self.batch_size:
                    flush()
            flush()
        return stats
    
    
    def _distinct(self, path):
        prev = None
        for parts in self._iter_tsv(path):
            if parts and parts[0] != prev:
                prev = parts[0]
                yield prev

    # ---------------------------------------------------------------- presence
    # Which YUIDs this build assigned, recorded on the registry as the
    # complement: the ones it did not. A registered YUID that no cluster took
    # has lost every record that carried it; it is marked missing (as of this
    # build's token), kept so a record that comes back gets its identity
    # back, and expired by `lux pg-maintain --expire-yuids` once it has been
    # missing long enough. Doing it this way round is what keeps the writes
    # proportional to the change: the old form stamped every one of 45M
    # registry rows with the build token, every build, to say "still here".

    def _diff_presence(self, registry_path, seen_path):
        """Merge-join the sorted registry dump (``yuid<TAB>missing_since``,
        blank when current) against the sorted, unique seen list; yield
        ``(kind, short yuid)`` for every difference: ``missing`` (registered,
        not seen, currently marked present), ``returned`` (seen, marked
        missing) and ``new`` (seen, not registered)."""
        seen = (parts[0] for parts in self._iter_tsv(seen_path) if parts and parts[0])
        cur = next(seen, None)
        for parts in self._iter_tsv(registry_path):
            if not parts or not parts[0]:
                continue
            yuid = parts[0]
            missing = parts[1] if len(parts) > 1 else ""
            while cur is not None and cur < yuid:
                yield "new", cur
                cur = next(seen, None)
            if cur == yuid:
                if missing:
                    yield "returned", yuid
                cur = next(seen, None)
            elif not missing:
                yield "missing", yuid
        while cur is not None:
            yield "new", cur
            cur = next(seen, None)

    def _record_presence(self, tmpdir):
        """Dump, sort, diff and hand the differences to the idmap in
        batches. Counts per kind; all zero when the backend has no
        registry to dump (the redis-shaped ones stamp tokens in
        assign_bulk as they always did)."""
        counts = {"yuids_missing": 0, "yuids_returned": 0, "yuids_new": 0}
        # probes: an optional hook only a map with a registry has (Postgres)
        dump = getattr(self.idmap, "dump_registry", None)
        record = getattr(self.idmap, "record_presence", None)
        if dump is None or record is None:
            return counts
        t0 = time.time()
        with open(self.registry_dump_path, "w") as fh:
            n = dump(fh)
        self._say(f"    dumped {n:,} registry rows in {self._hms(time.time() - t0)}")
        if self._timer:
            self._timer.add("presence.dump:registry", time.time() - t0)
        self._sort([self.registry_dump_path], self.registry_sorted_path, [], tmpdir)
        self._sort([self.seen_path], self.seen_sorted_path, ["-u"], tmpdir)
        pending = {"missing": [], "returned": [], "new": []}
        size = 0

        def flush():
            nonlocal size
            got = record(missing=[self.expand(y) for y in pending["missing"]],
                         returned=[self.expand(y) for y in pending["returned"]],
                         new=[self.expand(y) for y in pending["new"]])
            for kind in pending:
                counts[f"yuids_{kind}"] += got.get(kind, 0)
                pending[kind] = []
            size = 0

        for kind, yuid in self._diff_presence(self.registry_sorted_path, self.seen_sorted_path):
            pending[kind].append(yuid)
            size += 1
            if size >= self.batch_size:
                flush()
        if size:
            flush()
        return counts

    
    # ------------------------------------------------------- member presence
    # The same for each member URI: a key the map holds that no cluster took
    # this build has lost its record, even when its YUID lives on through
    # the cluster's other members -- and then nothing else ever reached its
    # row: the YUID is current, so neither the dead-YUID sweep nor the
    # YUID's expiry touches it. It is marked missing (the member table's
    # missing_since), cleared if it comes back, and deleted by
    # `lux pg-maintain --expire-yuids` with the YUIDs. Read from the dump
    # fetch_prior already took (before the apply: a member the apply wrote
    # is one this build saw, and a seen member's mark is cleared whatever
    # the apply did with its row), so it costs no second scan.

    def _keeps_member_presence(self):
        # a probe: an optional hook only the Postgres and memory maps have
        return bool(getattr(self.idmap, "member_presence", False)) and callable(
            getattr(self.idmap, "record_member_presence", None))

    def _diff_member_presence(self, map_path, members_path):
        """Merge-join the sorted map dump (``uri<TAB>yuid<TAB>missing_since``,
        blank when current) against the clusters' members sorted by member
        (``root<TAB>member``); yield ``(kind, member)`` for ``missing`` (in
        the map, current, in no cluster) and ``returned`` (in a cluster,
        marked). A member the map does not hold yet is the apply's to
        insert, current."""
        seen = (parts[1] for parts in self._iter_tsv(members_path) if len(parts) > 1)
        cur = next(seen, None)
        for parts in self._iter_tsv(map_path):
            if not parts or not parts[0]:
                continue
            uri = parts[0]
            missing = parts[2] if len(parts) > 2 else ""
            while cur is not None and cur < uri:
                cur = next(seen, None)
            if cur == uri:
                if missing:
                    yield "returned", uri
            elif not missing:
                yield "missing", uri

    def _record_member_presence(self):
        """Hand the members' presence diff to the idmap in batches. Counts
        per kind; empty when the map keeps no member presence or the dump
        did not carry it (the probe prior path)."""
        if not self._map_has_presence:
            if self._keeps_member_presence():
                self._say("    member presence not kept: the prior lookup probed "
                          "the map instead of dumping it (LUX_PRIOR_PROBE)")
            return {}
        counts = {"members_missing": 0, "members_returned": 0}
        pending = {"missing": [], "returned": []}
        size = 0

        def flush():
            nonlocal size
            got = self.idmap.record_member_presence(**pending)
            for kind in pending:
                counts[f"members_{kind}"] += got.get(kind, 0)
                pending[kind] = []
            size = 0

        for kind, member in self._diff_member_presence(self.map_sorted_path,
                                                       self.members_by_member_path):
            pending[kind].append(member)
            size += 1
            if size >= self.batch_size:
                flush()
        if size:
            flush()
        return counts

    def report_conflicts(self, conflicts, **fields):
        """Each refused link as a ``diffs`` event (`lux_pipeline.log.event`):
        the run's ``errors/diffs-driver.jsonl``, beside its log, where
        reconcile's refused predictions go too. Used to be
        ``identity_conflicts.jsonl`` in whatever directory ``lux`` was
        started from. A line keeps what that file had: the pair, its votes,
        the two clusters' sizes and the records that asserted it."""
        for c in conflicts:
            a, b = c["pair"]
            sizes = c.get("cluster_sizes") or [None, None]
            event("diffs",
                  f"identify refused {a} = {b}: a different-from pair spans their "
                  f"clusters ({sizes[0]} and {sizes[1]} members, {c.get('votes')} vote(s))",
                  failure="refused_link", pair=[a, b], votes=c.get("votes"),
                  cluster_sizes=sizes, asserters=c.get("asserters"), **fields)

    def resolve_identity(self, work_dir=None, keep_temp=False):
        """Resolve the identity map from the assertion logs, streaming through
        unix ``sort`` so peak memory scales with the non-singleton subgraph
        rather than the total record count. Returns stats.
    
        1. sort every assertion line by (a, b, asserter)
        2. stream -> voted real edges + self-markers; collect non-singleton
            nodes (the only large in-memory set)
        3. re-sort edges most-voted-first and run the constrained union-find
        4. singletons (self-marked, not in a real cluster) join as 1-member
            clusters
        5. per cluster: tally prior YUIDs, resolve split contention by sort,
            mint where there is no prior
        6. bulk-load into idmap, then sweep now-empty old YUID sets
        7. diff the registry against the YUIDs assigned: mark the ones no
            cluster took as missing, clear the ones that came back
        """

        # Not built in __init__: only this method times its steps, and a
        # PhaseTimer sets the global that timing.stage() reads.
        self._timer = PhaseTimer("identify", out_dir=timing_out_dir(self.configs))

        # temp_dir's, always: a build's identify, whatever work_dir is
        files = WorkFiles.for_run(self.configs).assertion_files()
        if not files:
            raise ValueError("No assertions-*.tsv files found; did reconcile run?")
        total = sum(os.path.getsize(f) for f in files)
        self._say(f"identify: {len(files)} assertion files, {size_text(total)}")
                    
        if work_dir is None:
            work_dir = self.configs.temp_dir
        td = tempfile.mkdtemp(prefix="identity-", dir=work_dir)
        self.temp_work_dir_path = td

        p = lambda name: os.path.join(td, name)
        succeeded = False
        try:
            self.sorted_path = p("assertions.sorted")
            self.edges_path = p("edges.tsv")
            self.selfs_path = p("selfs.tsv")
            self.selfs_sorted_path = p("selfs.sorted")
            self.edges_by_vote_path = p("edges.byvote")
            self.clusters_path = p("clusters.tsv")
            self.prior_path = p("clusters.prior")
            self.map_dump_path = p("map.tsv")
            self.map_sorted_path = p("map.sorted")
            self.members_by_member_path = p("clusters.bymember")
            self.prior_by_member_path = p("prior.bymember")
            self.claims_path = p("claims.tsv")
            self.claims_sorted_path = p("claims.sorted")
            self.detail_path = p("detail.tsv")
            self.detail_sorted_path = p("detail.sorted")
            self.won_path = p("won.tsv")
            self.won_sorted_path = p("won.sorted")
            self.touched_path = p("touched.tsv")
            self.touched_sorted_path = p("touched.sorted")
            self.seen_path = p("seen.tsv")
            self.seen_sorted_path = p("seen.sorted")
            self.registry_dump_path = p("registry.tsv")
            self.registry_sorted_path = p("registry.sorted")
            self._map_has_presence = False

            with self._step("sort_assertions"):
                # (a, b, asserter) order is whole-line order: see _sort
                self._sort(files, self.sorted_path, [], td,
                           merge=self._all_sorted(files))

            with self._step("aggregate_edges"):
                dsu_nodes, n_edges = self._aggregate_edges()
            self._say(f"      {n_edges:,} voted edges, "
                      f"{len(dsu_nodes):,} non-singleton nodes")

            with self._step("load_diff_pairs"):
                diffs = self.load_diff_pairs(dsu_nodes)
            self._say(f"      {len(diffs):,} differentFrom pairs")

            with self._step("cluster"):
                self._sort([self.edges_path], self.edges_by_vote_path,
                    ["-k3,3nr", "-k1,1", "-k2,2"], td)
                conflicts = self._build_clusters(dsu_nodes, diffs)
                self._attach_asserters(conflicts)
                self.report_conflicts(conflicts)
            self._say(f"      {len(conflicts):,} conflicts")

            with self._step("add_singletons"):
                self._sort([self.selfs_path], self.selfs_sorted_path, ["-u"], td)
                n_singletons = self._append_singletons(dsu_nodes)
            self._say(f"      {n_singletons:,} singletons")

            with self._step("fetch_prior"):
                self._fetch_prior_stream(td)

            with self._step("assign"):
                n_clusters = self._emit_claims()
                self._sort([self.claims_path], self.claims_sorted_path,
                           ["-k1,1", "-k2,2nr", "-k3,3"], td)
                self._resolve_claims()
            self._say(f"      {n_clusters:,} clusters")

            with self._step("apply"):
                self._sort([self.detail_path], self.detail_sorted_path, [], td)
                self._sort([self.won_path], self.won_sorted_path, [], td)
                stats = self._apply_stream()

            with self._step("sweep_dead_yuids"):
                self._sort([self.touched_path], self.touched_sorted_path, ["-u"], td)
                stats["deleted_yuids"] = self._delete_dead_yuids(self._distinct(self.touched_sorted_path))

            # after the sweep, so a YUID it deleted is not first marked missing
            with self._step("presence"):
                stats.update(self._record_presence(td))
            self._say(f"      {stats['yuids_missing']:,} yuids newly missing, "
                      f"{stats['yuids_returned']:,} returned, {stats['yuids_new']:,} registered")

            with self._step("member_presence"):
                got = self._record_member_presence()
                stats.update(got)
            if got:
                self._say(f"      {got['members_missing']:,} members newly missing, "
                          f"{got['members_returned']:,} returned")

            stats.update({
                "pairs": n_edges,
                "nodes": len(dsu_nodes) + n_singletons,
                "diff_pairs": len(diffs),
                "conflicts": len(conflicts),
                "clusters": n_clusters,
                "singletons": n_singletons,
            })
            succeeded = True
            return stats
        finally:
            if self._timer:
                # writes timing-identify-all.json in the run directory,
                # where lux timing-report finds it
                self._timer.finish()
            if not keep_temp:
                # The work files are derived and rebuilt by a rerun.
                shutil.rmtree(td, ignore_errors=True)
                # The assertions are the input, and only reconcile makes
                # them: an identify that failed or was interrupted part way
                # leaves them, so `lux identify` can be run again instead of
                # the whole reconcile. A full reconcile removes any left
                # over before its workers start (`ReconcileManager.clear_stale`).
                if succeeded:
                    for f in files:
                        os.remove(f)
                else:
                    logger.warning(f"identify did not finish: kept the {len(files)} "
                                   f"assertion files for a rerun of lux identify")

    # ---------------------------------------------------------------------------
    # Incremental application (`lux update`, process/update/identify.py)
    # ---------------------------------------------------------------------------
    #
    # `resolve_identity` rebuilds the whole map from a complete assertion set
    # and then diffs presence. An update has only the assertions of the
    # records it reconciled, so it applies them to the live map instead,
    # under rules that protect it (docs/update.md, "The identify step"): never
    # mint for a cluster that has a YUID, never remove a YUID from the
    # registry, never move a member except by absorbing a whole cluster into
    # another, never split a cluster; write only through `assign_bulk` and
    # `delete`.

    # votes of a live cluster's own links: above any an update's assertions
    # can have, so they are taken first (and, being unioned before the
    # constrained union runs, are never refused)
    LIVE_VOTES = 1 << 60
    # an update lists every cluster it touched (``clusters``) only up to
    # this many; above it only the count (``touched``)
    TOUCHED_LISTED = 1000

    def _incremental_files(self):
        if self.files is not None:
            return list(self.files)
        return self.work_files.assertion_files()

    def _cluster_of(self, key):
        return live_cluster(self.idmap, key)

    def _yuid_has_members(self, yuid):
        """Whether `yuid` holds members in the live map now."""
        got = self.idmap.get_multi([yuid], strict=True).get(yuid)
        if not isinstance(got, (set, frozenset, list, tuple)):
            return False
        return any(not (m.startswith("__") and m.endswith("__")) for m in got)

    def _mint_free(self, members):
        """`mint_yuid` of the cluster's key (its least member), unless that
        YUID already holds members in the live map: a record that was the
        least member of a cluster when the cluster's YUID was minted, and
        has since left it and come back alone, would otherwise be put into
        that cluster with no assertion joining them. Then the next member's
        uuid5, in order, then the least member's with ``#update-<n>`` added
        to its URI. Returns ``(yuid, collided)``."""
        ordered = sorted(members)
        for i, key in enumerate(ordered):
            yuid = self.mint_yuid(key)
            if not self._yuid_has_members(yuid):
                return yuid, i > 0
        uri, _, typ = ordered[0].partition("##qua")
        n = 1
        while True:
            yuid = self.mint_yuid(f"{uri}#update-{n}##qua{typ}" if typ else f"{uri}#update-{n}")
            if not self._yuid_has_members(yuid):
                return yuid, True
            n += 1

    def apply_incremental(self, deleted_members=(), tmpdir=None, before_write=None):
        """Apply this run's assertions (`files`, default every
        ``assertions-*.tsv`` in `work_dir`) to the live map, after taking
        the deleted members out of it. `deleted_members` is
        ``[{"qua", "yuid", ...}]`` (the changes step's ``deleted.json``).

        1. Each deleted member is deleted (`idmap.delete`); its YUID stays in
           the registry, members or none.
        2. The assertions are sorted and aggregated into voted edges as
           `resolve_identity` does (`_sort`, `_aggregate_edges`); a deleted
           member in them is left out.
        3. Every node's live cluster joins it, whole, until no new YUID
           appears; the live clusters are unioned first, then the run's
           edges, most-voted first, under the different-from pairs over
           the whole set (`load_diff_pairs`, `_constrained_union`): an edge
           joining two clusters a pair spans is refused and reported
           (``diffs``, ``failure: refused_link``, ``via: update``).
        4. Each cluster keeps the YUID most of its members held
           (`_best_claim`); the other YUIDs its members held are absorbed;
           a cluster none of whose members held one mints (`mint_yuid`).
        5. `assign_bulk` per cluster, after `before_write(out)` when given
           (what is about to change, said first: a rerun finds it done).
           Absorbed YUIDs keep their registry rows, with no members.

        Every lookup is ``get_multi(..., strict=True)``: a failed one raises
        before anything is written, never reads as a record with no YUID.

        Returns ``{"changed_clusters": {yuid: [members]}, "touched": n,
        "clusters": {yuid: [members]} (every cluster touched, only when at
        most `TOUCHED_LISTED`), "absorbed": {old: new}, "deleted_members":
        {qua: yuid}, "new_yuids": [...], "refused": n, "stats":
        <assign_bulk's counts>}``. ``changed_clusters`` is the clusters
        that changed: a member whose YUID is not the one it held (joined,
        moved with an absorbed cluster, or new), or a deleted member gone
        from it; a cluster only re-asserted as it is is touched, not
        changed."""
        idmap = self.idmap
        out = {"changed_clusters": {}, "touched": 0, "absorbed": {}, "deleted_members": {},
               "new_yuids": [], "refused": 0}

        # 1. deleted members out first
        deleted_short = set()
        for d in deleted_members or ():
            qua = d["qua"]
            deleted_short.add(self.shorten(qua))
            now, _members = self._cluster_of(qua)
            if now is not None:
                idmap.delete(qua)
            yuid = now or d.get("yuid")
            out["deleted_members"][qua] = yuid
            if now is None:
                self._say(f"  {qua}: not in the map (deleted by an earlier attempt)")
        if out["deleted_members"]:
            self._say(f"  {len(out['deleted_members'])} deleted member(s) taken out of the map")

        files = [f for f in self._incremental_files() if os.path.getsize(f) > 0]
        td = tempfile.mkdtemp(prefix="identity-update-", dir=tmpdir or self.work_dir or
                              self.configs.temp_dir)
        p = lambda name: os.path.join(td, name)
        try:
            self.sorted_path = p("assertions.sorted")
            self.edges_path = p("edges.tsv")
            self.selfs_path = p("selfs.tsv")
            self.edges_by_vote_path = p("edges.byvote")

            # 2. sort and aggregate as resolve_identity does
            edges = []
            nodes = set()
            if files:
                with self._step("sort_assertions"):
                    self._sort(files, self.sorted_path, [], td, merge=self._all_sorted(files))
                with self._step("aggregate_edges"):
                    dsu_nodes, n_edges = self._aggregate_edges()
                    self._sort([self.edges_path], self.edges_by_vote_path,
                               ["-k3,3nr", "-k1,1", "-k2,2"], td)
                nodes.update(dsu_nodes)
                for parts in self._iter_tsv(self.selfs_path):
                    if parts and parts[0]:
                        nodes.add(parts[0])
                for parts in self._iter_tsv(self.edges_by_vote_path):
                    if len(parts) == 3:
                        edges.append((parts[0], parts[1], int(parts[2])))
                self._say(f"      {n_edges:,} voted edges, {len(nodes):,} nodes")
            else:
                self._say("  no assertions to apply")
            dropped = nodes & deleted_short
            if dropped:
                # the change set folded them: never a changed record, but an
                # external record reached this run may still name one
                logger.info(f"{len(dropped)} deleted member(s) named in this run's assertions "
                            f"left out of its clusters")
                nodes -= dropped
                edges = [e for e in edges if e[0] not in dropped and e[1] not in dropped]

            # 3. expand with the live clusters the nodes touch
            prior = {}          # short member -> full YUID it holds
            live = {}           # full YUID -> short members
            todo = sorted(nodes)
            while todo:
                ask = [n for n in todo if n not in prior]
                todo = []
                for chunk in in_batches(ask, self.batch_size):
                    got = idmap.get_multi([self.expand(n) for n in chunk], strict=True)
                    for n in chunk:
                        if n in prior:
                            continue
                        y = got.get(self.expand(n))
                        if not isinstance(y, str) or not y or y in live:
                            if isinstance(y, str) and y:
                                prior[n] = y
                            continue
                        yuid, members = self._cluster_of(self.expand(n))
                        if yuid is None:
                            continue
                        short = {self.shorten(m) for m in members} - deleted_short
                        live[yuid] = short
                        for m in short:
                            prior[m] = yuid
                            if m not in nodes:
                                nodes.add(m)
                                todo.append(m)
            self._say(f"      {len(live):,} live cluster(s) touched, {len(nodes):,} nodes "
                      f"with their members")

            # 4. union: the live clusters whole, then this run's edges
            dsu = DSU()
            for n in nodes:
                dsu.add(n)
            for members in live.values():
                ms = sorted(members)
                for m in ms[1:]:
                    dsu.union(ms[0], m)
            with self._step("load_diff_pairs"):
                diffs = self.load_diff_pairs(nodes) if nodes else set()
            conflicts = self._constrained_union(dsu, iter(edges), diffs)
            if conflicts and files:
                self._attach_asserters(conflicts)
            conflicts.sort(key=lambda c: (c["pair"][0], c["pair"][1]))
            self.report_conflicts(conflicts, via="update")
            out["refused"] = len(conflicts)

            groups = defaultdict(list)
            for n in nodes:
                groups[dsu.find(n)].append(n)

            # 5. assign: the winner keeps its YUID, the rest are absorbed;
            # mint only where no member held one. A cluster changed when a
            # member's YUID is not the one it held (it joined, moved with an
            # absorbed cluster, or is new: a minted YUID's members held
            # none) or a deleted member left it; the rest were only touched
            # (re-asserted as they are: the references pass reaches every
            # external a changed record links to)
            left = {y for y in out["deleted_members"].values() if y}
            plan = []
            for root in sorted(groups):
                group = groups[root]
                members = sorted(self.expand(m) for m in group)
                claim = self._best_claim(prior.get(m) for m in group)
                if claim:
                    yuid = claim[0]
                    for y in sorted({prior[m] for m in group if m in prior} - {yuid}):
                        out["absorbed"][y] = yuid
                else:
                    yuid, collided = self._mint_free(members)
                    if collided:
                        logger.warning(f"{self.mint_yuid(members[0])} holds other members: "
                                       f"minted {yuid} for the new cluster of {members[0]}")
                    out["new_yuids"].append(yuid)
                prior_map = {self.expand(m): prior[m] for m in group if m in prior}
                changed = yuid in left or any(prior.get(m) != yuid for m in group)
                plan.append((yuid, members, prior_map))
                if changed:
                    out["changed_clusters"][yuid] = members
            # a cluster a deleted member left that this run's assertions
            # never reached (nor absorbed): changed too, with the members
            # it has now
            for y in sorted(left - {yuid for yuid, _m, _p in plan} - set(out["absorbed"])):
                got = idmap.get_multi([y], strict=True).get(y)
                rest = sorted(m for m in (got or ()) if not (m.startswith("__") and m.endswith("__")))
                if rest:
                    out["changed_clusters"][y] = rest
            out["touched"] = len(plan)
            if len(plan) <= self.TOUCHED_LISTED:
                out["clusters"] = {yuid: members for yuid, members, _p in plan}
            out["new_yuids"].sort()
            if before_write is not None:
                # what is about to be written, said before any of it is:
                # a rerun finds these clusters unchanged
                before_write(out)
            stats = {"set": 0, "moved": 0, "clusters": 0, "unchanged": 0}
            for chunk in in_batches(plan, self.batch_size):
                for k, v in idmap.assign_bulk(chunk).items():
                    stats[k] = stats.get(k, 0) + v
            out["stats"] = stats
            self._say(f"      {len(groups):,} cluster(s) touched, {len(out['changed_clusters']):,} "
                      f"changed: {len(out['new_yuids']):,} new, {len(out['absorbed']):,} YUID(s) "
                      f"absorbed, {out['refused']:,} link(s) refused")
            return out
        finally:
            shutil.rmtree(td, ignore_errors=True)
