"""`UploadManager`: send what the selected upload records name, spread over
the workers. The manager behind `lux upload`
(`lux_pipeline.process.base.uploader`).

`prepare_single(name)` builds the record's uploader in the driver and asks
it for its uploads (`get_uploads`, which may make files first), each
destination already filled in, into ``sources`` as ``("upload", name,
upload)``. Worker `n` takes every ``max_workers``-th, so a record with
many files is spread over the workers. An upload that fails is logged and
counted and the worker carries on; `finish` then calls each uploader's
`finish` whose uploads all arrived, and the command exits non-zero when
any failed. What an uploader with `needs_review` makes is not sent: it is
left for a person to check and send with ``--file``. One that has sent
everything already (`NothingDue`) is logged and left out.
"""

import logging

from lux_pipeline.process.base.uploader import NothingDue, make_uploader

from ._task_manager import TaskManager

logger = logging.getLogger("lux_pipeline")


class UploadManager(TaskManager):

    hide_idle_workers = True
    # the workers read the upload records and send files: no component built
    instantiate_configs = False

    def __init__(self, configs, max_workers=0, args=None):
        super().__init__(configs, max_workers, args)
        self.results = None
        # {name: uploader} built in the driver (not sent to the workers)
        self.uploaders = {}
        # the uploads whose finish raised
        self.finish_failed = []
        # made and not sent, for a person to check: [(name, upload)]
        self.to_review = []
        # the uploads with nothing new to send: [(name, why)]
        self.nothing_due = []

    # ----------------------------------------------------------- uploads

    def prepare_single(self, name):
        uploader = make_uploader(self.configs, name, params={
            k: getattr(self.args, k, None)
            for k in ("remove_unlinked", "remove", "limit", "allow_unsigned", "dry_run")})
        existing = getattr(self.args, "file", None)
        if uploader.needs_review and not existing:
            self.to_review += [(name, u) for u in uploader.get_uploads()]
            return
        # before anything is made: the idmap's backup takes minutes and
        # its size again in disk, wasted when it cannot be sent
        problem = uploader.check_writable()
        if problem:
            raise RuntimeError(problem)
        try:
            uploads = uploader.uploads_from(existing) if existing else uploader.get_uploads()
        except NothingDue as e:
            logger.info(f"upload {name}: nothing to send: {e}")
            self.nothing_due.append((name, str(e)))
            return
        self.uploaders[name] = uploader
        for u in uploads:
            self.sources.append(("upload", name, u))

    def prepare_all(self):
        for name in sorted(getattr(self.configs, "uploads", None) or {}):
            self.prepare_single(name)

    def my_uploads(self, n):
        return self.sources[n::self.max_workers]

    # ----------------------------------------------------------- driver

    def process(self, engine="mp", prefix=None, view=None):
        """Refuses to start with nothing to send (or to review); never more
        workers than uploads; `finish` after."""
        for name, u in self.to_review:
            logger.info(f"upload {name}: made {u['src']}; nothing was sent. Check it, then: "
                        f"lux upload --type {name} --file {u['src']}")
        if not self.sources and (self.to_review or self.nothing_due):
            return []
        if not self.sources:
            raise RuntimeError("nothing to upload")
        if self.max_workers > len(self.sources):
            self.max_workers = len(self.sources)
        uploaders, self.uploaders = self.uploaders, {}
        try:
            self.results = super().process(engine, prefix, view)
        finally:
            self.uploaders = uploaders
        self.finish()
        return self.results

    def failed_names(self):
        out = set()
        for r in self.results or []:
            if isinstance(r, dict):
                out.update(r.get("failed_names") or ())
        return out

    def finish(self):
        """Each uploader's `finish`, given its uploads, when none of them
        failed; one that raises is logged and counted as a failure."""
        failed = self.failed_names()
        self.finish_failed = []
        for name, uploader in self.uploaders.items():
            if name in failed:
                logger.warning(f"upload {name}: not finished, an upload of it failed")
                continue
            mine = [u for _, n, u in self.sources if n == name]
            try:
                uploader.finish(mine)
            except Exception as e:
                logger.error(f"upload {name}: finishing failed: {type(e).__name__}: {e}",
                             exc_info=True)
                self.finish_failed.append(name)

    def summary(self):
        """``{"uploaded", "files", "bytes", "failed", "tally"}`` summed over
        the workers that reported, plus a failed `finish`; ``tally`` is the
        uploaders' own counts (`BaseUploader.tally`), by what they count."""
        out = {"uploaded": 0, "files": 0, "bytes": 0, "failed": 0}
        tally = {}
        for r in self.results or []:
            if isinstance(r, dict):
                for k in out:
                    out[k] += r.get(k, 0)
                add_tally(tally, r.get("tally"))
        out["failed"] += len(self.finish_failed)
        out["tally"] = tally
        return out

    # ----------------------------------------------------------- workers

    def _distributed(self, n, cfgs, progress):
        mine = self.my_uploads(n)
        counts = {"uploaded": 0, "files": 0, "bytes": 0, "failed": 0, "failed_names": [],
                  "tally": {}}
        if not mine:
            return counts
        progress(phase="upload", total=len(mine), completed=0)
        uploaders = {}
        for _, name, u in mine:
            try:
                if name not in uploaders:
                    uploaders[name] = make_uploader(cfgs, name)
                    uploaders[name].run_prefix = self.prefix
                uploader = uploaders[name].prepare(n, self.max_workers, progress=progress)
                files, size = uploader.process(u)
            except Exception as e:
                logger.error(f"upload {name}: failed to send {u['src']} to {u['dest']}: "
                             f"{type(e).__name__}: {e}", exc_info=True)
                counts["failed"] += 1
                if name not in counts["failed_names"]:
                    counts["failed_names"].append(name)
                continue
            counts["uploaded"] += 1
            counts["files"] += files
            counts["bytes"] += size
        # a failed upload's too: the edits it made before it failed were made
        for uploader in uploaders.values():
            add_tally(counts["tally"], uploader.tally)
        return counts


def add_tally(into, tally):
    """Add the counts of `tally` (``{what: n}``, or None) into `into`."""
    for what, n in (tally or {}).items():
        into[what] = into.get(what, 0) + n
