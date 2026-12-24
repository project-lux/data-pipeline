"""`WorkFiles`: the directory reconcile, identify and merge hand files to
each other in, and every name in it. A build's is the configuration's
``temp_dir``, so every phase finds them whatever directory it was started
from (they were written in the working directory until 2026-11); an
update's is ``P/work`` (`process/update/work.WorkDir`, a subclass), so its
files never meet a build's."""

import glob
import os


class WorkFiles:
    """The directory reconcile, identify and merge hand files to each other
    in, and every name in it: a build's is temp_dir, an update's P/work."""

    # each reconcile slice's assertion log, which identify reads
    ASSERTIONS = "assertions-{}.tsv"
    # each reconcile slice's metatypes, which `lux metatypes` merges
    METATYPES = "metatypes-{}.json"
    # the referenced URIs merge's references pass reads
    REFERENCES = "reference_uris.txt"

    def __init__(self, path):
        self.path = os.fspath(path)

    @classmethod
    def for_run(cls, cfgs, work_dir=None):
        """`work_dir` when given (an update's ``P/work``, `lux update`),
        else ``cfgs.temp_dir``, a build's. `Config` always sets it
        (``<base_dir>/tmp`` by default)."""
        return cls(work_dir or cfgs.temp_dir)

    def file(self, name):
        return os.path.join(self.path, name)

    def made(self):
        """The directory, created if missing."""
        os.makedirs(self.path, exist_ok=True)
        return self.path

    @staticmethod
    def slice_tag(my_slice):
        """A slice's part of its file names: its number, or ``single`` for
        an unsliced run (``-1``)."""
        return my_slice if my_slice > -1 else "single"

    def assertions(self, my_slice=-1):
        """Where reconcile slice `my_slice` writes its assertion log:
        ``assertions-<n>.tsv`` or ``-single``. Creates nothing: the log is
        opened on its first write."""
        return self.file(self.ASSERTIONS.format(self.slice_tag(my_slice)))

    def assertions_pattern(self):
        """The glob matching every slice's assertion log: what identify
        reads, and deletes once it has succeeded. Creates nothing."""
        return os.path.join(glob.escape(self.path), self.ASSERTIONS.format("*"))

    def assertion_files(self):
        """The slices' assertion logs, sorted."""
        return sorted(glob.glob(self.assertions_pattern()))

    def metatypes(self, my_slice=-1):
        """Where reconcile slice `my_slice` (``-1``: an unsliced run) writes
        its metatypes: ``metatypes-<n>.json`` or ``-single``. Creates the
        directory."""
        return os.path.join(self.made(), self.METATYPES.format(self.slice_tag(my_slice)))

    def metatypes_pattern(self):
        """The glob matching every slice's metatypes file. Creates the
        directory."""
        return os.path.join(glob.escape(self.made()), self.METATYPES.format("*"))

    def references(self):
        """``reference_uris.txt``: written by `write_done_refs` after
        reconcile, read by `iter_done_refs` in merge. Creates the
        directory."""
        return os.path.join(self.made(), self.REFERENCES)
