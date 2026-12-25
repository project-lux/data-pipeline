"""Index artifacts for the tests' stub configurations (docs/artifacts.md,
"Source indexes"): `IndexConfigs` gives a stub the `Config` methods that
derive index artifacts from its sources' ``indexes`` blocks and find their
files, and `write_index` makes one, file and manifest entry, as
`lux artifact` would."""

import os
import tempfile

from lux_pipeline.config import Config
from lux_pipeline.config_schema import Index
from lux_pipeline.storage.lmdb.base import TabLmdb


def new_index(path, map_size=2**20):
    """A new single-file index at `path` to write, with no lock file."""
    return TabLmdb.open(str(path), "c", map_size=map_size, subdir=False, lock=False,
                        readahead=False)


class IndexConfigs:
    """Mixed into a stub with ``internal``, ``external`` and ``results``;
    call `setup_indexes` once its sources are set."""

    artifacts_cache = Config.artifacts_cache
    artifact_path = Config.artifact_path
    derive_index_artifacts = Config.derive_index_artifacts
    source_index_names = Config.source_index_names
    index_path = Config.index_path

    def setup_indexes(self, indexes_dir, artifacts_dir=None):
        self.indexes_dir = str(indexes_dir)
        self.artifacts_dir = str(artifacts_dir or os.path.join(self.indexes_dir, "manifest"))
        if not hasattr(self, "artifacts"):
            self.artifacts = {}
        self._artifacts_cache = None
        self.record_origins = {}
        for group in ("internal", "external", "results"):
            if not hasattr(self, group):
                setattr(self, group, {})
        self.derive_index_artifacts()
        return self


def write_index(cfgs, source, index, entries):
    """Make index `index` of `source` hold `entries` (``{key: value}``):
    its file and its manifest entry. Returns the file's path."""
    name = Index.of(index).artifact_name(source)
    cache = cfgs.artifacts_cache
    rel = cache.artifact(name).files[0]
    os.makedirs(cache.lmdb_directory, exist_ok=True)
    tmp = tempfile.mkdtemp(dir=cache.lmdb_directory, prefix=".tmp-test-")
    path = os.path.join(tmp, rel)
    idx = new_index(path, 2**22)
    idx.update(entries)
    idx.close()
    cache.set(name, {rel: (path, len(entries))})
    os.rmdir(tmp)
    return cfgs.index_path(source, index)
