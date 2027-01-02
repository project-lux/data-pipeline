"""An artifact's configuration record, read: `ArtifactRecord`.

What the record says and what its generator's class adds to it (the
sources it needs when the record names none). Reads the record only: the
files, the manifest and the other records are `ArtifactCache`'s.
"""

import functools
import hashlib
import json

from lux_pipeline.process.utils.objects import resolve_object

from .download import GENERATOR, is_download


def names_in(value):
    """The names in `value`: a name, or a list of them, in order."""
    if isinstance(value, str):
        value = [value]
    return [n for n in value or [] if isinstance(n, str) and n]


class ArtifactRecord:
    """Artifact record `data` (None: a record that is not there, which
    names nothing)."""

    def __init__(self, data, roots=()):
        self.data = data or {}
        # the extension roots its generator is resolved with (`roots_of`)
        self.roots = roots

    @property
    def generator(self):
        """The path of the generator it names: its ``generatorClass``, else
        `Download` for a record with a download key, else None."""
        return self.data.get("generatorClass") or (GENERATOR if is_download(self.data) else None)

    @functools.cached_property
    def generator_class(self):
        """The generator's class, or None: none named, or it does not
        import."""
        if not self.generator:
            return None
        cls, error = resolve_object(self.generator, self.roots)
        return None if error else cls

    @property
    def sources(self):
        """The sources it is made from: its ``sources`` (a name or a list),
        else its generator class's `needs_sources`."""
        names = self.data.get("sources")
        if names is None:
            names = getattr(self.generator_class, "needs_sources", ())
        return names_in(names)

    @property
    def members(self):
        """The member artifacts a store is compiled from: its ``artifacts``
        (a name or a list), in order."""
        return names_in(self.data.get("artifacts"))

    @property
    def inputs(self):
        """The artifacts its generator reads: its ``inputs`` (a name or a
        list), in order."""
        return names_in(self.data.get("inputs"))

    @property
    def needed(self):
        """What it is made from that must be made first: its members, then
        its inputs."""
        return list(dict.fromkeys(self.members + self.inputs))

    @property
    def files(self):
        """Its files (relative paths)."""
        files = self.data.get("files") or []
        return [files] if isinstance(files, str) else list(files)

    @property
    def is_index(self):
        """Whether it is a source's index, derived from the source's
        ``indexes`` block (`Config.derive_index_artifacts`)."""
        return bool(self.data.get("derived_from"))

    @property
    def sha256(self):
        """SHA-256 of the record as read: what the manifest compares to tell
        that it changed since the artifact was made."""
        data = {k: v for k, v in self.data.items() if k != "all_configs"}
        text = json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        return hashlib.sha256(text.encode("utf-8")).hexdigest()
