"""Which version of the code, or of a configuration file, was used: `Checkout`."""

import functools
import importlib.metadata
import os
import subprocess

# the repository lux_pipeline was imported from (lux_pipeline/process/utils/checkout.py)
CODE_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), *[os.pardir] * 3))


class Checkout:
    """The git checkout `directory` is in; one that is in none has no
    commit."""

    def __init__(self, directory):
        self.directory = directory

    def git(self, *args):
        """``git -C directory args`` output, stripped; None when git fails
        or the directory is not in a checkout."""
        try:
            out = subprocess.run(["git", "-C", self.directory, *args], capture_output=True,
                                 text=True, timeout=30)
        except (OSError, subprocess.SubprocessError):
            return None
        return out.stdout.strip() if out.returncode == 0 else None

    @property
    def top(self):
        return self.git("rev-parse", "--show-toplevel")

    def version(self, file=None):
        """``{"commit", "dirty"}``: the commit checked out, and whether a
        tracked file (or only `file`) differs from it; None for both outside
        a checkout."""
        commit = self.git("rev-parse", "HEAD")
        if not commit:
            return {"commit": None, "dirty": None}
        only = ("--untracked-files=no",) if file is None else ("--", file)
        status = self.git("status", "--porcelain", *only)
        return {"commit": commit, "dirty": None if status is None else bool(status)}


@functools.cache
def code_version():
    """``{"commit", "dirty", "version"}`` of the running code: the commit of
    the checkout lux_pipeline was imported from (None when it was not
    imported from the top of one: an installed copy), whether a tracked file
    differs from it, and the installed package's version."""
    checkout = Checkout(CODE_ROOT)
    top = checkout.top
    here = top and os.path.realpath(top) == os.path.realpath(CODE_ROOT)
    try:
        version = importlib.metadata.version("lux-pipeline")
    except importlib.metadata.PackageNotFoundError:
        version = None
    return {**(checkout.version() if here else {"commit": None, "dirty": None}), "version": version}
