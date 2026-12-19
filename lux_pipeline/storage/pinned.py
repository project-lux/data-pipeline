"""Files held in memory for as long as a phase reads them.

The LMDB files a phase reads at random -- the idmap's snapshot in merge and
portal, the reconciliation indexes and the stores applied as records are
mapped in reconcile -- are memory-mapped by every worker. Read into the page
cache before the workers start, they do not stay there: the phase reads and
writes more than the machine's memory beside them, and the kernel evicts
their pages like any other. Each lookup that lands on an evicted page is
then a random disk read. Measured on databox_dev (2026-12-18 build): major
page faults went from about 0/s in a merge that read the idmap from
Postgres to about 2,200/s for the whole of a merge that read the snapshot,
and a lookup in the snapshot costs 611 us from disk against 1.7 us from
memory.

`pinned(paths, what)` reads each file once, in order, then maps it and locks
the mapping (``mlock``) for as long as the context is open. The lock is on
the page cache's pages, which every process mapping the file shares, so one
process -- the phase's driver -- holding it keeps the file in memory for
all the workers. Released at the end of the context, and by the kernel if
the process dies.

What it can lock is limited per process by ``RLIMIT_MEMLOCK`` (``ulimit
-l``; about an eighth of memory on the build machines). Files are locked in
the order given until the next would pass the limit; a file left out, or a
lock refused, is logged and stays as read in, which is what was done before.
Nothing here is required: on a platform without ``mlock`` nothing is locked.
``LUX_PIN_FILES=0`` turns the locking off; the files are still read in once.
"""

import contextlib
import ctypes
import ctypes.util
import logging
import os
import time

logger = logging.getLogger("lux_pipeline")

PROT_READ = 1
MAP_SHARED = 1
OFF_SWITCH = ("0", "false", "no", "off")
OFF = "LUX_PIN_FILES is off; read in once"
CHUNK = 64 * 1024 * 1024


def enabled():
    """Whether to lock anything: ``LUX_PIN_FILES`` unset or not off."""
    return os.getenv("LUX_PIN_FILES", "1").strip().lower() not in OFF_SWITCH


_libc = None


def libc():
    """The C library with ``mmap``, ``munmap``, ``mlock``, ``munlock``
    declared, or None where it cannot be loaded."""
    global _libc
    if _libc is None:
        try:
            lib = ctypes.CDLL(ctypes.util.find_library("c"), use_errno=True)
            lib.mmap.restype = ctypes.c_void_p
            lib.mmap.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_int,
                                 ctypes.c_int, ctypes.c_int, ctypes.c_long]
            for name in ("munmap", "mlock", "munlock"):
                fn = getattr(lib, name)
                fn.restype = ctypes.c_int
                fn.argtypes = [ctypes.c_void_p, ctypes.c_size_t]
            _libc = lib
        except (OSError, AttributeError, TypeError):
            _libc = False
    return _libc or None


def lock_limit():
    """Bytes this process may lock: the soft ``RLIMIT_MEMLOCK``, raised to
    the hard limit first when that is higher (no privilege needed); None
    for no limit, 0 when it cannot be read."""
    try:
        import resource
    except ImportError:
        return 0
    soft, hard = resource.getrlimit(resource.RLIMIT_MEMLOCK)
    if soft != hard:
        try:
            resource.setrlimit(resource.RLIMIT_MEMLOCK, (hard, hard))
            soft = hard
        except (ValueError, OSError):
            pass
    return None if soft == resource.RLIM_INFINITY else soft


def read_through(path):
    """Read `path` once, in order: a sequential read fills the page cache
    far faster than the random faults `mlock` would take on a cold file."""
    with open(path, "rb", buffering=0) as fh:
        while fh.read(CHUNK):
            pass


def _gb(n):
    return f"{n / 1e9:.1f} GB"


class Pinned:
    """The files a `pinned` context holds: ``locked`` ``[(path, bytes)]``
    and ``left`` ``[(path, why)]``. `release` unlocks and unmaps them."""

    def __init__(self, what=""):
        self.what = what
        self.locked = []
        self.left = []
        self._maps = []     # (address, size)
        self.seconds = 0.0

    @property
    def locked_bytes(self):
        return sum(size for _p, size in self.locked)

    def pin(self, paths):
        started = time.time()
        on = enabled()
        lib = libc()
        limit = lock_limit()
        budget = limit
        for path in paths:
            try:
                size = os.path.getsize(path)
            except OSError:
                self.left.append((path, "not there"))
                continue
            if size == 0:
                continue
            try:
                read_through(path)
            except OSError as e:
                self.left.append((path, f"cannot be read: {e}"))
                continue
            if not on:
                self.left.append((path, OFF))
                continue
            if lib is None:
                self.left.append((path, "no mlock on this platform; read in once"))
                continue
            if budget is not None and size > budget:
                self.left.append((path, f"{_gb(size)} is past what is left of the lock "
                                        f"limit ({_gb(budget)} of {_gb(limit)}: ulimit -l); "
                                        f"read in once"))
                continue
            try:
                why = self._lock(lib, path, size)
            except OSError as e:
                why = f"cannot be opened: {e}"
            if why:
                self.left.append((path, f"{why}; read in once"))
                continue
            self.locked.append((path, size))
            if budget is not None:
                budget -= size
        self.seconds = time.time() - started
        self._report()
        return self

    def _lock(self, lib, path, size):
        """Map `path` read-only and lock the mapping; None, or why not."""
        fd = os.open(path, os.O_RDONLY)
        try:
            addr = lib.mmap(None, size, PROT_READ, MAP_SHARED, fd, 0)
        finally:
            os.close(fd)     # the mapping keeps the file
        if addr is None or addr == ctypes.c_void_p(-1).value:
            return f"mmap failed: {os.strerror(ctypes.get_errno())}"
        if lib.mlock(addr, size) != 0:
            err = ctypes.get_errno()
            lib.munmap(addr, size)
            return f"mlock refused: {os.strerror(err)}"
        self._maps.append((addr, size))
        return None

    def _report(self):
        what = f" for {self.what}" if self.what else ""
        if self.locked:
            logger.info(f"Holding {len(self.locked)} file(s), {_gb(self.locked_bytes)}, "
                        f"in memory{what} (read in and locked in {self.seconds:.0f}s)")
        off = [path for path, why in self.left if why == OFF]
        if off:
            logger.info(f"Read {len(off)} file(s) in once{what}, not held in memory "
                        f"(LUX_PIN_FILES is off)")
        for path, why in self.left:
            if why != OFF:
                logger.warning(f"Not holding {path} in memory{what}: {why}")

    def release(self):
        lib = libc()
        for addr, size in self._maps:
            if lib is not None:
                lib.munlock(addr, size)
                lib.munmap(addr, size)
        if self._maps:
            what = f" ({self.what})" if self.what else ""
            logger.info(f"Released {len(self._maps)} file(s) held in memory{what}")
        self._maps = []


@contextlib.contextmanager
def pinned(paths, what=""):
    """Hold `paths` (in this order, while they fit) in memory for the
    context; yields the `Pinned`. Never raises for a file it cannot hold."""
    p = Pinned(what)
    try:
        p.pin([str(x) for x in paths if x])
        yield p
    finally:
        p.release()
