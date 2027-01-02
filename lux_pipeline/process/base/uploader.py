"""Uploaders: which files go where, off this machine.

An upload record (``"type": "upload"``, `Config.uploads`; pipeline-configs
``subs/uploads_cache/``) is one reason to send files somewhere: the idmap's
backup to a bucket kept for disaster recovery, the MarkLogic export to the
bucket it is loaded from, the distribution LMDBs to the published datasets.
Its uploader decides *which* files go and to *where*, as a downloader
(`lux_pipeline.process.base.downloader`) decides which files a source
needs; the transfer for the destination (`network.base.transfer_for`:
`S3Transfer`, `WikidataTransfer`) moves them::

    {
        "name": "marklogic_export",
        "type": "upload",
        "uploaderClass": "lux_pipeline.process.base.uploader.FileUploader",
        "dest": "s3://example-lux-exports/{machine}/{date}/",
        "region": "us-east-1",
        "from": "exports_dir",
        "include": ["export_merged_recordcache_marklogic*.jsonl.gz"],
        "note": "what MarkLogic loads"
    }

``uploaderClass``
    The uploader (default `FileUploader`).
``dest``
    Where the files go: ``s3://bucket/prefix/``. The placeholders
    ``{name}`` (the record's), ``{machine}`` (this machine's alias,
    ``machine_alias``: ``LUX_MACHINE_ALIAS`` in its .env, which ``lux
    initialize`` asks for), ``{host}`` (its short host name), ``{date}``
    (the day the upload starts, UTC, ``YYYY-MM-DD``) and ``{token}`` (the
    build's update token, ``idmap_update_token.txt``) are filled in once,
    when the upload starts (`destination`), so a machine or a build keeps
    its own copies: the backups go to ``s3://yale-lux-data/backup/{machine}/``. Only the place: credentials
    are the machine's own (an instance role, ``~/.aws``, ``AWS_*``, or the
    ``~/.aws`` profile ``LUX_AWS_PROFILE`` names).
``region``
    The bucket's region, when the default one cannot reach it.
``note``
    What it is for, for people.
``after``
    A ``lux build`` phase (`BUILD_PHASES`): the build runs this upload when
    that phase is done (``lux upload --type`` the step ``<P>/upload-<phase>``).
    One that fails is reported, the build carries on, and ends failed.
    Or ``update`` (`UPDATE_PHASE`): ``lux update`` runs it after its export
    step, as ``<P>/upload-export`` (an `UpdatePatchUploader`: the update's
    patch files). An update also runs the idmap's backup uploads
    (`idmap_backups`) after its identify step, whatever their ``after``:
    the map changed.
``required``
    ``true``: ``lux build`` refuses to start (``--force`` overrides) when
    this machine cannot write to ``dest``, or when what it uploads has
    changed since it was last uploaded (`BaseUploader.stale`: the idmap
    backup's). Without it either is a warning, and only for an upload the
    build will run.

A record with ``"disabled": true`` is not uploaded, so a machine that should
not upload it at all disables it with a local override (`lux config set
NAME disabled true --local`); ``{machine}`` already keeps one machine's
uploads apart from another's.

`lux upload --type NAME` (or ``--all``) runs them: the driver asks each
uploader for its uploads (`get_uploads`: it may make files first), the
workers send them, one upload each in turn, and the driver calls
`finish` for each uploader all of whose uploads arrived. An uploader with
nothing new to send says so (`NothingDue`), which is not a failure. ``--list`` says
what would go where; ``--check`` puts one small object at each
destination (`check_writable`).
"""

import datetime
import hmac
import json
import logging
import os
import re
import secrets
import shutil
import socket
import stat

from lux_pipeline.process.network.base import transfer_for
from lux_pipeline.process.utils.io import lux_home_file, sha256_file, wanted, write_json
from lux_pipeline.progress import PARENT_RUN_ENV, Sliced

logger = logging.getLogger("lux_pipeline")

DEFAULT_UPLOADER = "lux_pipeline.process.base.uploader.FileUploader"

# the keys every upload record may carry (the catalogue's UPLOAD); an
# uploader's own are its required_keys and optional_keys
COMMON_KEYS = ("name", "type", "uploaderClass", "dest", "region", "note", "disabled", "after",
               "required")

# the phases of `lux build` an upload may run after (cli/build.PHASES)
BUILD_PHASES = ("clear", "artifacts", "reconcile", "identify", "merge", "portal", "export")
# `after` for an upload `lux update` runs after its export step
UPDATE_PHASE = "update"
# every value `after` may take
UPLOAD_AFTER = (*BUILD_PHASES, UPDATE_PHASE)

# what `dest` may name ({placeholder: what it is})
PLACEHOLDERS = {
    "name": "the upload record's name",
    "machine": "this machine's alias (machine_alias, LUX_MACHINE_ALIAS)",
    "host": "this machine's short host name",
    "date": "the day the upload starts, UTC, YYYY-MM-DD",
    "token": "the build's update token",
}

# the directory settings a FileUploader's `from` may name
DIRECTORIES = ("data_dir", "exports_dir", "nt_dir", "distribution_dir", "indexes_dir",
               "artifacts_dir", "backup_dir", "dumps_dir", "log_dir")


class NothingDue(Exception):
    """Raised by `get_uploads` when what it would send has been sent
    already (the Wikidata sender's latest plan): `lux upload` says so and
    succeeds, sending nothing."""


def short_host():
    """This machine's host name up to the first dot."""
    return socket.gethostname().split(".", 1)[0]


def placeholder_problem(dest):
    """Why `dest` cannot be filled in (an unknown placeholder, a stray
    brace), or None."""
    try:
        dest.format_map({k: "x" for k in PLACEHOLDERS})
    except KeyError as e:
        return (f"dest names {{{e.args[0]}}}, which is not one of "
                f"{', '.join('{' + k + '}' for k in PLACEHOLDERS)}")
    except (ValueError, IndexError) as e:
        return f"dest {dest!r} cannot be filled in: {e}"
    return None


def uploader_class(record, roots=()):
    """``(class, None)`` for an upload record's uploader, or ``(None, why
    not)``. `roots`: the extension roots (`roots_of`)."""
    from lux_pipeline.process.utils.objects import resolve_object
    path = record.get("uploaderClass") or DEFAULT_UPLOADER
    cls, error = resolve_object(path, roots)
    if cls is None:
        return None, error or f"cannot import {path}"
    if not (isinstance(cls, type) and issubclass(cls, BaseUploader)):
        return None, f"{path} is not an uploader (lux_pipeline.process.base.uploader.BaseUploader)"
    return cls, None


def make_uploader(cfgs, name, params=None):
    """The uploader of upload record `name`, with this run's `params`
    ({option: value}); ValueError when there is no such record (or it is
    disabled), its class is no uploader or has no such option."""
    uploads = getattr(cfgs, "uploads", None) or {}
    if name not in uploads:
        if name in (getattr(cfgs, "disabled", None) or {}):
            raise ValueError(f"upload {name} is disabled")
        known = ", ".join(sorted(uploads)) or "none is configured"
        raise ValueError(f"no upload record {name} ({known})")
    from lux_pipeline.process.utils.objects import roots_of
    cls, error = uploader_class(uploads[name], roots_of(cfgs))
    if cls is None:
        raise ValueError(f"upload {name}: uploaderClass: {error}")
    params = {k: v for k, v in (params or {}).items() if v}
    for k in params:
        if k not in cls.options:
            raise ValueError(f"--{k.replace('_', '-')} does not go with upload {name}")
    uploader = cls(uploads[name], cfgs)
    uploader.params = params
    return uploader


# beside what an upload signs (`UploadSignature`)
SIGNATURE = "signature.json"


class UploadSignature:
    """The key one upload record signs what it sends with, and the check of
    a signature on what arrives.

    The key is ``~/.lux/keys/<upload>.key`` (`lux_home_file`): 32 random
    bytes in hex, its owner's alone (0600, in a directory of its owner's
    alone, 0700), made by `sign` on the machine that signs the first time
    it signs, and copied by hand to the machines that check (the same path
    there). The signature is `SIGNATURE` in the signed directory: the
    signature's version, the key's name, the directory's name, a `token`
    the caller names (an update token), the SHA-256 of every file below it,
    and an HMAC-SHA256 of all of those made with the key. `verify` refuses
    a wrong signature always, and a missing one unless told
    (``allow_unsigned``). The files' own formats do not change."""

    VERSION = 1
    KEYS = "keys"
    # a key's name is an upload record's: no path in it
    NAME = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]*")
    # an HMAC-SHA256 in hex, as `mac` writes it
    MAC = re.compile(r"[0-9a-f]{64}")

    def __init__(self, name):
        if not isinstance(name, str) or not self.NAME.fullmatch(name):
            raise ValueError(f"{name!r} cannot name a signing key (an upload record's name)")
        self.name = name
        self.path = lux_home_file(os.path.join(self.KEYS, f"{name}.key"))

    # --- the key -------------------------------------------------------------

    def make_key(self):
        """Make the key: its directory and the file its owner's alone,
        written whole under another name and linked into place, so a
        second process making it at the same time, or one killed half way,
        never leaves half a key. Never replaces one: a machine that checks
        would refuse what the new one signs until it has a copy. Whether
        this call made it (False: one was there, or another process made
        it first)."""
        keys = os.path.dirname(self.path)
        os.makedirs(keys, mode=0o700, exist_ok=True)
        tmp = f"{self.path}.{os.getpid()}.{secrets.token_hex(4)}.tmp"
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w") as fh:
                fh.write(secrets.token_hex(32) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            try:
                os.link(tmp, self.path)
            except FileExistsError:
                return False
            except OSError as e:
                # the link is what makes two processes agree on one key: no fallback
                raise RuntimeError(
                    f"upload {self.name}: cannot make the signing key {self.path}: linking it "
                    f"into place failed ({e.strerror or e}), as it does on a filesystem without "
                    f"hard links; keep {keys} (mode 700) on one that has them, or write 64 "
                    f"random hex digits to {self.path} by hand (chmod 600)") from None
        finally:
            os.unlink(tmp)
        logger.warning(f"upload {self.name}: made the signing key {self.path}: copy it to the "
                       f"same path on each machine that checks what this upload sends "
                       f"(chmod 600 there, in a directory of mode 700)")
        return True

    @staticmethod
    def private(path, what):
        """Raise ``RuntimeError`` unless `path` is this user's and no one
        else's (no group or other bits); its stat."""
        st = os.stat(path)
        if st.st_uid != os.getuid():
            raise RuntimeError(f"{path} belongs to another user (uid {st.st_uid}): {what} "
                               f"must be the user's own who runs lux")
        if st.st_mode & (stat.S_IRWXG | stat.S_IRWXO):
            mode = "700" if stat.S_ISDIR(st.st_mode) else "600"
            raise RuntimeError(f"{path} can be read by others: chmod {mode} {path}")
        return st

    def key(self, make=False):
        """The key's bytes; with `make`, made first when there is none.
        RuntimeError when it is not there, is not this user's own (the key
        or its directory another's, or open to others) or is not a key."""
        if make and not os.path.exists(self.path):
            self.make_key()
        try:
            self.private(os.path.dirname(self.path), "the directory of the signing keys")
            self.private(self.path, "a signing key")
            with open(self.path, encoding="utf-8") as fh:
                text = fh.read().strip()
        except FileNotFoundError:
            raise RuntimeError(f"no signing key {self.path}: copy it from the machine that signs "
                               f"upload {self.name}'s files (the same path there), then chmod "
                               f"600 it") from None
        except (OSError, UnicodeDecodeError) as e:
            raise RuntimeError(f"cannot read the signing key {self.path}: {e}") from None
        try:
            key = bytes.fromhex(text)
        except ValueError:
            key = b""
        if len(key) < 32:
            raise RuntimeError(f"{self.path} is not a signing key (64 hex digits)")
        return key

    # --- what is signed --------------------------------------------------------

    @staticmethod
    def listing(directory):
        """``{path below directory: its path here}`` of every file below
        `directory` but the signature, in order."""
        out = {}
        for root, dirs, names in os.walk(directory):
            dirs.sort()
            for n in sorted(names):
                rel = os.path.relpath(os.path.join(root, n), directory).replace(os.sep, "/")
                if rel != SIGNATURE:
                    out[rel] = os.path.join(root, n)
        return out

    @classmethod
    def digests(cls, directory):
        """``{path below directory: SHA-256}`` of every file below
        `directory` but the signature."""
        return {rel: sha256_file(path) for rel, path in cls.listing(directory).items()}

    def message(self, directory_name, token, files):
        """The bytes the HMAC is of: everything the signature says, the
        version and the key's name too (a signature cannot be read as
        another version's, nor as another key's)."""
        return json.dumps({"version": self.VERSION, "key": self.name,
                           "directory": directory_name, "token": token, "files": files},
                          sort_keys=True, separators=(",", ":")).encode("utf-8")

    def mac(self, key, directory_name, token, files):
        return hmac.new(key, self.message(directory_name, token, files), "sha256").hexdigest()

    def sign(self, directory, token):
        """Sign every file below `directory` and `token`: `SIGNATURE`
        written there, the key made first if this machine has none."""
        key = self.key(make=True)
        name = os.path.basename(os.path.abspath(directory))
        files = self.digests(directory)
        write_json(os.path.join(directory, SIGNATURE), {
            "version": self.VERSION, "key": self.name, "directory": name, "token": token,
            "files": files, "hmac": self.mac(key, name, token, files)}, indent=1, newline=True)
        return files

    @classmethod
    def verify(cls, directory, token, required, keys, allow_unsigned=False, exact=False,
               what=None, aliased=False):
        """Raise ``RuntimeError`` unless `directory` is signed by one of
        `keys` (upload names: `BaseUploader.record_names`) as it is, for
        `token`, its signature covering each of `required` (file names);
        with `exact`, refused too when a file is there that the signature
        does not list. With `aliased`, a key named ``<one of keys>.<a
        machine's alias>`` is accepted too (`IdmapBackupUploader.key_name`):
        the signature names the key it was made with, so a check reads the
        key of the machine that signed.

        `allow_unsigned` lets through, at a warning, a directory with no
        signature, and one signed with an accepted key this machine does
        not have: then every file is still checked against what the
        signature lists (its digest, the directory's name, the token), but
        not who signed it, so a lost key cannot make what it signed unusable.
        A wrong signature, or one made with a key not accepted here, is
        refused whatever the flag. The key's name, or None when the
        signer was not checked."""
        what = what or directory
        name = os.path.basename(os.path.abspath(directory))
        path = os.path.join(directory, SIGNATURE)
        if not os.path.exists(path):
            if allow_unsigned:
                logger.warning(f"{what} is not signed; going on, as --allow-unsigned says")
                return None
            raise RuntimeError(f"{what} is not signed ({SIGNATURE}): only what the machine "
                               f"holding the key made is used; --allow-unsigned takes it anyway")
        try:
            with open(path, encoding="utf-8") as fh:
                sig = json.load(fh)
            signer, files, mac = sig["key"], sig["files"], sig["hmac"]
        except (OSError, ValueError, KeyError, TypeError, IndexError):
            raise RuntimeError(f"{what}: {SIGNATURE} is not a signature") from None
        if not (isinstance(signer, str) and isinstance(mac, str) and isinstance(files, dict)
                and all(isinstance(d, str) for d in files.values())):
            raise RuntimeError(f"{what}: {SIGNATURE} is not a signature")
        if sig.get("version") != cls.VERSION:
            raise RuntimeError(f"{what}: {SIGNATURE} is not a signature this code reads "
                               f"(version {sig.get('version')!r}, not {cls.VERSION})")
        if not cls.accepts(signer, keys, aliased):
            accepted = " or ".join(map(repr, sorted(keys)))
            raise RuntimeError(f"{what} is signed with the key {signer!r}, and "
                               + (f"only {accepted} is accepted here" if accepted else
                                  "no upload record here signs what this checks"))
        try:
            signature = cls(signer)
        except ValueError as e:
            raise RuntimeError(f"{what}: {e}") from None
        if not cls.MAC.fullmatch(mac):
            raise RuntimeError(f"{what}: {SIGNATURE} is not a signature")
        keyless = not os.path.exists(signature.path)
        if keyless and not allow_unsigned:
            raise RuntimeError(f"{what} is signed with the key {signer!r}, and there is no "
                               f"signing key {signature.path} here: copy it from the machine that "
                               f"signed (chmod 600), or --allow-unsigned takes it with only its "
                               f"files checked against the signature")
        if not keyless:
            expected = signature.mac(signature.key(), sig.get("directory"), sig.get("token"), files)
            if not hmac.compare_digest(mac, expected):
                raise RuntimeError(f"{what}: the signature is wrong (made with another key, or "
                                   f"{SIGNATURE} changed): it is not used")
        if sig.get("directory") != name:
            raise RuntimeError(f"{what}: signed as the directory {sig.get('directory')!r}, and "
                               f"this one is {name!r}: a signed directory keeps the name it was "
                               f"signed under (copy it to a directory named "
                               f"{sig.get('directory')!r})")
        if sig.get("token") != token:
            raise RuntimeError(f"{what}: signed for token {sig.get('token')!r}, not {token!r}")
        missing = [f for f in required if f not in files]
        if missing:
            raise RuntimeError(f"{what}: the signature does not cover {', '.join(missing)}")
        for rel, digest in sorted(files.items()):
            there = os.path.join(directory, *rel.split("/"))
            if (rel.startswith("/") or ".." in rel.split("/") or not os.path.isfile(there)
                    or sha256_file(there) != digest):
                raise RuntimeError(f"{what}: {rel} is not the file that was signed")
        if exact:
            extra = sorted(set(cls.listing(directory)) - set(files))
            if extra:
                raise RuntimeError(f"{what}: {', '.join(extra)} is there and was not signed: "
                                   f"it is not used")
        if keyless:
            logger.warning(f"{what} is signed with the key {signer!r}, which this machine does not "
                           f"have ({signature.path}): its files are the ones the signature lists, "
                           f"but who signed it is not checked; going on, as --allow-unsigned says")
            return None
        return signer

    @classmethod
    def accepts(cls, signer, keys, aliased=False):
        """Whether a signature made with the key `signer` is accepted by a
        check that takes `keys`: one of them, or with `aliased` one of
        them, a dot and a machine's alias (no further dot)."""
        if signer in keys:
            return True
        if not aliased:
            return False
        for k in keys:
            rest = signer[len(k) + 1:] if signer.startswith(k + ".") else ""
            if rest and "." not in rest and cls.NAME.fullmatch(rest):
                return True
        return False


class BaseUploader(Sliced):
    """Which files one upload record sends, and to where.

    A subclass gives `get_uploads`; `process` sends one of them with the
    destination's transfer. `required_keys` / `optional_keys` ({key:
    default}) are its own record keys, `record_problems` its own checks
    (`lux config check`)."""

    required_keys = ()
    optional_keys = {}
    # what `dest` starts with
    dest_prefix = "s3://"
    # what `get_uploads` makes is for a person to check: it is never sent as
    # it is made, only by ``lux upload --type NAME --file PATH``; ``--all``
    # and ``after`` leave it out
    needs_review = False
    # it reads what a build writes (the idmap, the merged records): by hand,
    # ``lux upload`` refuses it while a build runs (``--force``); as a step
    # of a build or update it runs after what it reads
    reads_build = False
    # the ``lux upload`` options it takes, by name; their values for one run
    # are its ``params``
    options = ()

    def __init__(self, record, cfgs):
        self.record = record
        self.configs = cfgs
        self.name = record.get("name", "")
        self.region = record.get("region")
        self._dest = None
        self.params = {}
        # the run's directory in a worker (`UploadManager`), for an uploader
        # that writes a file of its own there (the Wikidata edits)
        self.run_prefix = None
        # what `process` did beyond files and bytes, {what: n} (the Wikidata
        # sender's edits), added up over the run's workers (`UploadManager.summary`)
        self.tally = {}

    @classmethod
    def record_problems(cls, record):
        """Problems with `record` this class finds beyond the common keys'."""
        return []

    @classmethod
    def record_names(cls, cfgs):
        """The names of the upload records whose uploader is this class or
        a subclass of it, those disabled here too (read from their files):
        the keys a signature of what they make may be made with
        (`UploadSignature.verify`). A machine that only checks has the
        record that signs disabled."""
        records = dict(getattr(cfgs, "uploads", None) or {})
        disabled = [k for k, typ in (getattr(cfgs, "disabled", None) or {}).items()
                    if typ == "upload" and k not in records]
        if disabled:
            from lux_pipeline.config_store import ConfigRecords
            reader = ConfigRecords(cfgs)
            for k in disabled:
                try:
                    records[k] = reader.effective(k)
                except (OSError, ValueError) as e:      # ConfigError is a ValueError
                    logger.warning(f"upload record {k} (disabled) cannot be read: {e}")
        from lux_pipeline.process.utils.objects import roots_of
        roots = roots_of(cfgs)
        names = set()
        for k, rec in records.items():
            klass, _ = uploader_class(rec, roots) if isinstance(rec, dict) else (None, None)
            if klass is not None and issubclass(klass, cls):
                names.add(rec.get("name", k))
        return names

    @classmethod
    def common_problems(cls, record):
        """``after`` a build phase or ``update``, ``required`` true or false."""
        problems = []
        after = record.get("after")
        if after is not None and after not in UPLOAD_AFTER:
            problems.append(f"after should be a lux build phase ({', '.join(BUILD_PHASES)}) "
                            f"or {UPDATE_PHASE!r}, not {after!r}")
        elif after is not None and cls.needs_review:
            problems.append(f"after: what {cls.__name__} makes is checked before it is sent, so "
                            f"no build or update can run it")
        required = record.get("required")
        if required is not None and not isinstance(required, bool):
            problems.append(f"required should be true or false, not {required!r}")
        return problems

    # --- where -----------------------------------------------------------------

    def placeholders(self):
        """``{placeholder: value}`` for `destination`; ``{token}`` read and
        ``{machine}`` checked only when `dest` names it (ValueError when the
        alias is not set or not one)."""
        values = {"name": self.name, "host": short_host(),
                  "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d")}
        if "{machine}" in (self.record.get("dest") or ""):
            from lux_pipeline.config_schema import SETTING
            alias = getattr(self.configs, "machine_alias", None)
            if not alias:
                raise ValueError(f"upload {self.name}: dest names {{machine}}, and this machine "
                                 f"has no alias: set LUX_MACHINE_ALIAS in its .env (lux "
                                 f"initialize asks for it)")
            problem = SETTING["machine_alias"].problem(alias)
            if problem:
                raise ValueError(f"upload {self.name}: {problem} (LUX_MACHINE_ALIAS)")
            values["machine"] = alias
        if "{token}" in (self.record.get("dest") or ""):
            from lux_pipeline.process.phases.merge import read_update_token
            values["token"] = read_update_token(self.configs).strip("_")
        return values

    def destination(self):
        """``dest`` filled in (`PLACEHOLDERS`), once per uploader, always
        ending ``/``; ValueError when there is none or it cannot be."""
        if self._dest is None:
            dest = self.record.get("dest")
            if not isinstance(dest, str) or not dest:
                raise ValueError(f"upload {self.name} has no dest")
            problem = placeholder_problem(dest)
            if problem:
                raise ValueError(f"upload {self.name}: {problem}")
            self._dest = dest.format_map(self.placeholders()).rstrip("/") + "/"
        return self._dest

    def transfer(self):
        return transfer_for(self.destination(), self.configs)

    def check_writable(self):
        """None when this machine can write to the destination, else why not."""
        try:
            dest = self.destination()
            transfer = self.transfer()
        except Exception as e:
            return f"upload {self.name}: {e}"
        problem = transfer.check_writable(dest, region=self.region)
        return f"upload {self.name}: {problem}" if problem else None

    # --- what --------------------------------------------------------------------

    def get_uploads(self):
        """``[{"src": a file or directory, "dest": URL below which it goes,
        "last": [names sent after the rest], "label": ...}]``, run in the
        driver before any worker starts. A directory's files keep their
        paths below ``dest``, a file its name. May make the files first
        (a backup); raises when it cannot say what to send, and
        `NothingDue` when it has sent it all already."""
        raise NotImplementedError(f"{type(self).__name__}.get_uploads")

    def uploads_from(self, path):
        """`get_uploads` for files already made, at `path` (``lux upload
        --file``): an upload that failed after making them sends them
        again without making them again. ValueError for an uploader that
        makes nothing."""
        raise ValueError(f"upload {self.name}: {type(self).__name__} makes nothing to send "
                         f"again; --file is for an upload that makes its files (the idmap "
                         f"backup)")

    def process(self, upload):
        """Send one of `get_uploads`'s uploads; ``(files, bytes)`` sent.
        Anything else to count goes in `tally`."""
        label = upload.get("label") or f"{self.name}/{os.path.basename(upload['src'])}"
        return transfer_for(upload["dest"], self.configs).upload(
            upload["src"], upload["dest"], self.progress, label, last=upload.get("last") or (),
            region=self.region)

    def finish(self, uploads):
        """Run in the driver once every one of `uploads` has arrived (never
        after a failure): a pointer to what was sent, say. Nothing here."""
        return None

    def stale(self):
        """None when what this uploads has not changed since it was last
        uploaded, else why: ``lux build`` asks a ``required`` upload
        before it starts. Nothing here can tell, so None."""
        return None

    def current(self):
        """Asked when `stale` is None: what to tell a person who wants to
        know whether to upload again, or None when nothing here can tell."""
        return None


class FileUploader(BaseUploader):
    """The files below a directory setting that match its globs, each to
    the same path below ``dest``::

        "from": "exports_dir",      # a directory setting (DIRECTORIES)
        "path": "",                 # a directory below it (default: itself)
        "include": ["*.jsonl.gz"],  # globs on a file's name or its path below (default: all)
        "exclude": []

    Each file is one upload, so the workers share them. Hidden files
    (``.``) and files still arriving (``.part``, ``.tmp``) are never sent."""

    required_keys = ("from",)
    optional_keys = {"path": "", "include": [], "exclude": []}

    SKIP_SUFFIXES = (".part", ".tmp")

    @classmethod
    def record_problems(cls, record):
        problems = []
        where = record.get("from")
        if where is not None and where not in DIRECTORIES:
            problems.append(f"from should be one of {', '.join(DIRECTORIES)}, not {where!r}")
        path = record.get("path")
        if path is not None and (not isinstance(path, str) or os.path.isabs(path)
                                 or ".." in path.split("/")):
            problems.append(f"path should be a directory below {where or 'from'}, not {path!r}")
        for k in ("include", "exclude"):
            globs = record.get(k)
            if globs is not None and not (isinstance(globs, list)
                                          and all(isinstance(g, str) and g for g in globs)):
                problems.append(f"{k} should be a list of globs, not {globs!r}")
        return problems

    def directory(self):
        """The directory the files are found below."""
        where = self.record.get("from")
        if where not in DIRECTORIES:
            raise ValueError(f"upload {self.name}: from should be one of {', '.join(DIRECTORIES)}, "
                             f"not {where!r}")
        base = getattr(self.configs, where, None)
        if not base:
            raise ValueError(f"upload {self.name}: {where} is not set on this machine")
        return os.path.join(base, self.record.get("path") or "")

    def wanted(self, rel):
        name = rel.rsplit("/", 1)[-1]
        if name.startswith(".") or name.endswith(self.SKIP_SUFFIXES):
            return False
        return wanted(rel, self.record.get("include"), self.record.get("exclude"))

    def get_uploads(self):
        top = self.directory()
        if not os.path.isdir(top):
            raise FileNotFoundError(f"upload {self.name}: no directory {top}")
        dest = self.destination()
        out = []
        for root, dirs, names in os.walk(top):
            dirs[:] = sorted(d for d in dirs if not d.startswith("."))
            for n in sorted(names):
                path = os.path.join(root, n)
                rel = os.path.relpath(path, top).replace(os.sep, "/")
                if not os.path.isfile(path) or not self.wanted(rel):
                    continue
                below = rel.rsplit("/", 1)[0] + "/" if "/" in rel else ""
                out.append({"src": path, "dest": dest + below, "label": f"{self.name}/{rel}"})
        if not out:
            raise FileNotFoundError(f"upload {self.name}: no file below {top} matches "
                                    f"{self.record.get('include') or 'anything'}")
        return out


# the key in an update's export.json ``files`` of the file sent last
MANIFEST_FILE = "manifest"


class UpdatePatchUploader(BaseUploader):
    """The patch files one ``lux update`` wrote (`process/update/export.py`:
    every file its ``export.json`` names, the MarkLogic JSONL, the deletes,
    the SPARQL Update files, ...), each to its name below ``dest``, and
    nothing else in ``<exports_dir>/updates/``; one named ``manifest`` goes
    last, so a reader that sees it knows the rest arrived::

        {
            "name": "update_export", "type": "upload",
            "uploaderClass": "lux_pipeline.process.base.uploader.UpdatePatchUploader",
            "dest": "s3://yale-lux-data/exports/{machine}/updates/",
            "after": "update"
        }

    Run as a step of ``lux update`` (``after: update``) it reads that
    update's ``P/work/export.json`` (`PARENT_RUN_ENV` names ``P``); by
    hand, ``lux upload --type NAME --file P`` (the update's prefix, its
    work directory or its ``export.json``) sends one update's files
    again. The files are named for the update, so one update's never
    overwrite another's."""

    def export_record(self, path):
        """``(export.json's data, its path)`` for `path`: an update's
        prefix, its work directory, or the file itself."""
        from lux_pipeline.process.update.work import WorkDir
        from lux_pipeline.process.utils.io import read_json
        name = WorkDir.EXPORT
        path = os.path.abspath(os.path.expanduser(path)).rstrip("/")
        candidates = [path] if os.path.isfile(path) else [
            WorkDir.of(path).file(name), WorkDir(path).file(name)]
        for c in candidates:
            if os.path.isfile(c):
                data = read_json(c)
                if not isinstance(data, dict) or not isinstance(data.get("files"), dict):
                    raise ValueError(f"upload {self.name}: {c} is not an update's {name}")
                return data, c
        raise FileNotFoundError(f"upload {self.name}: no {name} at {path} (an update's "
                                f"prefix, its work directory or the file)")

    def uploads_from(self, path):
        data, where = self.export_record(path)
        dest = self.destination()
        out = []
        files = data.get("files") or {}
        order = sorted(files, key=lambda what: (what == MANIFEST_FILE, what))
        for what in order:
            src = files[what]
            if not src or not os.path.isfile(src):
                raise FileNotFoundError(f"upload {self.name}: {where} names {what} as {src}, "
                                        f"which is not there")
            out.append({"src": src, "dest": dest, "label": f"{self.name}/{os.path.basename(src)}"})
        if not out:
            raise ValueError(f"upload {self.name}: {where} names no file")
        logger.info(f"upload {self.name}: {len(out)} file(s) of {where}")
        return out

    def get_uploads(self):
        parent = os.environ.get(PARENT_RUN_ENV)
        if not parent:
            raise ValueError(f"upload {self.name}: run by lux update after its export step, "
                             f"or by hand with --file <the update's prefix>")
        return self.uploads_from(parent)


# the pointer to an idmap's latest backup, below the upload's dest
LATEST = "latest-{map}.json"


class IdmapBackupUploader(BaseUploader):
    """The identity map, backed up and sent off the machine: losing it
    would change every published URI (docs/rebuild.md, "Backing up the
    idmap")::

        {
            "name": "idmap_backup", "type": "upload",
            "uploaderClass": "lux_pipeline.process.base.uploader.IdmapBackupUploader",
            "dest": "s3://yale-lux-data/backup/{machine}/idmap/",
            "after": "identify",
            "required": true
        }

    ``map`` names the map (default: the machine's ``idmap_name``), ``keep``
    how many backups stay on this machine (default 2; the bucket keeps
    them all, as its own rules say).

    `get_uploads` reads the idmap's `change_marker`, then makes a native
    backup (`process.backup.Backup`: both tables COPYed in one snapshot,
    gzipped) in ``<backup_dir>/offsite/<name>/<map>-<UTC time>/`` with its
    ``manifest.json`` (which carries the marker and the update token); the
    directory goes to ``<dest><map>-<time>/``, the manifest last, so a
    backup in the bucket with no manifest did not finish. `finish` then
    puts ``<dest>latest-<map>.json``, the pointer to it with the marker,
    and leaves the newest ``keep`` local copies. `stale` compares the
    idmap's marker now with the pointer's: anything written to either
    table since (a counter, a TRUNCATE, a restore) makes it stale, and so
    does no pointer at all.

    Each backup is signed (`UploadSignature`) with this record's key on
    this machine, ``~/.lux/keys/<name>.<machine>.key`` (`key_name`; made
    the first time): ``signature.json`` beside the manifest covers every
    file and the update token and names the key, and ``lux restore``
    checks it (`verify_backup`) before it replaces the idmap, with the key
    of the machine that made the backup. The key never goes where the
    backups do."""

    optional_keys = {"map": None, "keep": 2}

    def key_name(self):
        """The name of the key this machine signs its backups with: the
        record's, a dot and this machine's alias (`machine_alias`,
        ``LUX_MACHINE_ALIAS``), so each machine has its own key and a
        restore on another machine reads the one named by the backup's
        signature (``idmap_backup.prod.key`` beside ``idmap_backup.dev.key``).
        The record's name alone on a machine with no alias."""
        alias = getattr(self.configs, "machine_alias", None)
        return f"{self.name}.{alias}" if alias else self.name

    @classmethod
    def record_problems(cls, record):
        problems = []
        keep = record.get("keep")
        if keep is not None and (isinstance(keep, bool) or not isinstance(keep, int) or keep < 1):
            problems.append(f"keep should be a whole number of backups, at least 1, not {keep!r}")
        name = record.get("map")
        if name is not None and not (isinstance(name, str) and name):
            problems.append(f"map should be the name of a map record, not {name!r}")
        return problems

    def map_name(self):
        name = self.record.get("map") or getattr(self.configs, "idmap_name", None)
        if not name:
            raise ValueError(f"upload {self.name}: no map, and this machine has no idmap_name")
        return name

    def open_idmap(self):
        """The map, instantiated; ValueError when it cannot say what has
        changed (not a Postgres idmap)."""
        store = self.configs.instantiate_map(self.map_name())["store"]
        # a probe: only the Postgres idmap can say what has changed
        if not callable(getattr(store, "change_marker", None)):
            raise ValueError(f"upload {self.name}: map {self.map_name()} is a "
                             f"{type(store).__name__}, which cannot say what has changed; "
                             f"only the Postgres idmap is backed up this way")
        return store

    def local_dir(self):
        base = getattr(self.configs, "backup_dir", None)
        if not base:
            raise ValueError(f"upload {self.name}: no backup_dir on this machine")
        return os.path.join(base, "offsite", self.name)

    # the latest backup's pointer, once `stale` has found the map as it was
    unchanged_since = None

    def latest_url(self):
        return self.destination() + LATEST.format(map=self.map_name())

    def get_uploads(self):
        from lux_pipeline.process.backup import Backup
        idmap = self.open_idmap()
        name = self.map_name()
        why = Backup.refused(idmap)
        if why:
            raise ValueError(f"upload {self.name}: {why}")
        # the key first: a backup it cannot sign is not made
        signer = UploadSignature(self.key_name())
        signer.key(make=True)
        marker = idmap.change_marker()
        stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        out = os.path.join(self.local_dir(), f"{name}-{stamp}")
        if os.path.exists(out):
            raise FileExistsError(f"upload {self.name}: {out} is there already")
        backup = Backup.new(out)
        try:
            backup.check_space([idmap])
        except RuntimeError as e:
            raise OSError(f"upload {self.name}: {e}") from e
        logger.info(f"upload {self.name}: backing up {name} to {out}")
        try:
            backup.add(idmap, "map", name)
            backup.finish(change_marker=marker, update_token=idmap.update_token,
                          machine=getattr(self.configs, "machine_alias", None))
            signer.sign(out, backup.manifest.get("update_token"))
        except BaseException:
            shutil.rmtree(out, ignore_errors=True)
            raise
        return [self.upload_of(backup, backup.entries[0])]

    def upload_of(self, backup, entry):
        """The upload that sends `backup`, whose `entry` is the map."""
        from lux_pipeline.process.backup import MANIFEST
        label = os.path.basename(backup.directory)
        return {"src": backup.directory, "dest": f"{self.destination()}{label}/",
                "last": [MANIFEST], "label": f"{self.name}/{label}", "backup": label,
                "map": self.map_name(), "marker": backup.manifest["change_marker"],
                "token": backup.manifest.get("update_token"),
                "rows": entry.get("rows"), "bytes": entry.get("bytes")}

    def uploads_from(self, path):
        """A backup `get_uploads` made whose upload failed, sent as it is:
        a directory with this map's ``manifest.json``. One made before
        the idmap last changed is still sent, and the pointer records its
        marker, so ``--check`` still finds the idmap's backup behind. Its
        signature must be this record's and right; one made before
        backups were signed is signed now."""
        from lux_pipeline.process.backup import MANIFEST, Backup
        out = os.path.abspath(os.path.expanduser(path))
        name = self.map_name()
        try:
            backup = Backup.open(out)
        except ValueError as e:
            raise ValueError(f"upload {self.name}: {e}") from e
        entries = [e for e in backup.entries if e.get("name") == name]
        if not entries or "change_marker" not in backup.manifest:
            raise ValueError(f"upload {self.name}: {out} is not a backup of {name} made by "
                             f"this upload (no entry for it, or no change marker)")
        token = backup.manifest.get("update_token")
        if os.path.exists(os.path.join(out, SIGNATURE)):
            UploadSignature.verify(out, token, (MANIFEST, *entries[0].get("files", ())),
                                   keys={self.key_name()}, what=f"upload {self.name}: {out}")
        else:
            logger.warning(f"upload {self.name}: {out} was made before backups were signed: "
                           f"signing it now (a backup is signed only so: check it is one this "
                           f"machine made)")
            UploadSignature(self.key_name()).sign(out, token)
        now = json.loads(json.dumps(self.open_idmap().change_marker()))
        if now != backup.manifest["change_marker"]:
            logger.warning(f"upload {self.name}: {name} has changed since {os.path.basename(out)} "
                           f"was made; sending it anyway, and the idmap's backup stays behind "
                           f"until a new one is sent")
        made = backup.manifest.get("created")
        logger.info(f"upload {self.name}: sending {out}" + (f", made {made}" if made else ""))
        return [self.upload_of(backup, entries[0])]

    def finish(self, uploads):
        """The pointer, then the local copies pruned."""
        for u in uploads:
            pointer = {"backup": u["backup"], "url": u["dest"], "map": u["map"],
                       "token": u["token"], "change_marker": u["marker"],
                       "rows": u["rows"], "bytes": u["bytes"],
                       "machine": getattr(self.configs, "machine_alias", None),
                       "host": socket.gethostname(),
                       "uploaded": datetime.datetime.now(datetime.timezone.utc).isoformat(
                           timespec="seconds")}
            self.transfer().write_object(self.latest_url(), json.dumps(pointer, indent=2) + "\n",
                                         region=self.region)
            logger.info(f"upload {self.name}: {u['dest']} is the latest backup of {u['map']} "
                        f"({self.latest_url()})")
        self.prune()

    def prune(self):
        """Remove all but the newest ``keep`` finished backups of this map
        from `local_dir` (only those named as `get_uploads` names them)."""
        from lux_pipeline.process.backup import Backup
        keep = self.record.get("keep") or 2
        top = self.local_dir()
        prefix = f"{self.map_name()}-"
        if not os.path.isdir(top):
            return []
        done = sorted(d for d in os.listdir(top) if d.startswith(prefix)
                      and Backup.is_finished(os.path.join(top, d)))
        gone = done[:-keep]
        for d in gone:
            shutil.rmtree(os.path.join(top, d), ignore_errors=True)
            logger.info(f"upload {self.name}: removed the local copy {d}")
        return gone

    def latest(self):
        """The pointer to the latest backup in the bucket, or None."""
        body = self.transfer().read_object(self.latest_url(), region=self.region)
        return json.loads(body) if body else None

    def stale(self):
        try:
            latest = self.latest()
        except Exception as e:
            return f"upload {self.name}: cannot read {self.latest_url()}: {type(e).__name__}: {e}"
        if latest is None:
            return (f"upload {self.name}: {self.map_name()} has never been backed up to "
                    f"{self.destination()}: lux upload --type {self.name}")
        marker = self.open_idmap().change_marker()
        if marker != latest.get("change_marker"):
            return (f"upload {self.name}: {self.map_name()} has changed since its latest "
                    f"backup, {latest.get('url')} ({latest.get('uploaded')}): "
                    f"lux upload --type {self.name}")
        self.unchanged_since = latest
        return None

    @classmethod
    def verify_backup(cls, cfgs, backup, entry, allow_unsigned=False):
        """Raise ``RuntimeError`` unless `backup` (a `Backup`) is signed,
        as it is, by an upload record of this class (`record_names`: one
        disabled here too, as on a machine that does not back up) on any
        machine (`key_name`), with that key here, its signature covering the
        manifest and `entry`'s files. With `allow_unsigned`, an unsigned
        one passes at a warning, and so does one whose key is not here,
        its files still checked (`UploadSignature.verify`). What ``lux
        restore`` asks before it replaces the idmap."""
        from lux_pipeline.process.backup import MANIFEST
        return UploadSignature.verify(
            backup.directory, backup.manifest.get("update_token"),
            (MANIFEST, *entry.get("files", ())), keys=cls.record_names(cfgs),
            allow_unsigned=allow_unsigned, what=f"the backup {backup.directory}", aliased=True)

    def current(self):
        latest = self.unchanged_since
        return latest and (f"{self.name}: {self.map_name()} has not changed since its latest backup, "
                           f"{latest.get('url')} ({latest.get('uploaded')}): nothing to upload")


def idmap_backups(cfgs, map_name=None):
    """The upload records backing up `map_name` (default the machine's
    ``idmap_name``) with an `IdmapBackupUploader`, by name."""
    from lux_pipeline.process.utils.objects import roots_of
    map_name = map_name or getattr(cfgs, "idmap_name", None)
    out = []
    for name, rec in sorted((getattr(cfgs, "uploads", None) or {}).items()):
        cls, _ = uploader_class(rec, roots_of(cfgs))
        if cls is not None and issubclass(cls, IdmapBackupUploader) \
                and (rec.get("map") or getattr(cfgs, "idmap_name", None)) == map_name:
            out.append(name)
    return out


def backup_reminder(cfgs, map_name):
    """What to log after a command changed `map_name` outside a build (a
    restore, expired YUIDs): the uploads to run, or None when none backs
    it up."""
    names = idmap_backups(cfgs, map_name)
    if not names:
        return None
    return (f"{map_name} has changed and its off-machine backup is now behind: "
            f"lux upload --type {','.join(names)} (lux build refuses to start until it is "
            f"backed up, unless --force)")
