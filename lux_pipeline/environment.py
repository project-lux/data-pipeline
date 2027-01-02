"""An installation's ``.env`` (`EnvFile`) and the ``~/.lux`` it may be kept
in (`EnvHome`): the one reader of a ``.env``. `runtime.get_basepath` reads
the ones every ``lux`` command finds at its start (`EnvFile.found`) and
`runtime.use_env` the one ``--env`` names (`EnvFile.named`); `lux
initialize` writes and finds them."""

import os
import re
from pathlib import Path

from lux_pipeline.config_schema import MACHINE_VARIABLES, SETTINGS
from lux_pipeline.log import warn_once
from lux_pipeline.process.utils.io import lux_home_file, write_private

# the settings of the first installation in ~/.lux, and the name of the
# symlink to it lux reads from anywhere (EnvFile.paths)
DEFAULT_ENV = "default.env"
HOME_ENV = ".env"


class EnvFile:
    """The .env at `path`, there or not."""

    # A .env sets only these. A .env is read from the current directory, and
    # every variable it set reached every worker and child process: PYTHONPATH
    # or LD_PRELOAD in a .env another user left in a directory the operator
    # ran `lux` from ran their code as the operator
    PREFIX = "LUX_"
    # its owner's alone. It may hold the database's password
    # (LUX_PG_PASSWORD), and `problem` refuses one others can write
    MODE = 0o600
    # every variable that says something of the machine
    MACHINE_VARS = tuple(MACHINE_VARIABLES)
    # a variable whose name ends so holds a secret (`warning`)
    SECRET_SUFFIXES = ("PASSWORD", "TOKEN", "DSN")

    def __init__(self, path):
        self.path = Path(path)

    @classmethod
    def paths(cls):
        """Where ``lux`` looks for a ``.env``, in order of precedence: the
        current directory, then ``~/.lux/.env``."""
        return [Path.cwd() / ".env", Path(lux_home_file(".env"))]

    @classmethod
    def found(cls):
        """The `EnvFile` of each of `paths` that exists, in order."""
        return [cls(p) for p in cls.paths() if p.is_file()]

    @classmethod
    def named(cls, value):
        """The ``.env`` file ``--env value`` names. A bare name (no ``/``) is
        ``~/.lux/<name>.env`` and nothing else, so a file or directory of that
        name in the current directory is never read in its place; a path (a
        ``/`` in it, as ``./prod`` or ``~/lux/data``) is that file, or that
        directory's ``.env``. Raises ``FileNotFoundError`` saying what was
        tried."""
        if "/" not in value and os.sep not in value and value not in (".", ".."):
            named = Path(lux_home_file(f"{value}.env"))
            if named.is_file():
                return cls(named)
            raise FileNotFoundError(f"no .env for --env {value} (tried {named}; for a file or "
                                    f"directory here, write ./{value})")
        p = Path(value).expanduser()
        if p.is_file():
            return cls(p)
        if p.is_dir() and (p / ".env").is_file():
            return cls(p / ".env")
        tried = p / ".env" if p.is_dir() else p
        raise FileNotFoundError(f"no .env for --env {value} (tried {tried})")

    def problem(self):
        """Why this ``.env`` must not be read, or None: one another user
        owns or can write could set ``LUX_BASEPATH``, and with it every
        class the configuration names."""
        path = self.path
        st = os.stat(path)
        if hasattr(os, "getuid") and st.st_uid != os.getuid():
            return f"{path} belongs to another user"
        if st.st_mode & 0o022:
            return f"{path} can be written by other users (chmod go-w {path})"
        return None

    def warning(self):
        """Why this ``.env``, which is read (`problem` is None), should be
        made its owner's alone, or None: it sets a secret (a variable
        ending `SECRET_SUFFIXES`, with a value) and other users can read it.
        Reported, not refused, until the build servers' files are checked."""
        path = self.path
        if not os.stat(path).st_mode & 0o044:
            return None
        secrets = sorted(k for k, v in self.values.items() if v and k.endswith(self.SECRET_SUFFIXES))
        if not secrets:
            return None
        return (f"{path} sets {', '.join(secrets)} and other users can read it: "
                f"chmod 600 {path}")

    def exists(self):
        return self.path.exists()

    def __str__(self):
        """As `lux initialize` reports it: ``~/.lux/<file>`` in ``~/.lux``,
        ``.env`` in the installation."""
        if self.path.parent == EnvHome().path:
            return f"~/.lux/{self.path.name}"
        return self.path.name

    @property
    def values(self):
        """The ``LUX_`` variables it sets (`PREFIX`), ``{}`` when there is
        none; any other is ignored, with a warning once per file."""
        from dotenv import dotenv_values
        if not self.path.is_file():
            return {}
        path = self.path
        values = dotenv_values(path, encoding="utf-8")
        ignored = sorted(k for k in values if not k.startswith(self.PREFIX))
        if ignored:
            warn_once(f"{path}: only {self.PREFIX} variables are read from a .env; ignored "
                      f"{', '.join(ignored)}", key=(".env", str(path)))
        return {k: v for k, v in values.items() if k.startswith(self.PREFIX) and v is not None}

    @property
    def basepath(self):
        """The LUX_BASEPATH it sets (`values`), or ``""``."""
        try:
            return self.values.get("LUX_BASEPATH", "")
        except OSError:
            return ""

    def is_of(self, root):
        """Whether it is the installation at `root`'s: its LUX_BASEPATH is
        `root` or under it."""
        bp = self.basepath
        return bool(bp) and (Path(bp) == root or root in Path(bp).parents)

    def settings(self, base):
        """The installation's settings as `Config` will read them: the base
        record `base`'s, with those this file sets over them
        (`config_schema.SETTINGS`)."""
        values = {var: (value or "").strip() for var, value in self.values.items()}
        return {**base, **{s.key: values[s.variable] for s in SETTINGS if values.get(s.variable)}}

    def use(self):
        """Make this process read the installation's machine settings, as a
        ``lux`` started there would: every machine variable (`MACHINE_VARS`)
        taken from this file, none from elsewhere."""
        for var in self.MACHINE_VARS:
            os.environ.pop(var, None)
        os.environ.update({k: v for k, v in self.values.items() if k in self.MACHINE_VARS})

    def write(self, text):
        """Make `text` its content, readable and writable by its owner only
        (`MODE`): a new file is created so, an existing one is made so
        before anything is written to it (`write_private`)."""
        write_private(self.path, text, self.MODE)

    # a value written as it is: `values` (python-dotenv) reads it back the
    # same. Anything else is single-quoted (`quote`)
    _PLAIN = re.compile(r"[^\s'\"#\\]*")

    @classmethod
    def quote(cls, value):
        """`value` as written after ``VAR=`` so that `values` reads back
        exactly `value`: as it is when plain, otherwise single-quoted with
        ``\\`` and ``'`` escaped (python-dotenv's own rules, so a space, a
        ``#``, a quote or a trailing space survive). ValueError for a value
        it cannot hold: a line break (the rest would be read as variables of
        its own) or ``${`` (python-dotenv expands it, quoted or not, and has
        no escape for it)."""
        value = str(value)
        # every character str.splitlines breaks a line at (\x0b, \x0c,
        # \x85, \u2028, ... besides CR and LF): `set` reads the file so
        if value and value.splitlines() != [value]:
            raise ValueError("a value with a line break cannot be written to a .env")
        if "${" in value:
            raise ValueError("a value with '${' cannot be written to a .env (it is read as a "
                             "variable to expand)")
        if cls._PLAIN.fullmatch(value):
            return value
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"

    def set(self, values, replace=False):
        """Write `values` (``{variable: value}``) into it: a variable it does
        not set yet is appended; one it sets is kept, unless `replace`.
        Every other line stays as it is; the file is left its owner's alone
        (`write`). Each value is written so it reads back as it was
        (`quote`); a value that cannot be is refused (ValueError) before the
        file is touched. Returns the variables written."""
        quoted = {var: self.quote(value) for var, value in values.items()}
        lines = self.path.read_text(encoding="utf-8").splitlines() if self.exists() else []
        written = []
        for var, value in quoted.items():
            line = f"{var}={value}"
            at = [i for i, l in enumerate(lines) if l.strip().split("=", 1)[0].strip() == var]
            if at:
                if not replace or lines[at[0]] == line:
                    continue
                lines[at[0]] = line
            else:
                lines.append(line)
            written.append(var)
        if written:
            self.write("\n".join(lines) + "\n")
        return written


class EnvHome:
    """``~/.lux``: each installation's settings as ``<name>.env``, the first
    one's as ``default.env`` with ``.env`` linked to it."""

    def __init__(self):
        self.path = Path.home() / ".lux"

    def __str__(self):
        return str(self.path)

    def make(self):
        if not self.path.exists():
            self.path.mkdir(mode=0o700, parents=True)

    def taken(self, name):
        path = self.path / name
        return path.exists() or path.is_symlink()

    def find(self, root):
        """The `EnvFile` an earlier run wrote here for the installation at
        `root` (`EnvFile.is_of`: a layout change since moves it, and
        `lux initialize` points it back). None for none."""
        if not self.path.is_dir():
            return None
        for fn in sorted(self.path.iterdir()):
            if fn.name != HOME_ENV and fn.name.endswith(".env") and fn.is_file() \
                    and EnvFile(fn).is_of(root):
                return EnvFile(fn)
        # the plain ~/.lux/.env of an installation from before default.env
        plain = self.path / HOME_ENV
        if plain.is_file() and not plain.is_symlink() and EnvFile(plain).is_of(root):
            return EnvFile(plain)
        return None

    def add_default(self):
        """The first installation's `EnvFile`, ``default.env``, with ``.env``
        linked to it; None when another installation has either."""
        if self.taken(DEFAULT_ENV) or self.taken(HOME_ENV):
            return None
        os.symlink(DEFAULT_ENV, self.path / HOME_ENV)
        return EnvFile(self.path / DEFAULT_ENV)

    def add(self, root):
        """The `EnvFile` for another installation, at `root`: ``<name>.env``
        for ``lux --env <name>``, the directory's name made safe, never
        ``default``, with a number added when another installation has it."""
        base = re.sub(r"[^A-Za-z0-9_.-]+", "-", root.name).strip(".-") or "lux"
        if base == "default":
            base = "lux-default"
        name, n = base, 1
        while self.taken(f"{name}.env"):
            n += 1
            name = f"{base}-{n}"
        return EnvFile(self.path / f"{name}.env")
