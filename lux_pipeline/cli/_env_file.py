"""An installation's ``.env`` (`EnvFile`) and the ``~/.lux`` it may be kept
in (`EnvHome`), as `lux initialize` writes and finds them. What every
``lux`` command reads at its start is `runtime`'s."""

import os
import re
from pathlib import Path

from lux_pipeline.config_schema import MACHINE_VARIABLES, SETTINGS

# the settings of the first installation in ~/.lux, and the name of the
# symlink to it lux reads from anywhere (runtime.dotenv_paths)
DEFAULT_ENV = "default.env"
HOME_ENV = ".env"


class EnvFile:
    """The .env at `path`, there or not."""

    # its owner's alone. It may hold the database's password
    # (LUX_PG_PASSWORD), and runtime.dotenv_problem refuses one others can write
    MODE = 0o600
    # every variable that says something of the machine
    MACHINE_VARS = tuple(MACHINE_VARIABLES)

    def __init__(self, path):
        self.path = Path(path)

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
        """The ``LUX_`` variables it sets, ``{}`` when there is none."""
        from dotenv import dotenv_values
        if not self.path.is_file():
            return {}
        return {k: v for k, v in dotenv_values(self.path).items()
                if k.startswith("LUX_") and v is not None}

    @property
    def basepath(self):
        """The LUX_BASEPATH it sets, or ``""``."""
        try:
            for line in self.path.read_text().splitlines():
                if line.strip().startswith("LUX_BASEPATH"):
                    return line.split("=", 1)[1].strip().strip("'\"")
        except OSError:
            pass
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
        before anything is written to it."""
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, self.MODE)
        try:
            os.fchmod(fd, self.MODE)
        except BaseException:
            os.close(fd)
            raise
        with os.fdopen(fd, "w") as fh:
            fh.write(text)

    def set(self, values, replace=False):
        """Write `values` (``{variable: value}``) into it: a variable it does
        not set yet is appended; one it sets is kept, unless `replace`.
        Every other line stays as it is; the file is left its owner's alone
        (`write`). Returns the variables written."""
        lines = self.path.read_text().splitlines() if self.exists() else []
        written = []
        for var, value in values.items():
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
