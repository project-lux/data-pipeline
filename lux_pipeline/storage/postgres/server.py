"""The Postgres server an installation's stores talk to, as one object: the
connection settings of the cache defaults record (``host`` empty means the
local socket; ``user`` / ``dbname`` empty mean the operating-system user, as
libpq does), what to call it in a message, and the few questions asked of
the server itself rather than of a store: is it up, does a database exist,
create one. `lux initialize` and `lux testinstall` probe it, the web
dashboard names it, and `pg_tune.Server` connects through it.
"""

import getpass
import os

import psycopg2
from psycopg2 import sql

from lux_pipeline.storage.postgres.base import PostgresStorage


class PostgresServer:
    """A Postgres server and the settings to reach it: `settings` is
    ``{host, port, user, password, dbname}`` as `PostgresStorage.
    connection_settings` reads them. `from_cache_defaults` (and `of`, for a
    configuration) resolves a record's placeholders and blanks first, as
    `describe` and the database questions need."""

    # the sample caches.json's stand-ins, which mean "the default"
    PLACEHOLDERS = ("USERNAME", "PASSWORD", "DBNAME")

    def __init__(self, settings):
        self.settings = settings

    @classmethod
    def from_cache_defaults(cls, rec):
        """The server a cache defaults record (``caches.json`` or
        ``default_cache.json``) names, placeholders and blanks resolved the
        way the stores and libpq resolve them."""
        d = rec or {}
        osuser = os.getenv("USER") or getpass.getuser()

        def clean(key, default):
            v = d.get(key)
            return default if not v or v in cls.PLACEHOLDERS else v

        return cls({"host": clean("host", ""), "port": int(d.get("port") or 5432),
                    "user": clean("user", osuser), "password": clean("password", ""),
                    "dbname": clean("dbname", osuser)})

    @classmethod
    def of(cls, cfgs):
        """The server configuration `cfgs`'s cache defaults name
        (`PostgresStorage.cache_defaults`)."""
        return cls.from_cache_defaults(PostgresStorage.cache_defaults(cfgs))

    def describe(self):
        """Where it is, for a message: ``host:port`` or ``local socket``,
        the database and the user."""
        s = self.settings
        where = f"{s['host']}:{s['port']}" if s["host"] else "local socket"
        return f"{where}, database {s['dbname']}, user {s['user']}"

    def connect(self, dbname=None, timeout=5):
        """A new connection, the caller's to close: to `dbname` (default the
        settings' database), giving up after `timeout` seconds (None: libpq's
        own, which is to wait)."""
        kw = PostgresStorage.connection_settings(self.settings, {"pgDbname": dbname})
        if timeout is not None:
            kw["connect_timeout"] = timeout
        return psycopg2.connect(**kw)

    @staticmethod
    def version_of(cur):
        """The server's ``SELECT version()``, whole, through cursor `cur`."""
        cur.execute("SELECT version()")
        return cur.fetchone()[0]

    def probe(self, timeout=5):
        """Connect and ask the server its version: ``"<version> at
        <describe()>"``; raises on failure."""
        conn = self.connect(timeout=timeout)
        try:
            with conn.cursor() as cur:
                version = self.version_of(cur).split(",")[0]
        finally:
            conn.close()
        return f"{version} at {self.describe()}"

    def _connect_somewhere(self, timeout):
        """A connection to the settings' database, else to ``postgres``;
        raises the last failure when neither answers."""
        last = None
        for dbname in (self.settings["dbname"], "postgres"):
            try:
                return self.connect(dbname, timeout)
            except Exception as e:
                last = e
        raise last

    def database_status(self, name, timeout=5):
        """``(exists, can_create)`` for database `name` as seen by the
        connecting role: whether it exists, and whether the role may create
        databases. Tries the configured database, then ``postgres``."""
        conn = self._connect_somewhere(timeout)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
                exists = cur.fetchone() is not None
                cur.execute("SELECT rolcreatedb OR rolsuper FROM pg_roles WHERE rolname = current_user")
                row = cur.fetchone()
                can_create = bool(row and row[0])
            return exists, can_create
        finally:
            conn.close()

    def create_database(self, name, timeout=5):
        """``CREATE DATABASE name`` through the configured or the ``postgres``
        database (autocommit, as Postgres requires). The name is composed as
        an identifier, never spliced (`lux initialize` checks it first)."""
        conn = self._connect_somewhere(timeout)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
            return True
        finally:
            conn.close()
