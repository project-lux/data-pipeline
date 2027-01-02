"""The text of a statement handed to a stubbed cursor: a string as it is,
a `psycopg2.sql` composition rendered as Postgres would read it (an
identifier double-quoted, an inner ``"`` doubled), without the
connection psycopg2's own ``as_string`` needs."""

from psycopg2 import sql


def sql_text(statement):
    if isinstance(statement, str):
        return statement
    if isinstance(statement, sql.Composed):
        return "".join(sql_text(part) for part in statement.seq)
    if isinstance(statement, sql.SQL):
        return statement.string
    if isinstance(statement, sql.Identifier):
        return ".".join('"' + s.replace('"', '""') + '"' for s in statement.strings)
    raise TypeError(f"not a statement: {statement!r}")
