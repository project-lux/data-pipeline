"""The ``rule_tables`` store (docs/artifacts.md, "Record rules"): compiled,
read and applied.

`RuleTables` compiles the tables the record rules
(`lux_pipeline.artifacts.rules`) read, keyed ``<table>:<key>``; `TableStore`
reads it, and `tables_store` opens it once per process.

`Mapper.apply_rules`, in `post_mapping` after the entity judgments and
before the record fixes, asks `RuleSet.for_class` for the rules of this
source and the record's class (a record of a class no rule covers costs a
dict lookup), reads every key they could use from the ``rule_tables``
store in one transaction, and applies each rule in name order.

The rules of a source are built once per mapper, on first use, never in
``__init__``; the store is opened on first use in the process, and a rule
whose table is not in it (no ``rule_tables`` record, the store not made)
changes nothing.
"""

import datetime
import logging

from lux_pipeline.artifacts.rules.base import rule_class, table_rules

from ..base import ArtifactError
from .base import CompiledStore, StoreReader, opened_store, where, write_store

logger = logging.getLogger("lux_pipeline")

class RuleTables(CompiledStore):
    """``{"files": ["rule_tables.lmdb"], "artifacts": [members]}``: the
    tables the record rules read (docs/artifacts.md, "Record rules"), from
    each member's ``(table, key, value[, origin])`` rows
    (`ArtifactGenerator.table_rows`), keyed ``<table>:<key>``, each value
    ``{"value", "origin": {"artifact": member, ...}}``.

    A row is checked by the class of the rule reading its table
    (`Rule.table_row`: a URI made canonical, say) and left out, logged and
    listed in `left_out` when it fails, the store made with the rest. Rows
    of a table no configured rule reads are not compiled (a warning: a rule
    not configured yet, or a misspelt table). A key given twice keeps the
    later row (member order, then row order), a warning when the values
    differ. Only when rows were bad and none was good is nothing made."""

    compiles = "table_rows"
    db_name = b"tables"

    def compile(self):
        """``(entries, counts)``."""
        rules = table_rules(self.configs)
        entries = {}
        counts = {m: {"rows": 0, "bad": 0, "no rule": 0} for m in self.members}
        tables = {}
        unread = {}
        self.left_out = []
        first_bad = None
        conflicts = 0
        for member, item in self.member_items():
            try:
                table, key, value, *rest = item
            except (TypeError, ValueError):
                raise ArtifactError(f"{self.name}: member {member} gave {item!r}, not "
                                    f"(table, key, value[, origin])")
            extra = rest[0] if rest and isinstance(rest[0], dict) else {}
            origin = {"artifact": member, **extra}
            c = counts[member]
            cls = rules.get(table)
            if cls is None:
                c["no rule"] += 1
                unread[table] = unread.get(table, 0) + 1
                continue
            try:
                key, value = cls.table_row(key, value, self.configs)
            except ValueError as e:
                here = f"{where(origin)} ({table})"
                first_bad = first_bad or (here, str(e))
                c["bad"] += 1
                logger.error(f"{self.name}: {here} left out: {e}")
                self.left_out.append({"origin": here, "problem": str(e)})
                continue
            k = f"{table}:{key}"
            have = entries.get(k)
            if have is not None and have["value"] != value:
                conflicts += 1
                logger.debug(f"{self.name}: {k}: {where(origin)} gives {value}, not "
                             f"{have['value']} ({where(have['origin'])})")
            if have is None:
                tables[table] = tables.get(table, 0) + 1
            entries[k] = {"value": value, "origin": origin}
            c["rows"] += 1
        bad = sum(c["bad"] for c in counts.values())
        if bad and not entries:
            raise ArtifactError(f"{self.name}: no good row; {bad:,} bad, the first "
                                f"{first_bad[0]}: {first_bad[1]}")
        if bad:
            logger.warning(f"{self.name}: {bad:,} bad rows left out, made with the other "
                           f"{len(entries):,}; correct them in the member")
        if unread:
            logger.warning(f"{self.name}: no configured rule reads "
                           + ", ".join(f"{t} ({n:,} rows)" for t, n in sorted(unread.items()))
                           + ": not compiled")
        if conflicts:
            logger.warning(f"{self.name}: {conflicts:,} keys given twice with different values; "
                           f"the later is kept")
        return entries, {"members": counts, "tables": tables, "conflicts": conflicts,
                         "left out": len(self.left_out)}

    def generate(self, out_dir):
        rel = self.one_file()
        entries, counts = self.compile()
        meta = {"store": self.name, "kind": "rule tables",
                "built_at": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
                **counts}
        written = write_store(self.out_path(out_dir, rel), self.db_name, entries, meta)
        logger.info(f"{self.name}: "
                    + (", ".join(f"{t} {n:,}" for t, n in sorted(counts["tables"].items()))
                       or "no rows")
                    + (f"; {written['too long']:,} keys too long for LMDB left out"
                       if written["too long"] else ""))
        return {rel: written["entries"]}


class TableStore(StoreReader):
    """The rule tables store's file (`RuleTables`), read."""

    db_name = RuleTables.db_name

    def lookup(self, wanted):
        """``{(table, key): value}`` for those of `wanted`, ``[(table,
        key)]``, the store has: one transaction."""
        keys = {f"{t}:{k}": (t, k) for t, k in wanted}
        return {keys[k]: v["value"] for k, v in self.get_many(list(keys)).items()}


# --- applied as a record is mapped --------------------------------------------------------------

STORE = "rule_tables"
STORE_FILE = "rule_tables.lmdb"

# {(pid, path): (mtime, TableStore)}: one reader per process and file
_stores = {}


def tables_store(configs):
    """The rule tables store `configs` has made, opened on first use in
    this process, or None (`stores.base.opened_store`): no ``rule_tables``
    record is a warning once per process, and no rule changes anything."""
    return opened_store(configs, STORE, STORE_FILE, TableStore, _stores,
                        f"no {STORE} artifact in the configuration: record rules (parenthetical "
                        f"places, ...) are not applied (docs/artifacts.md)")


class RuleSet:
    """The configured rules for source `source`, built (classes imported,
    nothing opened); a rule whose class does not resolve is logged once
    and left out (``lux config check`` says why)."""

    def __init__(self, configs, source):
        self.source = source
        self.rules = []
        for name in sorted(getattr(configs, "rules", None) or {}):
            rec = configs.rules[name]
            if source not in (rec.get("sources") or ()):
                continue
            cls, error = rule_class(rec)
            if cls is None:
                logger.error(f"rule {name}: {error}; not applied")
                continue
            self.rules.append(cls(rec, configs))
        self._by_class = {}

    def __bool__(self):
        return bool(self.rules)

    def for_class(self, cls):
        """The rules for records of class `cls`, in name order."""
        if cls not in self._by_class:
            self._by_class[cls] = [r for r in self.rules if r.applies_to(cls)]
        return self._by_class[cls]


def apply(rules, data, store):
    """Apply `rules` (those for the record's class) to record `data` from
    the tables in `store`: every key they could use read in one
    transaction. Returns ``[(rule name, what it did)]``."""
    wanted = {r.name: [(r.table, k) for k in r.keys(data)] for r in rules}
    keys = [k for ks in wanted.values() for k in ks]
    if not keys:
        return []
    found = store.lookup(keys)
    if not found:
        return []
    done = []
    for rule in rules:
        mine = {k: found[(rule.table, k)] for _, k in wanted[rule.name]
                if (rule.table, k) in found}
        if not mine:
            continue
        what = rule.apply(data, mine)
        if what:
            done.append((rule.name, what))
    return done
