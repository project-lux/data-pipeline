"""Record rules applied as a record is mapped (docs/artifacts.md, "Record
rules").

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

import logging

from lux_pipeline.artifacts.stores import TableStore, opened_store
from lux_pipeline.artifacts.rules.base import rule_class

logger = logging.getLogger("lux_pipeline")

STORE = "rule_tables"
STORE_FILE = "rule_tables.lmdb"

# {(pid, path): (mtime, TableStore)}: one reader per process and file
_stores = {}


def tables_store(configs):
    """The rule tables store `configs` has made, opened on first use in
    this process, or None (`stores.opened_store`): no ``rule_tables``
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
