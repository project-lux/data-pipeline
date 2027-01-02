"""Record rules (docs/artifacts.md, "Record rules").

A rule is a class and a table. The class says what to look for in a
record and how to change it; the table is data, curated (a tab of the
sheet) or generated (an artifact of its own). A rule is a configuration
record, filed into ``cfgs.rules``::

    {"name": "parenthetical_places", "type": "rule",
     "ruleClass": "lux_pipeline.artifacts.rules.places.ParentheticalPlace",
     "table": "parenthetical_places",
     "sources": ["lcnaf", "ils"],
     "classes": ["Place"],
     "mode": "replace"}

``sources`` is required: a rule runs only in the mappers it lists.
``classes`` narrows it to records of those classes (default: the class's
`classes`). ``mode`` is one of the class's `modes`: ``replace``, the
default of most, ``add_if_none``, which changes a property only when the
record has none, or ``append``, which adds to it. A class's own keys are
its `required_keys` and `optional_keys` (``{key: default}``, read with
`option`), checked by ``lux config check`` like an artifact
generator's. ``table`` names
the table the rule reads: the rows the ``rule_tables`` store's members
give under that name (`ArtifactGenerator.table_rows`), compiled into one
LMDB keyed ``<table>:<key>`` (`lux_pipeline.artifacts.stores.rule_tables.RuleTables`).

A rule is applied as a record is mapped, in `Mapper.post_mapping` after
the entity judgments and before the record fixes
(`lux_pipeline.artifacts.stores.rule_tables`): `keys` says which keys of its table
the record could use, the store is read for them in one transaction, and
`apply` changes the record from what was found. A rule's class owns its
table's shape too: `table_row` checks a row and gives it as the store
keeps it, so a bad row is left out when the store is compiled, not met
while mapping.
"""

import logging

from lux_pipeline.process.utils.objects import resolve_object, roots_of

logger = logging.getLogger("lux_pipeline")

# every mode a rule class may take; each class lists its own (`Rule.modes`)
MODES = ("replace", "add_if_none", "append")
DEFAULT_MODE = "replace"


class Rule:
    # the classes it looks at when its record names none (() : every class)
    classes = ()
    # what the table's values are: "uri", made canonical when the store is
    # compiled (a value the configuration cannot make canonical is left
    # out), or "text"; a class with another kind ("uris") has its own
    # `table_row`
    value_kind = "text"
    # the modes it takes, the first its default
    modes = ("replace", "add_if_none")
    # the rule's own keys in its record, beyond every rule's
    required_keys = ()
    optional_keys = {}

    def __init__(self, config, cfgs):
        self.config = config
        self.configs = cfgs
        self.name = config.get("name")
        self.table = config.get("table")
        self.sources = tuple(config.get("sources") or ())
        self.classes = tuple(config.get("classes") or type(self).classes)
        self.mode = config.get("mode") or type(self).modes[0]

    def option(self, key):
        """The record's `key`, else its default in `optional_keys`."""
        value = self.config.get(key)
        return self.optional_keys.get(key) if value is None else value

    def applies_to(self, cls):
        """Whether records of class `cls` are the rule's."""
        return not self.classes or cls in self.classes

    def keys(self, data):
        """The keys of the rule's table the record `data` could use: read in
        one transaction with every other rule's. () when it has nothing to
        look up."""
        return ()

    def apply(self, data, found):
        """Change the record `data` from `found`, ``{key: value}`` for those
        of `keys` the table has. Returns what it did, for the debug log, or
        None when it changed nothing."""
        raise NotImplementedError

    @classmethod
    def table_row(cls, key, value, configs):
        """``(key, value)`` as the store keeps a row of the rule's table, or
        ValueError saying why it is left out. The key is stripped; a
        ``uri`` value is made canonical."""
        if not isinstance(key, str) or not key.strip():
            raise ValueError(f"{key!r} is not a key")
        key = key.strip()
        if cls.value_kind == "uri":
            if not isinstance(value, str) or not value.strip().startswith("http"):
                raise ValueError(f"{value!r} is not a URI")
            canon = configs.canonicalize(value.strip())
            if canon is None:
                raise ValueError(f"{value.strip()} cannot be made canonical")
            return key, canon
        if value is None or value == "":
            raise ValueError("no value")
        return key, value

    @classmethod
    def record_problems(cls, record):
        """What ``lux config check`` should say of the rule's own keys in
        `record`: ``[]``, or problems as `config_checks.RuleCheck`
        gives them."""
        return []


def rule_class(record, roots=()):
    """``(class, error)`` for a rule record's ``ruleClass``: the class, or
    None and why not. `roots`: the extension roots (`roots_of`)."""
    path = record.get("ruleClass")
    if not path:
        return None, "no ruleClass"
    cls, error = resolve_object(path, roots)
    if error:
        return None, error
    if not (isinstance(cls, type) and issubclass(cls, Rule)):
        return None, f"{path} is not a Rule (lux_pipeline.artifacts.rules.base)"
    return cls, None


def table_rules(cfgs):
    """``{table: rule class}`` for the tables the configured rules read:
    how the ``rule_tables`` store checks each table's rows. Two rules
    reading one table should be of one class (``lux config check`` says
    so); the first, by name, is used."""
    out = {}
    for name in sorted(getattr(cfgs, "rules", None) or {}):
        rec = cfgs.rules[name]
        cls, error = rule_class(rec, roots_of(cfgs))
        if cls is None:
            logger.debug(f"rule {name}: {error}")
            continue
        table = rec.get("table")
        if isinstance(table, str) and table:
            out.setdefault(table, cls)
    return out
