"""MARC 21 records in their exchange format (ISO 2709): what a library
sends as a ``.mrc`` or ``.dat`` file. The loader's ``marc`` container
(lux_pipeline/process/base/loader.py) reads one with `records`, and makes
each a `MarcRecord`.

UTF-8 only: a file in the older MARC-8 has to be converted first (``yaz-marcdump
-f marc8 -t utf8 -o marc -l 9=97``)."""

import re
from functools import cached_property

LEADER = 24
DIRECTORY_ENTRY = 12
SUBFIELD = "\x1f"
BETWEEN = b"\r\n\x1a\x00 "
# record length, status and kind, "22" (indicators and codes are one
# character), base address, "45" (how the directory is written)
LEADER_LOOKS = re.compile(rb"[0-9]{5}[ -~]{5}22[0-9]{5}[ -~]{3}45")


def is_marc(head):
    """Whether the first bytes of a file are a MARC record's leader."""
    return LEADER_LOOKS.match(head.lstrip(BETWEEN)) is not None


def records(fh):
    """The bytes of each record of a binary file, unparsed. ValueError
    where the file is not records, or stops inside one."""
    while True:
        length = fh.read(5)
        # some files have line breaks between the records, or a DOS end of file
        while length and length[:1] in BETWEEN:
            length = length.lstrip(BETWEEN)
            length += fh.read(5 - len(length))
        if not length:
            return
        if not length.isdigit() or int(length) <= LEADER:
            raise ValueError(f"not a MARC record: it starts {length!r}")
        rest = fh.read(int(length) - 5)
        if len(rest) != int(length) - 5:
            raise ValueError("the file ends inside a MARC record")
        yield length + rest


class MarcField:
    """A data field: its tag, its two indicators and its subfields, a list
    of (code, value) in order, as they are written."""

    def __init__(self, tag, text):
        self.tag = tag
        self.indicators = text[:2]
        self.subfields = [(s[0], s[1:]) for s in text[2:].split(SUBFIELD) if s]

    def all(self, codes):
        """The values of the subfields with one of `codes`, in order,
        without the spaces around them; an empty one is left out."""
        return [value.strip() for code, value in self.subfields if code in codes and value.strip()]

    def first(self, code):
        """The first value of one subfield, "" when there is none."""
        return next(iter(self.all(code)), "")

    def json(self):
        return {self.tag: {"ind1": self.indicators[:1], "ind2": self.indicators[1:],
                           "subfields": [{code: value} for code, value in self.subfields]}}


class MarcRecord:
    """One record. It is parsed when something in it is asked for, so the
    workers that share a file each parse only their own records."""

    def __init__(self, raw):
        self.raw = raw
        self.leader = raw[:LEADER].decode("ascii")

    @cached_property
    def _parsed(self):
        base = int(self.raw[12:17])
        control, fields = [], []
        directory = self.raw[LEADER:base - 1]
        for at in range(0, len(directory), DIRECTORY_ENTRY):
            entry = directory[at:at + DIRECTORY_ENTRY]
            tag = entry[:3].decode("ascii")
            start = base + int(entry[7:12])
            # less the field terminator
            value = self.raw[start:start + int(entry[3:7]) - 1]
            try:
                text = value.decode("utf-8")
            except UnicodeDecodeError as e:
                known = f" {control[0][1].strip()}" if control else ""
                raise ValueError(f"MARC record{known}: field {tag} is not UTF-8 (a MARC-8 file "
                                 f"has to be converted first)") from e
            if tag < "010":
                control.append((tag, text))
            else:
                fields.append(MarcField(tag, text))
        return control, fields

    @property
    def control(self):
        """The control fields, 001 to 009: a list of (tag, value) as they
        are written (the positions in an 008 count)."""
        return self._parsed[0]

    @property
    def fields(self):
        """The data fields, a `MarcField` each, in order."""
        return self._parsed[1]

    @property
    def status(self):
        """``n`` new, ``c`` corrected, ``d`` deleted."""
        return self.leader[5]

    @property
    def identifier(self):
        """The 001, the number of the library whose record it is."""
        return self.value("001")

    def value(self, tag):
        """A control field's value without the spaces around it, "" when
        there is none."""
        return next((text.strip() for t, text in self.control if t == tag), "")

    def all(self, *tags):
        """The data fields with one of `tags`, in order."""
        return [f for f in self.fields if f.tag in tags]

    def json(self):
        """The record as MARC-in-JSON, the usual JSON of MARC (pymarc's,
        ruby-marc's): ``{"leader", "fields": [{"001": ...}, {"245": {"ind1",
        "ind2", "subfields": [{"a": ...}]}}]}``."""
        return {"leader": self.leader,
                "fields": [{tag: text} for tag, text in self.control]
                + [f.json() for f in self.fields]}
