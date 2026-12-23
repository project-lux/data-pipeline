"""MARC 21 records in their exchange format (ISO 2709): what a library
sends as a ``.mrc`` or ``.dat`` file. UTF-8 only (leader position 9 ``a``).

``for raw in marc.records(fh): record = marc.MarcRecord(raw)``: a file is cut
into records without parsing them, so a slice parses only its own."""

LEADER = 24
DIRECTORY_ENTRY = 12
SUBFIELD = "\x1f"


def records(fh):
    """The bytes of each record of a binary file. ValueError where the
    file is not records, or stops inside one."""
    while True:
        length = fh.read(5)
        # some files end with a line break or a DOS end of file
        if not length.strip(b"\r\n\x1a"):
            return
        if not length.isdigit() or int(length) <= LEADER:
            raise ValueError(f"not a MARC record: it starts {length!r}")
        rest = fh.read(int(length) - 5)
        if len(rest) != int(length) - 5:
            raise ValueError("the file ends inside a MARC record")
        yield length + rest


class MarcField:
    """A data field: its tag, its two indicators and its subfields, a list
    of (code, value) in order."""

    def __init__(self, tag, text):
        self.tag = tag
        self.indicators = text[:2]
        self.subfields = [(s[0], s[1:].strip()) for s in text[2:].split(SUBFIELD) if s]

    def all(self, codes):
        """The values of the subfields with one of `codes`, in order."""
        return [value for code, value in self.subfields if code in codes and value]

    def first(self, code):
        """The first value of one subfield, "" when there is none."""
        return next(iter(self.all(code)), "")


class MarcRecord:
    def __init__(self, raw):
        self.leader = raw[:LEADER].decode("ascii")
        base = int(raw[12:17])
        self.control = {}      # tag -> value, for the fields 001 to 009
        self.fields = []       # MarcField, in order
        directory = raw[LEADER:base - 1]
        for at in range(0, len(directory), DIRECTORY_ENTRY):
            entry = directory[at:at + DIRECTORY_ENTRY]
            tag = entry[:3].decode("ascii")
            start = base + int(entry[7:12])
            # less the field terminator
            text = raw[start:start + int(entry[3:7]) - 1].decode("utf-8")
            if tag < "010":
                self.control[tag] = text.strip()
            else:
                self.fields.append(MarcField(tag, text))

    @property
    def status(self):
        """``n`` new, ``c`` corrected, ``d`` deleted."""
        return self.leader[5]

    def all(self, *tags):
        """The fields with one of `tags`, in order."""
        return [f for f in self.fields if f.tag in tags]
