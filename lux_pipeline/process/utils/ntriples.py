"""Values from records made safe to write as N-Triples: `clean_iri`,
`clean_datetime`, `literal`. Used by everything that writes them: the
QLever mapper, the reference graph (`RecordGraph`) and an update's SPARQL.
"""

import re

# Every IRI and typed literal taken from a record is checked before it is
# written. A bad one used to go straight into the .nt file. A `"` or `\` in
# an IRI fails the qlever index build. A `"` in a literal is worse: the serial
# parser logs "Parsing of line has Failed", exits 0, and silently drops every
# triple after that line. tests/test_qlever_mapper_ntriples.py has the cases.
#
# An http(s) IRI needs a host, so `https:/` is rejected; any other IRI needs
# at least a scheme. The fast path is one fullmatch, because nearly every IRI
# is fine.
_IRI_CHAR = r'[^\x00-\x20<>"{}|^`\\]'
VALID_IRI = re.compile(
    rf"(?i:https?)://[^/?#\x00-\x20<>\"{{}}|^`\\]{_IRI_CHAR}*"
    rf"|(?!(?i:https?):)[A-Za-z][A-Za-z0-9+.\-]*:{_IRI_CHAR}+")
# Line breaks inside a source IRI are wrapping, so delete them; the other
# characters N-Triples forbids get percent-encoded (as sanitize_uri used to
# do for spaces and braces).
IRI_ESCAPE_TABLE = str.maketrans(
    {**{chr(c): f"%{c:02X}" for c in range(0x21)},
     **{c: f"%{ord(c):02X}" for c in '<>"{}|^`\\'},
     "\n": None, "\r": None, "\t": None})

VALID_DATETIME = re.compile(
    r"-?(?:[1-9]\d{4,}|\d{4})-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:\d\d)?")


def clean_iri(value):
    """The value as a writable IRI (percent-encoding where it can), or None
    if it can't be made into one."""
    if type(value) is not str:
        return None
    if VALID_IRI.fullmatch(value):
        return value
    value = value.strip().translate(IRI_ESCAPE_TABLE)
    if VALID_IRI.fullmatch(value):
        return value
    return None


def clean_datetime(value):
    """The value if it is a valid xsd:dateTime, else None."""
    if type(value) is not str:
        return None
    value = value.strip()
    if VALID_DATETIME.fullmatch(value):
        return value
    return None


_LITERAL_ESCAPES = str.maketrans({"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r"})


def literal(value):
    """`value` as an N-Triples plain literal, escaped."""
    return '"' + str(value).translate(_LITERAL_ESCAPES) + '"'
