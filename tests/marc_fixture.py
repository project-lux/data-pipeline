"""An ISO 2709 (MARC 21) record for a test, from its fields."""


def marc_record(ident, *fields, status="n", when="20250401101421.0", encoding="utf-8"):
    """The bytes of one record. `fields` are (tag, indicators, "$a...$d...")
    or, for a control field, (tag, value)."""
    texts = [("001", ident), ("005", when)]
    texts += [f if len(f) == 2 else (f[0], f[1] + f[2].replace("$", "\x1f")) for f in fields]
    directory, body = b"", b""
    for tag, text in texts:
        value = text.encode(encoding) + b"\x1e"
        directory += f"{tag}{len(value):04d}{len(body):05d}".encode()
        body += value
    base = 24 + len(directory) + 1
    total = base + len(body) + 1
    return f"{total:05d}{status}z  a22{base:05d}n  4500".encode() + directory + b"\x1e" + body + b"\x1d"
