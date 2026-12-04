"""What span of time a period's name says, so differently written names of
one period meet (the `periods_by_name` artifact, `artifacts/periods.py`).

`span_key(name)` reads a name into ``(label, qualifier, start, end)``:

* ``label``: the words before (or after) the dates, ``"victoria"``,
  ``"civil war"``; ``""`` for a bare date
* ``qualifier``: ``"ca"`` for an approximate date (ca., c., circa,
  approximately, about, ``?``), ``early`` / ``mid`` / ``late`` for a third
  of a century, ``day YYYY MM DD`` for one day; else ``""``
* ``start``, ``end``: years, BC negative; None for an open end

These name the same span:

* ``1800-1899``, ``1800-1900``, ``1801-1900``, ``1800-99``, ``1800 to 1900``,
  ``19th century``, ``19th cent``, ``19thcentury``, ``Nineteenth century``,
  ``19e siecle``, ``XIXe siecle``, ``Siglo XIX``, ``18--``, ``1800s``: a range
  between two round hundreds (or ``01`` to ``00``) is the centuries, and
  between two round tens the decades (``1840-1850``, ``184-``, ``1840s``)
* ``17th-18th centuries``, ``17th and 18th centuries``, ``17th to 18th
  century`` (``and`` only for adjacent centuries)
* ``333 B.C.-634 A.D.``, ``B.C. 510-30``, ``510-30 B.C.``
* ``To 1863`` (no start), ``1863-`` (no end)
* case, accents, ``[...]`` (MARC's "supplied"), trailing punctuation, and
  where the label is: ``Victoria, 1837-1901``, ``Victoria 1837-1901.``,
  ``1837-1901 (Victoria)``; ``Revolution of 1911-1912`` = ``Revolution,
  1911-12``

A name it cannot read (``Silurian``, ``13th centiry``, a range written
backwards) gives None; `name_key` then falls back to the name itself,
cleaned, so two such names meet only when they are written alike.
"""

import re
import unicodedata

ORDINAL_WORDS = {
    "first": 1, "second": 2, "third": 3, "fourth": 4, "fifth": 5, "sixth": 6,
    "seventh": 7, "eighth": 8, "ninth": 9, "tenth": 10, "eleventh": 11,
    "twelfth": 12, "thirteenth": 13, "fourteenth": 14, "fifteenth": 15,
    "sixteenth": 16, "seventeenth": 17, "eighteenth": 18, "nineteenth": 19,
    "twentieth": 20, "twenty-first": 21, "twenty first": 21,
}
ROMAN = {"i": 1, "v": 5, "x": 10, "l": 50, "c": 100}

ORD = r"(\d{1,2})(?:st|nd|rd|th|d|e|eme|er|\.)?"
CENT = r"(?:century|centuries|cent|c|siecle|siecles|jahrhundert|jh)\.?"
PART = r"(?:(early|mid|middle|late)[\s-]+)?"
BC = r"(?:b\.?\s?c\.?(?:e\.?)?|v\.?\s?chr\.?|av\.?\s?j\.?-?c\.?)"
AD = r"(?:a\.?\s?d\.?|c\.?\s?e\.?|n\.?\s?chr\.?)"
ERA = "(" + BC + "|" + AD + ")"
APPROX_WORDS = r"(^|[\s,(])(?:ca|circa|approximately|approx|about)\b\.?\s*"
APPROX_C = r"(^|[\s,(])c\.\s*(?=\d)"     # "c. 1870", never the c of "b.c."


def roman(s):
    total, prev = 0, 0
    for ch in reversed(s):
        v = ROMAN[ch]
        total = total - v if v < prev else total + v
        prev = max(prev, v)
    return total


def strip_accents(s):
    return "".join(c for c in unicodedata.normalize("NFKD", s) if not unicodedata.combining(c))


def clean(name):
    """``(text, approximate)``: `name` lower-cased, accents, brackets and
    trailing punctuation gone, an approximate marker taken out and said."""
    s = strip_accents(name.replace("\xa0", " ")).lower()
    s = re.sub(r"\s+", " ", s).strip()
    approx = "?" in s
    s = s.replace("[", "").replace("]", "").replace("?", "")
    if re.search(APPROX_WORDS, s) or re.search(APPROX_C, s):
        approx = True
        s = re.sub(APPROX_WORDS, r"\1", s)
        s = re.sub(APPROX_C, r"\1", s)
    s = re.sub(r"\s+", " ", s).rstrip(" .,;:")
    return s.strip(), approx


def century_span(n, part=""):
    start, end = 100 * (n - 1), 100 * n - 1
    if part == "early":
        return start, start + 32
    if part == "mid":
        return start + 33, start + 66
    if part == "late":
        return start + 67, end
    return start, end


def round_range(a, b):
    """1800-1900 and 1801-1900 -> 1800..1899; 1840-1850 -> 1840..1849."""
    if b <= a:
        return a, b
    for unit in (100, 10):
        if a % unit == 0 and b % unit == 0:
            return a, b - 1
        if unit == 100 and a % unit == 1 and b % unit == 0:
            return a - 1, b - 1
    return a, b


def expand_end(a, b_text):
    """1822-28 -> 1828; 1800-99 -> 1899; None when the end is shorter some
    other way (1830-196: cut off)."""
    if len(b_text) >= len(str(a)):
        return int(b_text)
    if len(str(a)) == 4 and len(b_text) in (1, 2):
        b = int(str(a)[:4 - len(b_text)] + b_text)
        return b if b >= a else None
    return None


def _part(word):
    return {"middle": "mid"}.get(word, word or "")


def date_span(s):
    """A bare date expression (already `clean`) -> ``(qualifier, start,
    end)`` or None."""
    s = s.strip(" ,.")
    m = re.fullmatch(PART + ORD + r"\s*" + CENT, s)
    if m:
        n = int(m.group(2))
        return (_part(m.group(1)),) + century_span(n, _part(m.group(1))) if 1 <= n <= 21 else None
    m = re.fullmatch(PART + r"([a-z -]+?)\s+century", s)
    if m and m.group(2) in ORDINAL_WORDS:
        return (_part(m.group(1)),) + century_span(ORDINAL_WORDS[m.group(2)], _part(m.group(1)))
    m = re.fullmatch(r"([ivxlc]+)e?\s+(?:siecle|s\.)", s) or re.fullmatch(r"siglo\s+([ivxlc]+)", s)
    if m:
        return ("",) + century_span(roman(m.group(1)))
    m = re.fullmatch(ORD + r"\s*(?:-|and|to|&|or)\s*" + ORD + r"\s*" + CENT, s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        if 1 <= a < b <= 21 and (b == a + 1 or "and" not in s):
            return ("", century_span(a)[0], century_span(b)[1])
        return None
    m = re.fullmatch(r"(\d{2})--", s)
    if m:
        return ("",) + century_span(int(m.group(1)) + 1)
    m = re.fullmatch(r"(\d{3})-", s)
    if m:
        return ("", int(m.group(1)) * 10, int(m.group(1)) * 10 + 9)
    m = re.fullmatch(r"(\d{3,4})'?s", s)
    if m:
        y = int(m.group(1))
        if len(m.group(1)) == 4 and y % 100 == 0:
            return ("", y, y + 99)      # 1800s: the century
        return ("", y, y + 9) if y % 10 == 0 else None
    m = re.fullmatch(r"(\d{1,4})", s)
    if m:
        return ("", int(s), int(s))
    m = re.fullmatch(r"(\d{4}) (\d{2}) (\d{2})", s)
    if m:  # one day: kept apart from its year
        return ("day " + s, int(m.group(1)), int(m.group(1)))
    m = re.fullmatch(r"(?:to|until|before|bis|hasta|jusqu'a)\s*(.+)", s)
    if m:
        d = date_span(m.group(1))
        return ("", None, d[2]) if d and d[0] == "" and d[1] is not None and d[1] == d[2] else None
    m = re.fullmatch(r"(\d{1,4})\s*-", s)
    if m:
        return ("", int(m.group(1)), None)
    m = re.fullmatch(r"(\d{1,4})\s*(?:-|to|until|bis)\s*(\d{1,4})", s)
    if m:
        a = int(m.group(1))
        b = expand_end(a, m.group(2))
        return ("",) + round_range(a, b) if b is not None and b >= a else None
    # BC / AD: "333 b.c.-634 a.d.", "510-30 b.c."
    m = re.fullmatch(r"(\d{1,4})\s*" + ERA + r"?\s*-\s*(\d{1,4})\s*" + ERA + "?", s)
    if m:
        a, ea, b, eb = int(m.group(1)), m.group(2), int(m.group(3)), m.group(4)
        if not (ea or eb):
            return None
        a_bc = bool(ea and re.fullmatch(BC, ea)) or bool(eb and re.fullmatch(BC, eb) and not ea and a > b)
        b_bc = bool(eb and re.fullmatch(BC, eb))
        sa, sb = (-a if a_bc else a), (-b if b_bc else b)
        return ("", sa, sb) if sa <= sb else None
    # "b.c. 510-30"
    m = re.fullmatch(BC + r"\s*(\d{1,4})\s*-\s*(\d{1,4})", s)
    if m:
        a, b = int(m.group(1)), int(m.group(2))
        return ("", -a, -b) if a > b else None
    m = re.fullmatch(r"(\d{1,4})\s*" + ERA, s)
    if m:
        y = int(m.group(1))
        return ("", -y, -y) if re.fullmatch(BC, m.group(2)) else ("", y, y)
    m = re.fullmatch(ERA + r"\s*(\d{1,4})", s)
    if m:
        y = int(m.group(2))
        return ("", -y, -y) if re.fullmatch(BC, m.group(1)) else ("", y, y)
    return None


def _qualifier(approx, part):
    return " ".join(x for x in ("ca" if approx else "", part) if x)


def span_key(name):
    """`name` read as ``(label, qualifier, start, end)`` (module
    docstring), or None."""
    if not isinstance(name, str):
        return None
    s, approx = clean(name)
    d = date_span(s)
    if d:
        return ("", _qualifier(approx, d[0]), d[1], d[2])
    # label, dates / label dates / label of dates
    m = re.fullmatch(r"([a-z].*?[a-z)])\s*(?:,|\bof\b|\s)\s*((?:b\.?\s?c\.?|a\.?\s?d\.?)?[^a-z]*\d.*)", s)
    found = None
    if m and not re.search(r"\b(and|to|or|\d+(st|nd|rd|th))$", m.group(1)):
        found = m.group(1), m.group(2)
    else:
        # dates first: "1763-1867 (regime anglais)", "1517-1917, ottoman period"
        m = re.fullmatch(r"([^a-z]*\d[^a-z(,]*?)\s*(?:\((.+)\)|,\s*(.+))", s)
        if m:
            found = (m.group(2) or m.group(3)).strip(" .,"), m.group(1)
    if not found:
        return None
    label = re.sub(r"\bworks (?:pub|publ|published)\b", "works published", found[0])
    label = re.sub(r"\s+", " ", re.sub(r"[^\w ]", " ", label)).strip()
    rest, approx2 = clean(found[1])
    d = date_span(rest)
    if d and label:
        return (label, _qualifier(approx or approx2, d[0]), d[1], d[2])
    return None


def name_key(name):
    """The key two names of one period share: `span_key`, else the name
    cleaned (``("=", text)``), else None for no name."""
    key = span_key(name)
    if key:
        return key
    if not isinstance(name, str):
        return None
    text = re.sub(r"\s+", " ", re.sub(r"[^\w ]", " ", clean(name)[0])).strip()
    return ("=", text) if text else None


def show(key):
    """A key as text: ``victoria | 1837..1901``, ``ca | 510 BC..30 BC``."""
    if key is None:
        return ""
    if key[0] == "=":
        return key[1]
    label, q, a, b = key

    def year(v):
        return "" if v is None else (f"{-v} BC" if v < 0 else str(v))

    return " | ".join(x for x in (label, q, f"{year(a)}..{year(b)}") if x)
