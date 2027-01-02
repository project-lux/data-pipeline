import functools
import re
import threading
import time
from datetime import datetime, timedelta

import numpy as np
import requests
from dateparser.date import DateDataParser
from dateutil import parser
from edtf import parse_edtf, struct_time_to_datetime, text_to_edtf
from edtf.parser.parser_classes import PartialUncertainOrApproximate as PUOA
from edtf.parser.parser_classes import UncertainOrApproximate as UOA

from lux_pipeline.log import event, logger

# Note -- MaskedPrecision was removed from edtf, so removing as fuzzy parser

try:
    from pyluach.dates import HebrewDate
except Exception:
    HebrewDate = None

default_dt = datetime.strptime("0001-01-01T00:00:00", "%Y-%m-%dT%H:%M:%S")
dp_settings = {"PREFER_DAY_OF_MONTH": "first", "PREFER_DATES_FROM": "past"}
# Without an explicit list, DateDataParser re-derives which of dateparser's
# 205 locales apply to each string and rebuilds their split regexes -- 14ms
# per call, and the bulk of the reconcile profile. Naming the languages we
# actually expect makes it 0.37ms. Every code here must be one dateparser
# knows: an unsupported one (e.g. "la") raises at construction, not at parse.
dp_languages = ["en", "fr", "de", "nl", "es", "it", "pt", "ru",
                "ja", "zh", "ar", "he", "sv", "da", "pl", "cs", "tr"]
dp_parser = DateDataParser(languages=dp_languages, settings=dp_settings)
bcdate_re = re.compile(r"(.+?)\s+(B\.?C\.?(?:E\.?)?|BCE)", re.IGNORECASE)
np_precisions = ["", "Y", "M", "D", "h", "m", "s"]  # number of -s in the string
max_life_delta = np.datetime64("2122-01-01") - np.datetime64("2000-01-01")
non_four_year_date = re.compile("(-?)([0-9]{2,3})(-[0-9][0-9]-[0-9][0-9]([^0-9].*|$))")
de_bc_abbr = re.compile("(([0-9][0-9]).([0-9][0-9]).)?v([0-9]{2,3})$")
valid_date_re = re.compile(r"([0-2][0-9]{3})(-[0-1][0-9]-[0-3][0-9]([ T][0-2][0-9]:[0-5][0-9]:[0-5][0-9]Z?$|$))")

time_rectype = {
    "Person": ["born", "died", "carried_out", "participated_in"],
    "Group": ["formed_by", "dissolved_by", "carried_out", "participated_in"],
    "HumanMadeObject": ["produced_by", "encountered_by", "destroyed_by"],
    "DigitalObject": ["created_by", "used_for"],
    "Set": ["created_by", "used_for", "members_exemplified_by"],
    "LinguisticObject": ["created_by", "used_for"],
    "VisualItem": ["created_by", "used_for"],
    "Event": ["timespan"],
    "Activity": ["timespan"],
    "Period": ["timespan"],
    "Type": [],
    "Material": [],
    "Language": [],
    "Currency": [],
    "Place": [],
    "MeasurementUnit": [],
}
timestamp_props = ["begin_of_the_begin", "end_of_the_begin", "begin_of_the_end", "end_of_the_end"]


# the AAT term a Linked Art name is classified as when it is the primary one
PRIMARY_NAME = "http://vocab.getty.edu/aat/300404670"


def primary_name(record):
    """A Linked Art record's first primary name (a Name, or a name with no
    type, classified as `PRIMARY_NAME`) whose content is not blank, else
    its ``_label``; stripped, ``""`` for neither."""
    for name in record.get("identified_by") or []:
        if not isinstance(name, dict) or name.get("type") not in (None, "Name"):
            continue
        if any(isinstance(c, dict) and c.get("id") == PRIMARY_NAME
               for c in name.get("classified_as") or []):
            content = name.get("content")
            if isinstance(content, str) and content.strip():
                return content.strip()
    label = record.get("_label")
    return label.strip() if isinstance(label, str) else ""


def get_wikidata_qid(wikipedia_url):
    """
    Given a Wikipedia URL, this function uses Wikidata sitelinks to retrieve the corresponding Wikidata QID.

    Args:
        wikipedia_url (str): The full URL of a Wikipedia page (e.g., "http://en.wikipedia.org/wiki/Addison_Mizner")

    Returns:
        str or None: The Wikidata QID (e.g., "Q466693") if found, otherwise None.
    """
    try:
        title = wikipedia_url.rstrip("/").split("/")[-1]

        endpoint = "https://www.wikidata.org/w/api.php"
        params = {"action": "wbgetentities", "sites": "enwiki", "titles": title, "format": "json"}

        response = requests.get(endpoint, params=params)
        data = response.json()

        entities = data.get("entities", {})
        for qid, entity in entities.items():
            if qid != "-1":  # if page is not found, the key will be "-1"
                return qid
    except Exception as e:
        logger.warning(f"Error getting wikidata ID for {wikipedia_url!r}: {e}")

    return None


def walk_for_timespan(nodes):
    if type(nodes) != list:
        nodes = [nodes]
    for node in nodes:
        if "timespan" in node:
            # found ya
            ts = node["timespan"]
            for tsp in timestamp_props:
                if tsp in ts:
                    dt = ts[tsp]
                    if dt.endswith("Z"):
                        dt = dt[:-1]
                    try:
                        (b, e) = make_datetime(dt)
                    except:
                        if not dt.startswith("9999"):
                            event("dates", f"Failed to make a date from {dt}; stripping",
                                  problem="stripped", value=dt, property=tsp)
                        del ts[tsp]
                        continue
                    if tsp.startswith("begin"):
                        if dt != b:
                            ts[tsp] = b
                    elif tsp.startswith("end"):
                        if dt != e:
                            ts[tsp] = e
        if "part" in node:
            # descend
            walk_for_timespan(node["part"])
        if node["type"] in time_rectype:
            # continue to walk
            for p in time_rectype[node["type"]]:
                if p in node:
                    walk_for_timespan(node[p])


def validate_timespans(rec):
    if not rec["type"] in time_rectype:
        # one per record of the class: an event, counted, not a log line
        event("dates", f"Couldn't find timespan paths for {rec['type']} in mapper_utils",
              problem="no_timespan_paths", rectype=rec["type"])
    else:
        props = time_rectype[rec["type"]]
        for p in props:
            if p in rec:
                walk_for_timespan(rec[p])


def get_year_from_timespan(event):
    try:
        ts = event["timespan"]["begin_of_the_begin"]
        if ts.startswith("-"):
            dt = ts.split("T")[0].split("-")[1]
            if dt.startswith("0"):
                dt = "-" + dt[1:]
            else:
                dt = "-" + dt
        else:
            dt = ts.split("T")[0].split("-")[0]
    except:
        dt = None
    return dt


def test_birth_death(person):
    if type(person) == dict:
        # JSON serialization
        if "born" in person and "timespan" in person["born"]:
            bts = person["born"]["timespan"]
            botb = bts.get("begin_of_the_begin")
            if not botb:
                return True
        else:
            return True

        if "died" in person and "timespan" in person["died"]:
            dts = person["died"]["timespan"]
            dote = dts.get("end_of_the_end")
            if not dote:
                return True
        else:
            return True
        # if delta birth, death > 122 years, then fail
        # use np to deal with BC dates
    else:
        # it's a crom instance being built by a mapper
        if (
            hasattr(person, "born")
            and hasattr(person.born, "timespan")
            and hasattr(person.born.timespan, "begin_of_the_begin")
        ):
            botb = person.born.timespan.begin_of_the_begin
        else:
            return True
        if (
            hasattr(person, "died")
            and hasattr(person.died, "timespan")
            and hasattr(person.died.timespan, "end_of_the_end")
        ):
            dote = person.died.timespan.end_of_the_end
        else:
            return True

    try:
        start = np.datetime64(botb)
        end = np.datetime64(dote)
    except:
        return True
    if end - start > max_life_delta:
        # Can't live longer than 122 years
        return False
    elif end < start:
        # Can't die before being born
        return False
    else:
        return True


def convert_hebrew_date(dt):
    if HebrewDate is not None and int(dt[:4]) > 4500:
        # most likely hebrew calendar ; 4500 = 740 CE
        if "T" in dt:
            ymd = dt.split("T")[0]
        else:
            ymd = dt
        y, m, d = ymd.split("-", 3)
        h = HebrewDate(int(y), int(m), int(d))
        g = h.to_greg()
        dt = g.to_pydate().isoformat() + "T00:00:00"
    return dt


def process_np_datetime(dt, value):
    is_bc = dt.astype("<M8[s]").astype(np.int64) < -62135596800
    start = dt.astype("<M8[s]").astype(str)
    if ":" in value or "T" in value:
        mod = value.count(":") + 1
    else:
        mod = 0
    if value in ["Y", "M", "D", "h", "m", "s"]:
        prec = value
    elif is_bc:
        prec = np_precisions[value.count("-") + mod]
    else:
        prec = np_precisions[value.count("-") + mod + 1]

    delta = np.timedelta64(1, prec)
    enddt = dt + delta
    enddt = enddt - np.timedelta64(1, "s")
    end = enddt.astype("<M8[s]").astype(str)
    # ensure we have 4+ digit year
    if is_bc:
        if start[1:].find("-") == 3:
            start = "-0" + start[1:]
        if end[1:].find("-") == 3:
            end = "-0" + end[1:]
    return (start, end)


def make_datetime(value, precision=""):
    """``(begin, end)`` ISO strings for a date or datetime string `value`
    (with a Wikidata `precision`), or None. A value no parser reads is an
    event (`log.event`, ``dates``) on every call, though the answer is cached:
    each record with it is named."""
    result, problems = _make_datetime_cached(value, precision)
    for problem, message, fields in problems:
        event("dates", message, problem=problem, **dict(fields))
    return result


# the problems found while working out the value in hand (`_date_problem`)
_problems = threading.local()


def _date_problem(problem, message, **fields):
    """A problem with the date being parsed, reported by `make_datetime`."""
    found = getattr(_problems, "found", None)
    if found is not None:
        found.append((problem, message, tuple(sorted(fields.items()))))


@functools.lru_cache(maxsize=200000)
def _make_datetime_cached(value, precision):
    """`_make_datetime` with its problems: ``(result, ((problem, message,
    fields), ...))``, cached together."""
    outer = getattr(_problems, "found", None)
    _problems.found = []
    try:
        result = _make_datetime(value, precision)
        return result, tuple(_problems.found)
    finally:
        _problems.found = outer


def _make_datetime(value, precision=""):
    # Memoised: date strings repeat heavily across records, and the fallback
    # path through dateparser/edtf costs milliseconds per call. Safe to cache
    # -- every return is None or a tuple of strings, so nothing shared here
    # can be mutated by a caller.

    # given a date / datetime string
    # and maybe a precision from wikidata
    # return (begin, end) range

    # Remove parenthetical prefixes like (naf), (iso8601)
    value = re.sub(r"^\([^)]*\)\s*", "", value)

    # Fix special characters and artifacts
    value = value.replace("edtf", "")
    value = value.replace("=", "-")

    # Add hyphens to 8-digit date strings (6-digit: below)
    if re.fullmatch(r"\d{8}", value):
        value = f"{value[:4]}-{value[4:6]}-{value[6:]}"

    initialValue = value
    # allow 0000-01-01
    if not value or value.startswith("9999") or value == "0000" or "jh" in value.lower():
        return None
    if len(value) > 34:
        # VERY unlikely to be a parsable date
        # max: "19th September, 2002 AD 10:00:00"
        return None

    is_bce_date = False
    value = value.strip()
    if value.startswith("- "):
        value = "-" + value[1:].strip()

    # 12-01-01T00:00:00 should be 0012-01-01 not 2012-01-01 or 2001-12-01
    # but 20-07-1976 shouldn't be 0020-07-1976

    if value.startswith("0000-12-31") or value.startswith("0000-01-01"):
        value = f"0001{value[4:]}"

    m = non_four_year_date.match(value)
    if m:
        (bc, year, rest, ignore) = m.groups()
        yy = year.rjust(4, "0")
        value = f"{bc}{yy}{rest}"

    # 1580-09-00T00:00:00
    if "-00T00:00:00" in value:
        value = value.split("T")[0]

    # strip +0000002026-01-01 down to just 4 digit year
    if value.startswith("+0") and value.find('-') > 4:
        fdash = value.find('-')
        value = value[fdash-4:]

    # 13.07.v100 ; 20.07.v356  (v = BC) --> -0100-07-13
    m = de_bc_abbr.match(value)
    if m:
        ignore, dd, mm, yy = m.groups()
        if dd and mm:
            value = f"-{yy}-{mm}-{dd}"
        else:
            value = f"-{yy.rjust(4, '0')}"

    # 197208 --> 1972-08
    if len(value) == 6 and value.isnumeric():
        value = f"{value[:4]}-{value[4:]}"

    # len check: the rewrites above can leave a one-character value, and
    # value[1] on it is an IndexError out of make_datetime -- the caller
    # loses the whole record over a date of "-"
    if len(value) > 1 and value[0] == "-" and value[1].isnumeric():
        # -1
        try:
            dt = np.datetime64(value)
            # We can return straight away!
        except:
            # not well formed ISO
            # Could still be EDTF
            is_bce_date = True
            value = value[1:]
            dt = None
        if dt is not None:
            if not precision:
                return process_np_datetime(dt, value)
            else:
                return process_np_datetime(dt, precision)
    elif "bc" in value.lower() or "b.c" in value.lower():
        # 1000 BC or 1000 BCE
        m = bcdate_re.match(value)
        if m:
            is_bce_date = True
            value = m.group(1)
            # likely just a year, so try and reparse with -

            try:
                dt = np.datetime64("-" + value)
            except:
                # worth a try
                dt = None
            if dt is not None:
                if not precision:
                    return process_np_datetime(dt, "-" + value)
                else:
                    return process_np_datetime(dt, precision)
        # else: implausible but it might be a valid date in another locale
        # so just pass it through
    elif valid_date_re.match(value):
        try:
            dt = np.datetime64(value)
        except:
            # I guess not
            dt = None
        if dt is not None:
            if not precision:
                return process_np_datetime(dt, value)
            else:
                return process_np_datetime(dt, precision)

    # dateutils treats year with leading 0s as current century :(
    # e.g.parser.parse("0052") --> datetime.datetime(2052, 12, 18, 0, 0)
    if len(value) == 4 and value.startswith("00"):
        value = f"{value}-01-01"
        # force the precision to year
        precision = "Y"

    # First try dateutil's parser
    end = None
    try:
        begin = parser.parse(value, default=default_dt)
    except:
        # Nope, try the edtf parser
        # Fix: 2020?
        ed_value = value
        if len(ed_value) == 5 and ed_value[4] == "?":
            ed_value = ed_value[:4] + "~"
        # Fix: 19XX or 17??
        if "?" in ed_value or "u" in ed_value or "x" in ed_value:
            ed_value = ed_value.replace("u", "X")
            ed_value = ed_value.replace("x", "X")
            ed_value = ed_value.replace("?", "X")
            ed_value = ed_value.replace(".XX.XX", "-XX-XX")
            # Handle date ranges, take first date
            ed_value = re.split(r"[,/]| or ", ed_value)[0].strip()
            if ed_value.startswith("XX.XX.") or ed_value.startswith("XX-XX-") or ed_value.startswith("XX XX "):
                ed_value = ed_value[6:]

        ed_value = ed_value.replace("-00", "-XX")
        ed_value = "-" + ed_value if is_bce_date else ed_value

        try:
            # Could be actual EDTF but not parsable by dateutils
            dt = parse_edtf(ed_value)
        except:
            # Not straight edtf, but there's a converter...
            ed_value = text_to_edtf(ed_value)
            if ed_value:
                try:
                    dt = parse_edtf(ed_value)
                except:
                    # Couldn't parse with EDTF
                    dt = None
            else:
                dt = None

        if dt is not None:
            # Yes to EDTF
            if type(dt) in [UOA, PUOA]:
                begin = dt.lower_fuzzy()
                end = dt.upper_fuzzy()
            else:
                try:
                    begin = dt.lower_strict()
                    end = dt.upper_strict()
                except Exception as e:
                    _date_problem("edtf", f"EDTF couldn't process {ed_value}; ignoring: {e}",
                                  value=initialValue, edtf=str(ed_value), error=str(e))
                    return None
            # EDTF hands back +/-inf, a float, for an open-ended interval
            # ("1980/..", "../1980", an unknown section) rather than a
            # struct_time. There is no concrete instant to return for one, and
            # reading .tm_year off a float raised straight out of
            # make_datetime -- which cost the caller its ENTIRE record, not
            # just this date. Treat it like the garbage check below.
            if not hasattr(begin, "tm_year") or not hasattr(end, "tm_year"):
                return None
            if end.tm_year == 9999 or begin.tm_year == 0:
                # garbage
                return None
            try:
                start = struct_time_to_datetime(begin).isoformat()
                end = struct_time_to_datetime(end).isoformat()
            except:
                # BCE dates
                start = time.strftime("%Y-%m-%dT%H:%M:%SZ", begin)
                end = time.strftime("%Y-%m-%dT%H:%M:%SZ", end)
            if is_bce_date and start[1:].find("-") == 3:
                start = "-0" + start[1:]
            # EDTF's upper bound is the last DAY of the range at 00:00:00
            # (1899 -> 1899-12-31T00:00:00), not the first instant after it;
            # the end is that day's last second. Taking 1s off it alone gave
            # the day before (1899-12-30T23:59:59).
            try:
                enddt = np.datetime64(end)
                enddt = enddt + np.timedelta64(1, "D") - np.timedelta64(1, "s")
                end = enddt.astype("<M8[s]").astype(str)
            except:
                # out of range date, e.g. feb 29 on a non leap year
                return None
            if is_bce_date and end[1:].find("-") == 3:
                end = "-0" + end[1:]
            else:
                # might be hebrew
                start = convert_hebrew_date(start)
                end = convert_hebrew_date(end)
            return (start, end)
        else:
            # No to EDTF, last resort try DateDataParser
            try:
                dt3 = dp_parser.get_date_data(value)
                if not dt3 or not dt3.date_obj:
                    dt3 = dp_parser.get_date_data(initialValue)
                # date_obj is checked here as well as above: the retry on
                # initialValue can also come back without one, and
                # `None + timedelta` was ~150 log lines per worker per phase
                # ("unsupported operand type(s) for +: 'NoneType' and
                # 'datetime.timedelta'"). Same outcome as the else below --
                # unparsable -- just without the exception.
                if dt3 and dt3.date_obj and dt3.period == "day" and dt3.locale != "en":
                    begin = dt3.date_obj
                    end = begin + timedelta(days=1)
                elif dt3:
                    _date_problem("rejected", f"dateparser found: {dt3} from {value} ?",
                                  value=initialValue, found=str(dt3))
                    return None
                else:
                    _date_problem("unparseable", f"Failed to parse date: {initialValue} --> {value}",
                                  value=initialValue, cleaned=value)
                    return None
            except Exception as e:
                _date_problem("unparseable",
                              f"Failed to parse date with dateparser: {initialValue} --> {value}: {e}",
                              value=initialValue, cleaned=value, error=str(e))
                return None

    if not precision:
        # Now we will have begin.
        # dateparser raises on some malformed input -- a timezone offset
        # outside +/-24h is the one seen in the wild ("offset must be a
        # timedelta strictly between..."). Only the PRECISION is at stake
        # here; `begin` is already parsed, and the branch below derives the
        # precision from it. Losing the whole record over this was a bad
        # trade, and the sibling call in the EDTF fallback above is already
        # wrapped.
        try:
            prec_dt = dp_parser.get_date_data(value)
        except Exception as e:
            _date_problem("precision", f"dateparser couldn't judge precision of {initialValue}: {e}",
                          value=initialValue, error=str(e))
            prec_dt = None
        if prec_dt is not None and prec_dt.date_obj:
            prec = prec_dt.period[0].upper()
            if prec == "D":
                # check for HH:MM:SS
                do = prec_dt.date_obj
                if do.second > 0:
                    prec = "s"
                elif do.minute > 0:
                    prec = "m"
                elif do.hour > 0:
                    prec = "h"
        else:
            if begin.second > 0:
                prec = "s"
            elif begin.minute > 0:
                prec = "m"
            elif begin.hour > 0:
                prec = "h"
            elif begin.day != 1:
                prec = "D"
            elif begin.month != 1:
                prec = "M"
            else:
                prec = "Y"
    else:
        prec = precision

    l = {"D": 10, "M": 7, "Y": 4, "h": 13, "m": 16, "s": 19}[prec]

    # dateutil will build a datetime from an offset it cannot then format --
    # "+25:00" parses, and isoformat() raises "offset must be a timedelta
    # strictly between -timedelta(hours=24) and timedelta(hours=24)", which
    # cost the caller its whole record. Nothing is lost by dropping it: l is
    # at most 19 ("YYYY-MM-DDTHH:MM:SS"), so the offset is truncated off the
    # output either way.
    if getattr(begin, "tzinfo", None) is not None:
        begin = begin.replace(tzinfo=None)

    if is_bce_date:
        dt = np.datetime64("-" + begin.isoformat()[:l])
        return process_np_datetime(dt, prec)
    else:
        if begin.year > 4500:
            dtstr = convert_hebrew_date(begin.isoformat())
        else:
            dtstr = begin.isoformat()[:l]
        dt = np.datetime64(dtstr)
        return process_np_datetime(dt, prec)
