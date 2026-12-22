#!/usr/bin/env python
"""Fetch NDL (Japan) name authority records one at a time: every name
Wikidata's P349 links to (issue #12). NDL has no public bulk file of names.

    python harvest-ndl-names.py DIRECTORY [--interval 2] [--limit N] [--ids FILE]

It needs only Python and `requests`: no configuration, no database, no
other file of this repository. One request every `--interval` seconds, one
at a time. Stop it whenever you like and run the same command again: it
goes on where it was. In DIRECTORY:

    ids.txt         the ids to fetch, made on the first run: Wikidata's P349
                    values, less NDL's subject headings (its bulk file)
    names.tabjson   a line a record, ``<id><TAB><NDL's JSON>``: what
                    ``lux load`` reads as ``lines/tabjson``
    missing.tsv     ids NDL has no name for, and why: not asked for again
    harvest.log     what is printed

An error is tried again after a wait that doubles, from a minute to an
hour; an id that keeps failing is left for a second pass at the end. It
stops by itself (exit 1) when NDL refuses it (401, 403, or 429 five times
running) or nothing has worked for a day or so. Exit 0: nothing left.
"""

import argparse
import csv
import datetime
import fcntl
import io
import json
import logging
import os
import re
import sys
import time
import zipfile

import requests

NDL = os.environ.get("NDL_BASE", "https://id.ndl.go.jp")       # tests set it
NAMES = "http://id.ndl.go.jp/auth/ndlna/"
NDLSH = "https://id.ndl.go.jp/auth/data/download/ndlsh-rdf.zip"
WIKIDATA = "https://query.wikidata.org/sparql"
QUERY = "SELECT ?v WHERE { ?s <http://www.wikidata.org/prop/direct/P349> ?v }"
USER_AGENT = "lux-pipeline/0.1 (+https://github.com/project-lux/data-pipeline)"
IDENTIFIER = re.compile(r"[sa]?[0-9]{8,10}")
TRIES = 3               # of one id, before it is left for the second pass
REFUSED = 5             # 429s running before it stops
FAILURES = 30           # errors running before it stops: about a day of waits
FIRST_WAIT, LONGEST_WAIT = 60, 3600

log = logging.getLogger("harvest-ndl")


class Stop(Exception):
    pass


def make_ids(session):
    """Wikidata's P349 values that are not NDL subject headings, sorted."""
    log.info("asking Wikidata for its P349 values")
    r = session.get(WIKIDATA, params={"query": QUERY}, headers={"Accept": "text/csv"}, timeout=300)
    r.raise_for_status()
    values = {row["v"].strip() for row in csv.DictReader(io.StringIO(r.content.decode("utf-8")))}
    log.info(f"{len(values):,} values; reading NDL's subject headings")
    r = session.get(NDLSH, timeout=300)
    r.raise_for_status()
    subjects = set()
    with zipfile.ZipFile(io.BytesIO(r.content)) as zh:
        for name in zh.namelist():
            subjects.update(re.findall(r'<skos:Concept rdf:about="http://id\.ndl\.go\.jp/auth/ndlsh/([^"]+)"',
                                       zh.read(name).decode("utf-8")))
    # far fewer than either had in December 2026 is an answer cut short
    if len(values) < 150_000 or len(subjects) < 15_000:
        raise Stop(f"{len(values):,} P349 values and {len(subjects):,} subject headings: "
                   f"too few to be all of them; try again")
    ids = sorted(v for v in values - subjects if IDENTIFIER.fullmatch(v))
    log.info(f"{len(ids):,} names to fetch ({len(values & subjects):,} subject headings and "
             f"{len(values - subjects) - len(ids):,} malformed values left out)")
    return ids


def first_cells(path):
    """The first cell of every whole line of `path`. A last line cut short
    (the machine went down) is cut off, so it is fetched again."""
    if not os.path.exists(path):
        return set()
    seen, good = set(), 0
    with open(path, "rb+") as fh:
        for line in fh:
            if not line.endswith(b"\n"):
                break
            good += len(line)
            seen.add(line.split(b"\t", 1)[0].decode("utf-8"))
        fh.truncate(good)
    return seen


class Harvest:
    def __init__(self, directory, interval, session, sleep=time.sleep):
        self.interval = interval
        self.session = session
        self.sleep = sleep
        self.names = os.path.join(directory, "names.tabjson")
        self.missing = os.path.join(directory, "missing.tsv")
        self.stored = first_cells(self.names)
        self.done = self.stored | first_cells(self.missing)
        self.last = float("-inf")
        self.failures = self.refused = 0

    def write(self, path, line):
        with open(path, "ab") as fh:
            fh.write(line.encode("utf-8") + b"\n")

    def ask(self, ident):
        """``("ok", record)``, ``("missing", why)`` or ``("error", why, wait)``."""
        self.sleep(max(0, self.last + self.interval - time.monotonic()))
        self.last = time.monotonic()
        try:
            r = self.session.get(f"{NDL}/auth/ndlna/{ident}.json", timeout=60)
        except requests.RequestException as e:
            return "error", type(e).__name__, None
        if r.status_code in (401, 403):
            raise Stop(f"NDL refused {ident}: {r.status_code}")
        if r.status_code in (404, 410):
            return "missing", str(r.status_code)
        if r.status_code != 200:
            self.refused = self.refused + 1 if r.status_code == 429 else 0
            if self.refused >= REFUSED:
                raise Stop(f"NDL answered 429 (too many requests) {self.refused} times running")
            after = r.headers.get("Retry-After", "")
            return "error", str(r.status_code), int(after) if after.isdigit() else None
        try:
            record = json.loads(r.content)
            uri = record["uri"]
        except (ValueError, KeyError, TypeError):
            return "error", "200, but not a record", None
        if not uri.startswith(NAMES):
            return "missing", f"is {uri}"
        return "ok", record

    def fetch(self, ident):
        """One id, tried `TRIES` times; whether it is settled."""
        for attempt in range(1, TRIES + 1):
            answer = self.ask(ident)
            if answer[0] != "error":
                self.failures = self.refused = 0
                self.settle(ident, *answer)
                return True
            self.failures += 1
            if self.failures >= FAILURES:
                raise Stop(f"{self.failures} errors running, the last {answer[1]} for {ident}")
            wait = max(answer[2] or 0, min(FIRST_WAIT * 2 ** (self.failures - 1), LONGEST_WAIT))
            log.warning(f"{ident}: {answer[1]} (try {attempt} of {TRIES}); waiting {wait} s")
            self.sleep(wait)
        return False

    def settle(self, ident, state, found):
        if state == "ok":
            own = found["uri"][len(NAMES):]
            if own not in self.stored:
                self.write(self.names, f"{own}\t{json.dumps(found, ensure_ascii=False)}")
                self.stored.add(own)
            if own != ident:
                state, found = "missing", f"is {found['uri']}"
        if state == "missing":
            self.write(self.missing, f"{ident}\t{found}")
        self.done.add(ident)

    def run(self, ids, limit=None):
        """Fetch what is left of `ids`; how many are still not settled."""
        todo = [i for i in ids if i not in self.done]
        log.info(f"{len(ids):,} ids, {len(ids) - len(todo):,} done before, {len(todo):,} left")
        if limit is not None:
            todo = todo[:limit]
        for what in ("first", "second"):
            left, started, before = [], time.monotonic(), len(self.stored)
            for n, ident in enumerate(todo, 1):
                if not self.fetch(ident):
                    left.append(ident)
                if n % 500 == 0 or n == len(todo):
                    each = (time.monotonic() - started) / n
                    end = datetime.datetime.now() + datetime.timedelta(seconds=each * (len(todo) - n))
                    log.info(f"{what} pass: {n:,} of {len(todo):,}, {len(self.stored) - before:,} "
                             f"records, {len(left):,} failed, {each:.2f} s each, "
                             f"done about {end:%Y-%m-%d %H:%M}")
            todo = left
            if not todo:
                break
        return len(todo)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("directory")
    ap.add_argument("--interval", type=float, default=2.0, help="seconds from one request to the next")
    ap.add_argument("--limit", type=int, help="fetch at most this many this time")
    ap.add_argument("--ids", help="a file of ids, one a line, in place of DIRECTORY/ids.txt")
    args = ap.parse_args(argv)
    if args.interval < 1:
        ap.error("--interval: at least 1 second")
    os.makedirs(args.directory, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", force=True,
                        handlers=[logging.StreamHandler(sys.stdout),
                                  logging.FileHandler(os.path.join(args.directory, "harvest.log"))])
    lock = open(os.path.join(args.directory, ".lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        log.error(f"another harvest is running in {args.directory}")
        return 1
    session = requests.Session()
    session.headers["User-Agent"] = USER_AGENT
    path = args.ids or os.path.join(args.directory, "ids.txt")
    try:
        if not args.ids and not os.path.exists(path):
            ids = make_ids(session)
            with open(path + ".part", "w") as fh:
                fh.writelines(i + "\n" for i in ids)
            os.replace(path + ".part", path)
        with open(path) as fh:
            ids = [line.strip() for line in fh if line.strip()]
        left = Harvest(args.directory, args.interval, session).run(ids, args.limit)
    except (Stop, requests.RequestException) as e:
        log.error(f"stopped: {e}. Run it again to go on")
        return 1
    except KeyboardInterrupt:
        log.info("interrupted. Run it again to go on")
        return 130
    if left:
        log.warning(f"{left:,} ids failed twice. Run it again to try them")
        return 1
    log.info("finished" if args.limit is None else "finished this many")
    return 0


if __name__ == "__main__":
    sys.exit(main())
