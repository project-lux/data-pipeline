"""Wikidata's API, asked as often as Wikidata allows and no more."""

import logging
import threading
import time

import requests

from lux_pipeline.process.base.downloader import USER_AGENT

logger = logging.getLogger("lux_pipeline")

API = "https://www.wikidata.org/w/api.php"


class WikidataApiError(RuntimeError):
    """An answer that is an error; `error` is the API's own account of it."""

    def __init__(self, message, error=None):
        super().__init__(message)
        self.error = error or {}


class WikidataApi:
    """One client of the API; its threads share one allowance.

    Wikidata lets a client whose ``User-Agent`` says who to contact make 200
    requests a minute (any other 10), three at a time, and says in
    ``Retry-After`` when to come back if it is asked too often."""

    PER_MINUTE = 180
    PARALLEL = 3
    ATTEMPTS = 6
    # the most entities one request may name
    BATCH = 50

    def __init__(self, url=API, user_agent=USER_AGENT, per_minute=PER_MINUTE):
        self.url = url
        self.pause = 60 / per_minute
        self.session = requests.Session()
        self.session.headers["User-Agent"] = user_agent
        self._lock = threading.Lock()
        self._next = 0

    def _wait_turn(self):
        with self._lock:
            now = time.monotonic()
            turn = max(now, self._next)
            self._next = turn + self.pause
        if turn > now:
            time.sleep(turn - now)

    def ask(self, params):
        """The answer to `params`, asked again (`ATTEMPTS` in all, waiting
        as long as it is told to) when it is an error, but for an entity
        that is not there, which will not be there the next time either."""
        for attempt in range(1, self.ATTEMPTS + 1):
            wait, error = 5 * 2 ** (attempt - 1), {}
            self._wait_turn()
            try:
                resp = self.session.get(self.url, params={"format": "json", **params}, timeout=60)
                js = resp.json() if resp.status_code == 200 else None
                if isinstance(js, dict) and "error" not in js:
                    return js
                error = js["error"] if isinstance(js, dict) else {}
                why = f"answered {resp.status_code}: {resp.text[:200]}"
                asked = resp.headers.get("Retry-After", "")
                wait = max(wait, int(asked)) if asked.isdigit() else wait
            except (requests.RequestException, ValueError) as e:
                why = f"{type(e).__name__}: {e}"
            if error.get("code") == "no-such-entity":
                break
            if attempt < self.ATTEMPTS:
                logger.warning(f"{self.url}: {why}; asking again in {wait}s "
                               f"({attempt} of {self.ATTEMPTS})")
                time.sleep(wait)
        raise WikidataApiError(f"{self.url}: {why}", error)

    def entities(self, identifiers):
        """``{identifier: entity}`` for up to `BATCH` Q ids, as the dump has
        them (of the sitelinks only enwiki's, the one the pipeline keeps):
        None for a deleted one, and for a merged one the entity it was
        merged into, whose ``id`` is not the one asked for."""
        wanted, out = list(identifiers), {}
        while wanted:
            try:
                got = self.ask({"action": "wbgetentities", "ids": "|".join(wanted),
                                "props": "info|labels|descriptions|aliases|claims|sitelinks",
                                "sitefilter": "enwiki"})["entities"]
            except WikidataApiError as e:
                # one id that was never given out refuses the whole request
                unknown = e.error.get("id")
                if unknown not in wanted:
                    raise
                wanted.remove(unknown)
                out[unknown] = None
                continue
            for ident in wanted:
                if ident not in got:
                    raise WikidataApiError(f"{self.url}: no answer for {ident}")
                out[ident] = None if "missing" in got[ident] else got[ident]
            break
        return out
