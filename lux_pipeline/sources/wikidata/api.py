"""Wikidata's API, asked as often as Wikidata allows and no more."""

import logging
import threading
import time

import requests

from lux_pipeline.process.network.http import USER_AGENT, HttpClient

logger = logging.getLogger("lux_pipeline")

API = "https://www.wikidata.org/w/api.php"


class WikidataApiError(RuntimeError):
    """An answer that is an error; `error` is the API's own account of it."""

    def __init__(self, message, error=None):
        super().__init__(message)
        self.error = error or {}


class _Again(Exception):
    """An answer worth asking for again: `error` the API's account of it,
    `after` the seconds it said to wait."""

    def __init__(self, why, error=None, after=0):
        super().__init__(why)
        self.error, self.after = error or {}, after


class WikidataApi(HttpClient):
    """One client of the API; its threads share one allowance.

    Wikidata lets a client whose ``User-Agent`` says who to contact make 200
    requests a minute (any other 10), three at a time, and says in
    ``Retry-After`` when to come back if it is asked too often."""

    PER_MINUTE = 180
    PARALLEL = 3
    ATTEMPTS = 6
    timeout = 60
    attempts = ATTEMPTS
    pause = 5
    # the most entities one request may name
    BATCH = 50

    def __init__(self, url=API, user_agent=USER_AGENT, per_minute=PER_MINUTE):
        super().__init__(user_agent=user_agent, session=True)
        self.url = url
        self.turn = 60 / per_minute
        self._lock = threading.Lock()
        self._next = 0

    def _wait_turn(self):
        with self._lock:
            now = time.monotonic()
            turn = max(now, self._next)
            self._next = turn + self.turn
        if turn > now:
            time.sleep(turn - now)

    def _ask_once(self, params):
        self._wait_turn()
        try:
            resp = self.get(self.url, params={"format": "json", **params})
            js = resp.json() if resp.status_code == 200 else None
        except (requests.RequestException, ValueError) as e:
            raise _Again(f"{type(e).__name__}: {e}")
        if isinstance(js, dict) and "error" not in js:
            return js
        error = js["error"] if isinstance(js, dict) else {}
        why = f"answered {resp.status_code}: {resp.text[:200]}"
        if error.get("code") == "no-such-entity":
            raise WikidataApiError(f"{self.url}: {why}", error)
        asked = resp.headers.get("Retry-After", "")
        raise _Again(why, error, int(asked) if asked.isdigit() else 0)

    def ask(self, params):
        """The answer to `params`, asked again (`ATTEMPTS` in all, waiting
        as long as it is told to) when it is an error, but for an entity
        that is not there, which will not be there the next time either."""
        try:
            return self.retrying(lambda: self._ask_once(params), self.url, errors=(_Again,),
                                 wait_for=lambda e: e.after)
        except _Again as e:
            raise WikidataApiError(f"{self.url}: {e}", e.error)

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
