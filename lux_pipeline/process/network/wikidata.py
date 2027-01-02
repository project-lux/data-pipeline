"""Wikidata's API, asked as often as Wikidata allows and no more
(`WikidataApi`), and the transfer that edits its items' statements
(`WikidataTransfer`, what `transfer_for` gives for ``WIKIDATA``).

The transfer knows Wikibase, not LUX: an uploader gives it rows of
``(item, action, old, new)`` for one property, the summary of each action,
and what a value's kind is, and it makes what is still to be made. It
logs in as a bot with a bot password (`CREDENTIALS`, ``~/.lux``, the
owner's alone), and every edit asserts it is the bot (``assert=bot``), so
a login that has lapsed stops it rather than editing anonymously.
"""

import json
import logging
import threading
import time

import requests

from lux_pipeline.process.network.base import Transfer
from lux_pipeline.process.network.http import USER_AGENT, HttpClient
from lux_pipeline.process.utils.io import check_private, lux_home_file

logger = logging.getLogger("lux_pipeline")

API = "https://www.wikidata.org/w/api.php"
# the destination an uploader names for Wikidata
WIKIDATA = "https://www.wikidata.org/"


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

    # API errors after which nothing was changed, worth asking again
    AGAIN = ("maxlag", "ratelimited", "readonly")
    # an edit waits this long, in all, while Wikidata's servers lag behind
    # (``maxlag``: often the query service, for an hour or more) before it
    # gives up; and says it is still waiting this often. Waiting costs
    # nothing, and a run that sits it out needs nobody to start it again
    LAG_WAIT = 6 * 3600
    # the longest one ``Retry-After`` is obeyed for: a larger one (a header
    # gone wrong, or not Wikidata's) waits this long, then asks again
    MAX_WAIT = 3600
    LAG_NOTE = 600

    def __init__(self, url=API, user_agent=USER_AGENT, per_minute=PER_MINUTE):
        super().__init__(user_agent=user_agent, session=True)
        self.url = url
        self.turn = 60 / per_minute
        self._lock = threading.Lock()
        self._next = 0
        # the edit token, once logged in (`login`)
        self.csrf = None
        # when a lag was last said (`_lagged`): a lag that comes and goes
        # is said once in `LAG_NOTE`, not at every edit
        self._lag_said = None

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
        as long as it is told to, `MAX_WAIT` at most) when it is an error,
        but for an entity that is not there, which will not be there the
        next time either."""
        try:
            return self.retrying(lambda: self._ask_once(params), self.url, errors=(_Again,),
                                 wait_for=lambda e: min(e.after, self.MAX_WAIT))
        except _Again as e:
            raise WikidataApiError(f"{self.url}: {e}", e.error)

    def entities(self, identifiers, props="info|labels|descriptions|aliases|claims|sitelinks"):
        """``{identifier: entity}`` for up to `BATCH` Q ids, as the dump has
        them (of the sitelinks only enwiki's, the one the pipeline keeps), or
        only `props`: None for a deleted one, and for a merged one the
        entity it was merged into, whose ``id`` is not the one asked for."""
        wanted, out = list(identifiers), {}
        while wanted:
            try:
                got = self.ask({"action": "wbgetentities", "ids": "|".join(wanted),
                                "props": props, "sitefilter": "enwiki"})["entities"]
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

    # --- writing ------------------------------------------------------------------

    def login(self, username, password):
        """Log in with a bot password (``<account>@<name>``, Special:
        BotPasswords) and take the edit token; WikidataApiError when it is
        refused. The password goes in the request's body, never its URL."""
        token = self.ask({"action": "query", "meta": "tokens",
                          "type": "login"})["query"]["tokens"]["logintoken"]
        got = self.post({"action": "login", "lgname": username, "lgpassword": password,
                         "lgtoken": token}).get("login") or {}
        if got.get("result") != "Success":
            raise WikidataApiError(f"{self.url}: logging in as {username} was refused: "
                                   f"{got.get('reason') or got.get('result')}")
        self.csrf = self.ask({"action": "query", "meta": "tokens"})["query"]["tokens"]["csrftoken"]
        return self

    def post(self, params):
        """`params` POSTed, at the client's pace. Asked again only after an
        answer that says nothing was done (`AGAIN`, or 429 / 503, waiting as
        long as it is told to); any other error raises WikidataApiError,
        and a request that got no answer raises as it is, since it may have
        been done.

        ``maxlag`` is no failure: Wikidata asks bots to wait while its
        servers catch up, so the request waits as ``Retry-After`` says, as
        often as it takes, up to `LAG_WAIT` in all (`_lagged`), and does
        not count as an attempt."""
        attempt, lagged = 1, 0
        while True:
            self._wait_turn()
            resp = self.request("post", self.url, data={"format": "json", **params})
            asked = resp.headers.get("Retry-After", "")
            try:
                js = resp.json()
            except ValueError:
                js = None
            error = js.get("error") if isinstance(js, dict) else None
            if resp.status_code == 200 and isinstance(js, dict) and not error:
                if lagged >= 60:
                    logger.info(f"{self.url}: no longer lagged, after {lagged // 60}m "
                                f"{lagged % 60}s waiting")
                return js
            code = (error or {}).get("code")
            if code == "maxlag" and lagged < self.LAG_WAIT:
                lagged = self._lagged(error, asked, lagged)
                continue
            wait = 5 * 2 ** (attempt - 1)
            wait = min(max(wait, int(asked)), self.MAX_WAIT) if asked.isdigit() else wait
            again = resp.status_code in (429, 503) or code in self.AGAIN
            why = (f"{code}: {error.get('info')}" if error
                   else f"answered {resp.status_code}: {resp.text[:200]}")
            if code == "maxlag":
                why += f" (lagged for {lagged // 60} minutes)"
            if not again or code == "maxlag" or attempt == self.ATTEMPTS:
                raise WikidataApiError(f"{self.url}: {why}", error)
            logger.warning(f"{self.url}: {why}; asking again in {wait}s ({attempt} of {self.ATTEMPTS})")
            time.sleep(wait)
            attempt += 1

    def _lagged(self, error, asked, lagged):
        """Wait out one ``maxlag`` answer, as long as ``Retry-After``
        says (5 seconds if it does not; `MAX_WAIT` at most); `lagged` is the seconds waited so
        far, returned with this wait added. Said once when it starts and
        every `LAG_NOTE` after, not at every wait."""
        wait = min(max(int(asked), 1), self.MAX_WAIT) if asked.isdigit() else 5
        now = time.monotonic()
        if lagged == 0:
            if self._lag_said is None or now - self._lag_said >= self.LAG_NOTE:
                self._lag_said = now
                logger.info(f"{self.url}: lagged ({error.get('info')}): each edit waits until "
                            f"it is not, up to {self.LAG_WAIT / 3600:g} hour(s)")
        elif lagged // self.LAG_NOTE != (lagged + wait) // self.LAG_NOTE:
            logger.info(f"{self.url}: still lagged after {(lagged + wait) // 60} minutes "
                        f"({error.get('info')})")
        time.sleep(wait)
        return lagged + wait

    def edit(self, params):
        """One edit as the bot: `params` with the edit token, ``bot``,
        ``maxlag`` and ``assert=bot`` (refused, not made anonymously, when
        the login has lapsed); the answer."""
        if self.csrf is None:
            raise WikidataApiError(f"{self.url}: not logged in")
        return self.post({**params, "token": self.csrf, "bot": 1, "maxlag": 5, "assert": "bot"})


# an edit's answer that means the login or the account will not do, or
# Wikidata has lagged for six hours (`WikidataApi.LAG_WAIT`): every other edit
# would fail the same way. The rows already made are done when it is sent
# again
STOP = ("assertbotfailed", "assertuserfailed", "assertnameduserfailed", "badtoken",
        "notloggedin", "permissiondenied", "blocked", "maxlag")


class WikidataTransfer(Transfer):
    """Edits to one property's statements on Wikidata's items, as a bot.

    `upload` takes rows ``(item, action, old, new, ...)``, an action
    ``add`` (``wbcreateclaim``), ``replace`` (``wbsetclaimvalue``: the
    statement keeps its references and qualifiers) or ``remove``
    (``wbremoveclaims``), the property's string values. It reads the items
    again, `BATCH` at a time, and makes only what is still to be made:

    * already as the row wants it: nothing (``done``), so the same rows
      sent again carry on where they stopped;
    * changed since the rows were made, in any other way, or the item
      deleted or redirected: nothing, and why (``skipped``);
    * otherwise the edit, against the revision it read (an item edited in
      between is skipped: ``editconflict``).

    For an ``add``, a value of the same kind (`kind`) on the item, other
    than one its rows take away, is a change. Each row is a line of the
    file `log_path` names: the row, then the revision made or why not.

    With ``dry_run`` it reads the items as it would and decides the same,
    but logs in to nothing and posts nothing: an edit it would make is
    ``would`` in the log, with the statement it would change.
    """

    CREDENTIALS = "wikidata-bot.json"
    ACTIONS = ("add", "replace", "remove")
    BATCH = WikidataApi.BATCH
    # what `upload` adds to a tally: each outcome of a row, by its name in
    # lux upload's summary
    TALLY = {"made": "edits made", "done": "edits done already", "skipped": "rows skipped",
             "failed": "edits failed"}
    # a dry run's
    DRY_TALLY = {"would": "edits it would make", "done": "edits done already",
                 "skipped": "rows skipped"}

    def __init__(self, credentials=None, url=API, user_agent=USER_AGENT):
        self.credentials_path = credentials or lux_home_file(self.CREDENTIALS)
        self.url = url
        self.user_agent = user_agent
        self.api = None

    # --- logging in ------------------------------------------------------------

    def credentials(self):
        """``(username, password)`` from `credentials_path`: JSON with both,
        the file its owner's alone; RuntimeError naming what is wrong."""
        path = self.credentials_path
        how = (f"put the bot password (Special:BotPasswords) in {path} as "
               f'{{"username": "<account>@<name>", "password": "..."}}, then chmod 600 {path}')
        try:
            check_private(path)
        except FileNotFoundError:
            raise RuntimeError(f"no Wikidata credentials: {how}") from None
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
            return data["username"], data["password"]
        except (ValueError, KeyError, TypeError):
            raise RuntimeError(f"{path} is not the Wikidata credentials: {how}") from None

    def connect(self, per_minute=None):
        """The client, logged in once, asking at most `per_minute` a minute
        from now on (if given; at first `WikidataApi.PER_MINUTE`)."""
        if self.api is None:
            api = WikidataApi(self.url, self.user_agent, per_minute or WikidataApi.PER_MINUTE)
            self.api = api.login(*self.credentials())
        elif per_minute:
            self.api.pause = 60 / per_minute
        return self.api

    def reader(self, per_minute=None):
        """A client that only reads, logged in to nothing, asking at most
        `per_minute` a minute (a dry run)."""
        if self.api is None:
            self.api = WikidataApi(self.url, self.user_agent, per_minute or WikidataApi.PER_MINUTE)
        elif per_minute:
            self.api.pause = 60 / per_minute
        return self.api

    def check_writable(self, dest, region=None):
        """None when the credentials log in and the account is a bot that
        can edit, else why not. Nothing is edited."""
        try:
            api = self.connect()
            info = api.ask({"action": "query", "meta": "userinfo",
                            "uiprop": "rights|groups"})["query"]["userinfo"]
        except (RuntimeError, requests.RequestException) as e:
            return str(e)
        missing = [r for r in ("edit", "bot") if r not in (info.get("rights") or [])]
        if missing:
            return f"{info.get('name')} has not the right to {' or '.join(missing)} on {self.url}"
        return None

    # --- what is there --------------------------------------------------------------

    def statements(self, items, prop):
        """``{item: state}``: ``("deleted",)``, ``("redirected", to)``, or
        ``("there", revision, {value: (statement id, rank)})`` for the
        values of `prop` on it."""
        out = {}
        got = self.api.entities(items, props="info|claims")
        for item in items:
            entity = got.get(item)
            if entity is None:
                out[item] = ("deleted",)
            elif entity.get("id") != item:
                out[item] = ("redirected", entity.get("id"))
            else:
                values = {}
                for st in (entity.get("claims") or {}).get(prop) or []:
                    snak = st.get("mainsnak") or {}
                    value = (snak.get("datavalue") or {}).get("value")
                    if isinstance(value, str):
                        values[value] = (st.get("id"), st.get("rank"))
                out[item] = ("there", entity.get("lastrevid"), values)
        return out

    @staticmethod
    def decide(row, values, leaving, kind):
        """``(what, statement id or why)`` for one row, given the item's
        `values` now and the values its other rows take away (`leaving`):
        ``edit``, ``done`` or ``skip``."""
        _, action, old, new = row[:4]
        if action == "add":
            if new in values:
                return "done", "there already"
            if any(kind(v) == kind(new) for v in values if v not in leaving):
                return "skip", f"the item has another {kind(new)} value now"
            return "edit", None
        if action == "replace":
            if new in values and old not in values:
                return "done", "replaced already"
            if old in values and new not in values:
                if values[old][1] == "deprecated":
                    return "skip", f"{old} has been deprecated since"
                return "edit", values[old][0]
            return "skip", "changed since the plan"
        if old not in values:
            return "done", "gone already"
        return "edit", values[old][0]

    # --- editing --------------------------------------------------------------------

    def make(self, row, statement, prop, revision, summaries):
        """The edit `row` asks for; its answer."""
        item, action, old, new = row[:4]
        params = {"baserevid": revision, "summary": summaries[action]}
        if action == "add":
            params.update(action="wbcreateclaim", entity=item, property=prop, snaktype="value",
                          value=json.dumps(new))
        elif action == "replace":
            params.update(action="wbsetclaimvalue", claim=statement, snaktype="value",
                          value=json.dumps(new))
        else:
            params.update(action="wbremoveclaims", claim=statement)
        return self.api.edit(params)

    def upload(self, src, dest, progress, label, *, rows=(), prop=None, summaries=None,
               kind=None, per_minute=WikidataApi.PER_MINUTE, log_path=None, tally=None,
               dry_run=False, **kw):
        """Make what `rows` still want (the class docstring); ``(edits
        made, 0)``. RuntimeError at the end when any edit failed, and at
        once when the login or the account will not do (`STOP`). The
        rows' outcomes are added to `tally` (`TALLY`; `DRY_TALLY` for a
        `dry_run`, which makes nothing), when one is given, whether or not
        it raises."""
        unknown = sorted({r[1] for r in rows} - set(self.ACTIONS))
        if unknown:
            raise ValueError(f"{label}: rows with actions {', '.join(unknown)}")
        kind = kind or (lambda value: "")
        if dry_run:
            self.reader(per_minute)
        else:
            self.connect(per_minute)
        by_item = {}
        for row in rows:
            by_item.setdefault(row[0], []).append(row)
        counts = dict.fromkeys(("made", "would", "done", "skipped", "failed"), 0)
        progress(total=len(rows), completed=0, description=label)
        log = open(log_path, "a", encoding="utf-8") if log_path else None
        try:
            items = list(by_item)
            for start in range(0, len(items), self.BATCH):
                batch = items[start:start + self.BATCH]
                for item, state in self.statements(batch, prop).items():
                    self.apply(by_item[item], state, prop, summaries, kind, counts, log,
                               dry_run=dry_run)
                    progress(advance=len(by_item[item]))
        finally:
            if log:
                log.close()
            if tally is not None:
                for what, name in (self.DRY_TALLY if dry_run else self.TALLY).items():
                    tally[name] = tally.get(name, 0) + counts[what]
        if dry_run:
            logger.info(f"{label}: a dry run, nothing made: {counts['would']:,} edit(s) it would "
                        f"make, {counts['done']:,} done already, {counts['skipped']:,} skipped")
            return 0, 0
        logger.info(f"{label}: {counts['made']:,} edit(s) made, {counts['done']:,} done already, "
                    f"{counts['skipped']:,} skipped, {counts['failed']:,} failed")
        if counts["failed"]:
            raise RuntimeError(f"{label}: {counts['failed']:,} edit(s) failed"
                               + (f"; each is a line of {log_path}" if log_path else ""))
        return counts["made"], 0

    def apply(self, rows, state, prop, summaries, kind, counts, log, dry_run=False):
        """One item's rows, against its `state` (`statements`); with
        `dry_run`, an edit is noted ``would`` and its item's values change
        as the edit would change them, so its next rows are decided as
        they would be."""
        def note(row, what, outcome):
            counts[what] += 1
            if log:
                log.write("\t".join((*row[:4], what, str(outcome))) + "\n")
                log.flush()

        if state[0] != "there":
            why = "deleted" if state[0] == "deleted" else f"redirected to {state[1]}"
            for row in rows:
                note(row, "skipped", why)
            return
        _, revision, values = state
        leaving = {r[2] for r in rows if r[1] in ("replace", "remove") and r[2]}
        for n, row in enumerate(rows):
            what, found = self.decide(row, values, leaving, kind)
            if what != "edit":
                note(row, "done" if what == "done" else "skipped", found)
                continue
            _, action, old, new = row[:4]
            if dry_run:
                if action != "add":
                    values.pop(old, None)
                if action != "remove":
                    values[new] = (found, "normal")
                note(row, "would", found or "")
                continue
            try:
                answer = self.make(row, found, prop, revision, summaries)
            except WikidataApiError as e:
                code = (e.error or {}).get("code")
                if code in STOP:
                    raise RuntimeError(f"{self.url}: {e}; nothing more is edited") from None
                if code == "editconflict":
                    # what was read is out of date: the item's other rows too
                    for rest in rows[n:]:
                        note(rest, "skipped", "the item was edited since it was read")
                    return
                note(row, "failed", e)
                continue
            revision = (answer.get("pageinfo") or {}).get("lastrevid") or revision
            if action != "add":
                values.pop(old, None)
            if action != "remove":
                claim = (answer.get("claim") or {}).get("id") or found
                values[new] = (claim, "normal")
            note(row, "made", revision)

    @classmethod
    def for_configs(cls, cfgs):
        return cls()
