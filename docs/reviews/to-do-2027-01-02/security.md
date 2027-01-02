# To do: security

Security issues outside the web UI (the web UI's are in `web.md`).

18 entries, most urgent first: Rob's "high priority", then the source's
priority 1, 2, 3, then unset. Made on 2027-01-02 from the reviews, audits,
plans and questions that were in `docs/` (see `../README.md`), each checked
against `main` at PR #755.

Each entry:

- **Ids**: every id the item had (`SEC12`, `BUG27`, `M22`, `AR7`, `IS11`,
  `DS3`, `CP-9`, `DUP-3.2`, ...) and where it came from. Code comments and
  commits refer to these ids.
- **Status**: approved by Rob and not done, awaiting Rob's decision (the
  decision and the recommendation), or an open question.
- **Priority**, and what it needs first.
- Then everything needed to do it: what the code does now (`file:line` as
  of 2027-01-02, with the symbol), what to do, the tests, the risk.

No item is implemented without Rob's approval. When one is done, the PR
that does it moves the entry to `../done/` as a short record (what and
which PR), and deletes it here.

### SEC38 (remainder). The harvester's and the fetchers' bare `except:`

- **Ids:** `SEC38` (assessment security; finding SC-5). The same construct in mappers, merger and reidentifier is `M39` (assessment structure, "don't" as a sweep), not part of this.
- **Status:** Approved by Rob (2026-12-25), **high priority**: the collector and harvester sites now (the collector's are done, #744; the harvester's was to follow #706, which is merged, and is not implemented), the fetcher sites inside DUP-3.2 (done: #756) (waits on DUP-3.2 (done: #756), not on main).
- **Priority:** high (Rob; raised from 3)
- **Source says it needs:** the harvester line: none. The fetcher lines: DUP-3.2.

**Now.** Bare `except:` at `process/base/harvester.py:150` (in `apply`, around `storage.set(...)`); and at `process/base/fetcher.py:65, 78`;
`sources/bnf/fetcher.py:21, 35, 74, 89, 101`; `sources/dnb/fetcher.py:30`;
`sources/oclc/fetcher.py:18`.

**Problem.** They swallow `KeyboardInterrupt` and `SystemExit`: Ctrl-C
during a fetch is recorded as a network failure (`self.networkmap[url] =
0`) and the loop goes on. It is what makes a hung harvest hard to stop.

**Proposed.** `except requests.RequestException` at the network sites,
`except Exception` elsewhere. The fetcher sites are rewritten by DUP-3.2 (done: #756) and
change there; the harvester site is a one-word change, now.

**Risk: L.** No output change: only what Ctrl-C and `sys.exit` do.

**Steps.**
1. Test (`tests/test_untrusted_input.py`, which #744 gave the collector's check): no line matching `^\s*except:\s*$`
   in `process/base/harvester.py` (extended to the fetcher files by DUP-3.2 (done: #756)'s PR).
2. `except:` to `except Exception:` at the harvester site. Nothing else on
   that line or in its body. Confirm it is not inside a `with timer.stage(...)` block or a `process/phases/` loop.

**Must stay identical.** Everything but the handling of
`KeyboardInterrupt`, `SystemExit` and `GeneratorExit`.

**Size.** 1 line + the test. pipeline-configs: no change.

### SEC1 (remainder). Idmap backups are signed; the bucket policy is recorded

- **Ids:** `SEC1` (assessment security; finding WD-1), its part 2
- **Status:** Approved by Rob (2026-12-25, SEC1 "with signing added": "The same signing covers the idmap backup (with its own key, which never goes on the VM)"). Written on branch `signed-backups` (commits `9d3439f7` "SEC1 part 2: idmap backups are signed, and restore checks the signature" and `ecf01c51` "SEC1 part 2 review fixes: backup keys, restore refusals, the recipe"), pushed, no PR opened; it was to be opened after #710, which is merged. Four questions from its reviews are awaiting Rob's decision (below).
- **Priority:** 1
- **Source says it needs:** #710 merged (met). Open the PR from current `main` (the branch was built on #710's branch: port or rebase, do not stack).

Part 1 (plans: row validation, the pointer checks, signed plans) is done in #710. What is left:

**The signing of idmap backups** (from Rob's approval). An HMAC-SHA256 over every file's SHA-256, the directory's name and the update token goes in a signature file beside the backup's manifest (`UploadSignature`, `process/base/uploader.py`, as the plans use). The key is one per upload record at `~/.lux/keys/<upload>.key` (0600), made by the signing side (the build server). An unsigned backup is refused at restore unless `--allow-unsigned` is given; a wrong signature is always refused. The idmap backup key never goes on the Wikidata VM.

**Questions awaiting Rob's decision** (from the reviews of `signed-backups`):
1. **Signing local backups.** Restoring the idmap refuses unsigned backups, and plain `lux backup --map idmap` is unsigned, so a restore of one needs `--allow-unsigned`. Should `lux backup` sign idmap entries with the `idmap_backup` key when one exists? (Recommend yes.)
2. **Where the backup key is kept off the build server.** `~/.lux/keys/idmap_backup.key` is made on the build server by its first signed backup; without a copy elsewhere (not the Wikidata VM, not the bucket) a disaster restore can only use `--allow-unsigned`. Where?
3. **Restore without the key.** A signed backup with no key on the machine is refused even with `--allow-unsigned`: the disaster case if the key copy is lost. Either (a) keep refusing and say in the message and `docs/rebuild.md` that the key is required for a signed backup, or (b) let `--allow-unsigned` also pass a signature that cannot be checked (never a wrong one). Recommend (b): the flag already means "I accept an unverified backup", and a lost key must not make the idmap unrestorable.
4. **The same key name on every machine.** Each machine makes its own `idmap_backup.key`, so a production backup cannot be checked on databox_dev without replacing dev's key. Options: key named per record and machine alias (`idmap_backup.<machine>.key`), or document copying production's key in. Recommend per machine alias: restore then picks the key named by the backup's machine.

**The bucket policy** (SEC1 decision 2, outside the repository, "the real control"): a bucket policy that lets only the production role write `wikidata/prod/` (and the idmap backup prefix). `docs/wikidata-ids.md` assumes one and (since #710) says so; nothing records that it exists. Recommend: Rob confirms the policy exists and the doc names it.

**Switching to signed plans** (operational, awaiting Rob): the plan now in S3 is unsigned. After #710 is deployed and the VM has the `wikidata_ids_plan` key: publish a new signed plan (recommended) or one send with `--allow-unsigned`?

### SEC3. The idmap backup pointer is guarded by host **BASE CLASS**

- **Ids:** `SEC3` (assessment security; finding ID-1)
- **Status:** Approved by Rob (2026-12-25), as written: the host check, and `check_canonical` moved to `BaseUploader`. Decision 3: no `LUX_CANONICAL_IDMAP` requirement for the idmap upload (the recommendation). Not implemented (it was queued after SEC1; #710 and #712 are now merged).
- **Priority:** 1
- **Source says it needs:** SEC1 and SEC2 merged (met: #710, #712); same files as the SEC1 (remainder) `signed-backups` work, so not open at the same time. BASE CLASS (approved): `check_canonical` moves to `BaseUploader`.

Finding ID-1 (M). A **fix**, with one **move**.

**Now.** `IdmapBackupUploader.finish` (`process/base/uploader.py:850-864`)
writes `latest-idmap.json` with `"machine": machine_alias, "host":
socket.gethostname()`. `stale()` (`:888-900`) reads back only
`change_marker`: `if marker != latest.get("change_marker")`. The
destination's `{machine}` is `LUX_MACHINE_ALIAS`, a free string in each
`.env`. `LuxIdPlans.check_canonical` (`sources/wikidata/uploader.py:172`)
requires `LUX_CANONICAL_IDMAP` in the machine's own environment; the idmap
uploader has no such guard.

**Problem.** A development `.env` copied from production, then `lux upload
--type idmap`, replaces the disaster-recovery pointer with a throwaway
idmap. The build's "refuses without `--force`" is the stale check, not a
role guard.

**Proposed.**
- `IdmapBackupUploader.uploads_from` reads `latest()`. When a pointer exists
  and its `host` differs from this machine's, it refuses; `--force` takes
  over, logged at warning with both hosts. No pointer (first backup):
  allowed.
- `check_canonical` moves from `LuxIdPlans` to `BaseUploader`, body
  unchanged (the **move**), so one definition of "the canonical machine"
  exists for both uploaders. Whether the idmap uploader calls it is
  decision 3 (Rob: no).

**Benefit.** Overwriting production's pointer takes a deliberate `--force`.

**Risk: L.** No build output. A production machine that is replaced (new
host) needs `--force` once: said in `docs/rebuild.md`.

**Decision.** (1) Approve the host check. (2) **BASE CLASS**: move
`check_canonical` to `BaseUploader`. (3) Should `lux upload --type idmap`
require `LUX_CANONICAL_IDMAP` too? That would stop databox_dev backing up
its own idmap under its own alias, which is harmless and used for restore
tests. Recommend: no; the host check is the guard. (All three decided as recommended.)

**Task.**

**Files and symbols.** `sources/wikidata/uploader.py`:
`LuxIdPlans.check_canonical`. `process/base/uploader.py`: `BaseUploader`,
`IdmapBackupUploader.uploads_from`, `get_uploads`, `finish`, `latest`, `stale`;
`short_host()` (`:121`, added by #710) is there to reuse.
`cli/upload.py`: how `--force` reaches an uploader.

**Confirm first.**
- `grep -n "check_canonical" -r lux_pipeline tests`: defined once, on `LuxIdPlans`.
- `grep -n '"host"\|"machine"' lux_pipeline/process/base/uploader.py`: written in `finish`, never read.
- `grep -n "force" lux_pipeline/cli/upload.py lux_pipeline/process/base/uploader.py`: how `--force` is passed today (on main, `--force` in `cli/upload.py` is the refusal while a build runs). If the uploader never sees it, stop and report: the route is a design point for Rob.

**Steps.**
1. Tests (`tests/test_idmap_backup.py`, stubbing `latest()` and
   `socket.gethostname`): a pointer from host A while this is host B:
   `uploads_from` raises, naming both hosts and `--force`; with force it
   proceeds and logs a warning with both; no pointer: proceeds; the same
   host: proceeds.
2. Move `check_canonical` to `BaseUploader`, body unchanged; `LuxIdPlans`
   inherits it. No call added in `IdmapBackupUploader` (decision 3: no).
3. `IdmapBackupUploader.uploads_from` (and the path `get_uploads` takes): the host check, before anything is
   copied.

**Must stay identical.** `check_canonical`'s behaviour: the existing
Wikidata tests pass untouched (this part is a **move**). The pointer's
fields and its name (`latest-idmap.json`): backups in S3 name them.

**Docs.** `docs/rebuild.md`: replacing the production machine needs one
`lux upload --type idmap --force`. `docs/modules.md`: uploaders.

**Not verifiable locally.** On databox_dev: `lux upload --type idmap` under
its own alias still works (same host as its own pointer).

**Size.** ~35 lines, 2 files, 1.5 h. pipeline-configs: no change.

### SEC10 (follow-ups). `maxGrowth` judges replaced rows; a refusal in a build

- **Ids:** `SEC10` (assessment security; finding SH-1)
- **Status:** Awaiting Rob's decision (two questions raised by the review of #723; SEC10 itself is done in #723).
- **Priority:** unset (SEC10 was priority 2)
- **Source says it needs:** #723 merged (met); pipeline-configs #87 (`maxGrowth` 0.25) still open.

1. **Substitution.** `maxGrowth` judges net growth, so replacing all 670 Same As rows with 670 others passes (only logged; `docs/artifacts.md` says so). The spec's benefit was "a bulk change stops". Also judge rows *replaced* (the per-tab `added` count exists), e.g. refuse when added > maxGrowth x rows even if as many were removed? (Recommend yes.)
2. **Refusals in a build are a warning only.** `lux build` does not pass `--force` to its artifact step, so a `GrowthError` leaves the build on the old sheet with one warning. Should a refusal stop the build instead? (Recommend: keep the warning but make it an event that the build summary shows.)
3. (Raised with the approval.) **maxGrowth on small Sheet tabs:** 0.25 on Fixes (104 rows) refuses 27 new rows without `--force`. Fine, or a floor (e.g. growth allowed up to max(0.25 x rows, 50))?

### SEC11 (follow-ups). chai's confidence scale and the existing AI pairs

- **Ids:** `SEC11` (assessment security; finding AI-1)
- **Status:** Awaiting Rob's decision (with William), raised while implementing #728; SEC11 itself is done in #728.
- **Priority:** unset (SEC11 was priority 2)
- **Source says it needs:** pipeline-configs #89 (`minConfidence` 0.75, `maxGrowth` 0.5) open, to merge after #87.

1. **The confidence scale.** The local chai db had 79,791 current `links` rows (all sameAs, version 1) and none has a `confidence` key, so `minConfidence 0.75` cannot be checked against data. Rob's approval asked the implementer to confirm chai's confidence is on a 0-1 scale first. What scale will chai use? (Ask William.) A 0-100 value is now left out as schema and counted, not silently passed.
2. **Links with no confidence.** Once `minConfidence` is set, a row with no `confidence` is kept (as now; every current chai row has none, so 0.75 leaves nothing out today). Keep them, or leave them out?
3. **Existing non-canonical AI sameAs rows** stay until a `--full` run: run one after #728 (merged)?

### SEC8 (remainder). The QLever token is not put in a URL; rotation

- **Ids:** `SEC8` (assessment security; finding QL-1)
- **Status:** The Bearer header: Approved by Rob (2026-12-25, part of SEC8 as proposed), not implemented: it needs one update accepted by databox_dev's `qlever-server` (a write; question to Rob whether an agent may make it). Rotation: Awaiting Rob's decision ("Proposed to Rob, not yet decided: a fresh token at every `QleverStorage.start()` (not when already running), so a token seen in `ps` or a log stops working at the next restart"; is rotation wanted at all?).
- **Priority:** 2
- **Source says it needs:** before DUP-3.3 (`SparqlClient` moved onto the HTTP client), which must keep the header: its task gains that line. May share a PR with SEC9.

Done in #739: the redaction in `_run` and the token made by `lux initialize`. Left:

**Now.** `SparqlClient.update` (`storage/qlever/base.py:106`) sends
`params={"access-token": token}`: the token is in a URL on every update. It is also in `ps` (qlever-control's argv, not ours).

**Proposed.** `SparqlClient.update` sends `Authorization: Bearer <token>` in
place of the parameter.

**Risk: L.** No build output. The bearer header must be verified against
the installed `qlever-server` on databox_dev; if it is refused, keep the
parameter and redact only.

**Task.** Files: `storage/qlever/base.py`: `SparqlClient.update`,
`SparqlClient._post`. Confirm first: `grep -n '"access-token"' lux_pipeline/storage/qlever/base.py`: one hit, in `params`. Test (`tests/test_refgraph.py`): `update` posts
with `Authorization: Bearer <token>` and no `access-token` parameter
(stub session). Must stay identical: the Qleverfile's text. Docs: `docs/modules.md`: `storage/qlever`. Not verifiable locally: on databox_dev, an update with the bearer
header is accepted by the installed `qlever-server` (a one-triple insert
and delete on a scratch index). If refused, keep the parameter, keep the
redaction, and say so in the PR. Size: ~5 lines. pipeline-configs: no change.

**Rotation, if Rob wants it:** a new token at every `QleverStorage.start()` (not when the server is already running); clients read `token()` from the file at each update.

### SEC9. The reference graph's port: loopback check

- **Ids:** `SEC9` (assessment security; finding QL-2, SUSPECTED)
- **Status:** Awaiting Rob's decision (no decision recorded): (1) someone checks on databox_dev and production which address `qlever-server` is bound to and whether the security group closes the port; (2) a non-loopback `refgraph_url`: warning (recommended) or refusal.
- **Priority:** 2
- **Source says it needs:** the servers' bind address checked first (`ss -ltnp | grep qlever`): if `qlever-server` binds loopback only, close the item with a line in `docs/refgraph.md` and no code. May share a PR with SEC8.

Finding QL-2 (M, **SUSPECTED**: the binary's bind behaviour was not
verified). A **fix**.

**Now.** `storage/qlever/base.py:348`: the Qleverfile's `[server]` (`qleverfile_text`, `:328`) has
`PORT = {self.port()}`, taken from `refgraph_url` (`port`, `:194`), and no bind
address.

**Problem.** If a native `qlever-server` listens on all interfaces (its
default, as far as the reviewer could tell offline), queries need no token,
and one query may run 600 s over a 900M-triple index. A build server
reachable from campus then has an open SPARQL endpoint and a trivial DoS.

**Proposed.** `lux refgraph check` reports a `refgraph_url` whose host is
not loopback as a warning. `docs/refgraph.md` says the port must be
firewalled. If qlever-control has a bind option, the Qleverfile sets
`127.0.0.1`.

**Benefit.** The exposure is either closed or stated where an operator
reads it.

**Risk: L.** No build output.

**Decision.** (1) Someone checks on databox_dev and production which
address `qlever-server` is bound to (`ss -ltnp`) and whether the security
group closes the port: that settles whether this is a finding. (2) A
non-loopback `refgraph_url`: warning or refusal? Recommend warning (a
QLever on another host is a legitimate layout).

**Task.**

**Files and symbols.** `storage/qlever/base.py`: `port`, `qleverfile_text`,
`is_local` (`:162`, added by #739: the URL's host is localhost, 127.0.0.1 or ::1; reuse it), `check` (`:491`).
`storage/qlever/refgraph.py`. `cli/refgraph.py` (`check`).
`web/settings.LOOPBACK` (the same three names).

**Confirm first.** `grep -n "PORT  *=" lux_pipeline/storage/qlever/base.py`: the port and no host. `qlever start --help` and qlever-control's Qleverfile keys on databox_dev: is there a bind or host option?

**Steps.**
1. Tests (`tests/test_refgraph.py`): the check reports a warning for
   `refgraph_url` `http://0.0.0.0:7019` and `http://build.example:7019`,
   none for `127.0.0.1`, `localhost`, `[::1]`.
2. The warning in the refgraph check.
3. If a bind option exists: set it in `qleverfile_text` when the URL's host
   is loopback; pin the text in a test.

**Must stay identical.** The Qleverfile for the default URL, apart from an
added bind line.

**Docs.** `docs/refgraph.md`: the port must not be reachable from other
machines.

**Not verifiable locally.** All of the binary's behaviour.

**Size.** ~15 lines, 2 files, 1 h. pipeline-configs: no change.

### SEC13. A feed item's id is checked before it is a line

- **Ids:** `SEC13` (assessment security; finding SC-2)
- **Status:** Approved by Rob (2026-12-25), as written: the id check, and ids outside the source's namespace skipped too, once a databox_dev harvest of each unit shows none exists. Not implemented (it was to follow #706, which is merged).
- **Priority:** 2
- **Source says it needs:** none (SEC6 is merged; it could have shared SEC6's PR). The namespace rule after the databox_dev count.

Finding SC-2 (L). A **fix**.

**Now.** Phase 1 writes ids raw (`process/base/harvester.py:741, 744`):
`fh.write(f"{r}\t{records[r]}\n")`. Phase 2 reads them back
(`_my_lines`, `:760`): `(ident, dt) = line.strip().split("\t")`, and applies them,
including `self.process_change("delete", ident, {}, dt)` (`:780`). An id
outside the namespace is kept whole (`uri.replace(self.namespace, "")`, `:518`).

**Problem.** A feed item id with a newline forges a line: a record the feed
never named is fetched, stored or deleted from that source's caches.

**Proposed.** `ASProtocol.process_items` (`:473`) skips (log, `continue`) an item
whose id has a control character, using `config.CONTROL_CHARS` (the rule
the identity resolver already applies).

**Benefit.** One id is one line.

**Risk: L.** Harvest only. No real id has a control character.

**Decision.** (1) Approve. (2) Should an id that does not start with the
source's namespace be skipped too? Recommend yes, after a databox_dev
harvest of each unit shows none exists; a unit whose ids are legitimately
elsewhere would lose them. (Rob: both, the second after the check.)

**Task.**

**Files and symbols.** `process/base/harvester.py`:
`ASProtocol.process_items`, the phase-1 writer (`_list_path("all")`),
`_my_lines`. `config.CONTROL_CHARS`.

**Confirm first.** `grep -n 'fh.write(f"{r}\\t' lux_pipeline/process/base/harvester.py`: two hits, ids written raw. `grep -n "CONTROL_CHARS" lux_pipeline/process/base/harvester.py`: no hit.

**Steps.**
1. Tests (`tests/test_harvester_protocols.py`): a page with three items,
   one id holding `\n` and one `\t`: both skipped with a warning each, the
   list file has one line. (Once the count allows the second part: an id
   outside the namespace is skipped.)
2. `process_items`: the check, `logger.warning`, `continue`.

**Must stay identical.** The phase-1 list for a feed of ordinary ids
(existing tests unchanged).

**Docs.** `docs/modules.md`: harvester.

**Not verifiable locally.** For the namespace rule: on databox_dev, count
ids outside each unit's namespace in the current `all_<name>_uris.txt`
files. Any non-zero count: report, do not add the rule.

**Size.** ~10 lines, 1 file, 45 min. pipeline-configs: no change.

### SEC14. `WmFetcher` says who it is

- **Ids:** `SEC14` (assessment security; finding F1 of the Wikipedia review)
- **Status:** Approved by Rob (2026-12-25), folded into DUP-3.2 (done: #756): no PR of its own. With `HttpClient` the base fetcher sends `USER_AGENT`, but `origin/network-clients` keeps a browser `user_agent` class attribute on `WmFetcher`; DUP-3.2 (done: #756)'s PR 2 (fetchers through `HttpClient`) deletes that override and carries this item's tests and the ten-record check. A one-line fix first only if a Wikimedia refetch is planned before then. Waits on DUP-3.2 (done: #756), which is not on main (PRs #641/#642 were merged into stacked branches and never reached main; how to land `origin/network-clients`, port or rewrite, is an open question to Rob).
- **Priority:** 2
- **Source says it needs:** DUP-3.2 (done: #756) (the one HTTP client), together with SEC18, SEC19 and SEC20 in its fetcher PR.

Finding F1 (M). A **fix**.

**Now.** `sources/wikimedia/fetcher.py:10-12`:
`self.session.headers["User-Agent"] = "Mozilla/5.0 (Macintosh; ...)
Chrome/148.0.0.0 Safari/537.36"`. The fetcher is disabled
(`self.enabled = False`); `lux refetch` turns it on.

**Problem.** Wikimedia's User-Agent policy asks for `<client>/<version>
(<contact>)` and names spoofed browser agents as grounds for blocking. An
identified client gets 200 requests a minute, a generic one 10. A block
would fall on Yale's addresses, which the Wikidata bot also uses.

**Proposed.** `WmFetcher` sets `process.base.downloader.USER_AGENT`, as
`WikidataApi` and the Japan harvester do.

**Benefit.** `lux refetch --source wikimedia` is within policy.

**Risk: L.** No build output (the datacache is filled from the dump). If
the API answered differently to a browser agent, refetched records could
differ: ten are compared on databox_dev.

**Decision.** Approve, which reverses the duplication list's "deliberate
difference to keep" for this fetcher; DUP-3.2 (done: #756)'s step 6 already says so, and
its note goes in the same PR.

**Task.**

**Files and symbols.** `sources/wikimedia/fetcher.py`: `WmFetcher.__init__`.
`process/base/downloader.USER_AGENT`. DUP-3.2 (done: #756)
(step 6, "Deliberate differences to keep").

**Confirm first.** `grep -rn "Mozilla" lux_pipeline`: one hit.

**Steps.**
1. Tests: `WmFetcher(config).session.headers["User-Agent"] == USER_AGENT`;
   in `tests/test_untrusted_input.py`, no line under `lux_pipeline/` sets a
   User-Agent beginning `Mozilla`.
2. The one line (or, inside DUP-3.2 (done: #756), delete the `user_agent` override). Remove the note about `WmFetcher` from DUP-3.2 (done: #756)'s step 6
   (it already says this fetcher is not a difference to keep).

**Must stay identical.** Nothing a build reads (the fetcher is disabled).

**Not verifiable locally.** On databox_dev: `lux refetch --source
wikimedia` for ten identifiers answers 200 and stores the same records as
the old agent did.

**Size.** 3 lines, 30 min. pipeline-configs: no change.

### SEC18. Fetch redirects stay on the site; a record has a size limit

- **Ids:** `SEC18` (assessment security; finding SC-3)
- **Status:** Approved by Rob (2026-12-25), amended, as a requirement of DUP-3.2 (done: #756) (no PR of its own). Waits on DUP-3.2 (done: #756) (not on main; how to land it is an open question to Rob).
- **Priority:** 2
- **Source says it needs:** inside DUP-3.2 (done: #756)'s PR (the `request()` and `read_response()` hooks do not exist before it); with SEC14, SEC19, SEC20. Whoever implements DUP-3.2 (done: #756) copies these steps into that PR.

Rob's amendment: (a) A redirect is followed when it stays on the same **registrable domain** (public suffix list), not only the same host, for the reason given for SEC6: a site's data may be served from a sibling host (`as.example.co.uk` to `data.example.co.uk`), while a bare suffix (`.co.uk`) never matches. Reuse SEC6's `site_of` (#706, `process/base/harvester.py:170`), moved beside `HttpClient` if DUP-3.2 (done: #756) needs it there; no second copy. BnF's second URL obeys the same rule. `allowed_hosts` only if the databox_dev check finds a live source that needs it. (b) `MAX_RECORD_BYTES` is **2 MiB** (2,097,152), not 32 MiB (Rob first said 1 MiB, then 2 MiB for large Wikidata entities). (c) The limit is on fetched **records** only (the `Fetcher`'s `read_response()`), never on `HttpClient` as a whole: downloads (`BaseDownloader`, `HttpTransfer`, rsync, S3) are not limited. Before merge, measure the largest stored record per fetching source on databox_dev; a live source with records over 2 MiB is reported to Rob before merge.

Finding SC-3 (L). A **fix**, inside DUP-3.2.

**Now.** `Fetcher.__init__` sets `self.allow_redirects = True`
(`process/base/fetcher.py:16`) and `fetch` calls
`self.session.get(url, allow_redirects=self.allow_redirects,
timeout=self.timeout)` (`:64`), storing what the final host returns.
`BnfFetcher` builds its second URL from the redirect:
`base = resp.history[-1].url ... url = base + "rdf.jsonld"`
(`sources/bnf/fetcher.py:77-81`). `resp.text` is read whole.

**Problem.** The configured host can send the fetcher, and the record it
stores, anywhere it can reach; nothing limits the size of what is stored.

**Proposed** (as amended above). In DUP-3.2 (done: #756)'s `request()` hook: follow a redirect only within the same
registrable domain, or to a host in an optional `allowed_hosts` list on the source (only if needed); read
at most `MAX_RECORD_BYTES` (2 MiB) of a record before giving up.
`BnfFetcher`'s second URL obeys the same rule.

**Benefit.** A fetched record comes from the site the configuration names.

**Risk: L.** `lux harvest`/`lux refetch` only. `id.loc.gov` and
`vocab.getty.edu` redirect within their own host (to be confirmed for each
live fetch host on databox_dev before merge).

**Task.**

**Files and symbols.** DUP-3.2 (done: #756)'s `HttpClient`. `process/base/fetcher.py`:
`Fetcher.fetch`, `allow_redirects`. `sources/bnf/fetcher.py`: the
`resp.history[-1].url` block. `process/base/harvester.py`: `site_of`.

**Confirm first.** On databox_dev: for each source with a `fetch` template
in pipeline-configs, `curl -sIL` one identifier and list the hosts in the
redirect chain. A chain that leaves its registrable domain: stop and report (that source
needs `allowed_hosts`). Also the largest stored record per fetching source (over 2 MiB: report to Rob).

**Steps.**
1. Tests (the client's tests, a stub session): a 302 to another site is not
   followed and the fetch fails with a logged reason; one to the same site
   is; a body over `MAX_RECORD_BYTES` (patch it small) is refused; BnF's
   second URL is refused when the redirect left the site; a download is not limited.
2. `request()`: `allow_redirects=False` and a loop that follows same-site
   `Location`s up to a small count.
3. `read_response()`: stream and count up to `MAX_RECORD_BYTES`.

**Must stay identical.** What is stored for a record whose fetch stays on
its site (compare ten refetched records per source on databox_dev).

**Docs.** `docs/modules.md`: fetcher.

**Not verifiable locally.** The redirect chains; the refetch comparison.

**Size.** ~30 lines within DUP-3.2.

### SEC19. Every HTTP call has a timeout

- **Ids:** `SEC19` (assessment security; finding SC-4). Its VIAF site is shared with `BUG38` (assessment bugs: the `oclc/fetcher.py` timeout; BUG38's redirect recursion is its own).
- **Status:** Approved by Rob (2026-12-25), as a requirement of DUP-3.2 (done: #756) (no separate five-line PR): a read timeout of **60 s** for every call that had none, i.e. DUP-3.2 (done: #756)'s default `(10, 60)` (connect 10 s), with no way to pass none. Calls that set their own keep it (the base `Fetcher`'s 5 s; SEC6's harvester timeouts). Waits on DUP-3.2 (done: #756) (not on main; how to land it is an open question to Rob).
- **Priority:** 2
- **Source says it needs:** inside DUP-3.2 (done: #756)'s PR, with SEC14, SEC18, SEC20.

Finding SC-4 (L). A **fix**, inside DUP-3.2 (done: #756) (already listed there
as a quality item; the security reason is new).

**Now.** No timeout at `sources/bnf/fetcher.py:73` (`resp =
requests.get(url)`), `sources/dnb/fetcher.py:29` (`resp =
requests.get(newurl)`), `sources/getty/fetcher.py:40` (`resp =
self.session.get(newurl)`), `sources/oclc/fetcher.py:17`
(`self.session.get(url, allow_redirects=False)`). (The two harvester
calls are done by SEC6, #706.) Found on main 2027-01-02 beyond the original list: `sources/artic/mapper.py:128`
(`requests.get(f'https://api.artic.edu/api/v1/assets/{doc}')` in `handle_documents`, a mapper calling the network, no timeout) and `process/utils/xpath_ops.py:266` (inside `if __name__ == "__main__":`, a test call). `get_wikidata_qid` moved into `sources/fast/mapper.py` (#748, BUG45 / M27); its `requests.get(endpoint, params=params)` (`:37`) has none either; fast is unconfigured.

**Problem.** One stalled host holds a harvest worker for ever; the harvest
task has no watchdog. It is the only way a remote host can stop a harvest
without an error.

**Proposed.** DUP-3.2 (done: #756)'s client gives every request a (connect, read) timeout
with no way to pass none.

**Benefit.** A dead host is an error after a bounded wait.

**Risk: L.** None to build output. A slow but live host could now time out:
the read timeout is generous (60 s).

**Decision.** Approve as a requirement of DUP-3.2. If DUP-3.2 (done: #756) is far off, the four
fetcher sites can take `timeout=` in a five-line PR now; recommend that
only if Rob does not expect DUP-3.2 (done: #756) within a month. **Overlap:** the VIAF site
(`oclc/fetcher.py:17`) is also half of BUG38 in the bugs fragment (its
other half is the redirect recursion); whichever is done first passes the
timeout there and the other drops it.

**Task.**

**Files and symbols.** `sources/bnf/fetcher.py` (`requests.get(url)`),
`sources/dnb/fetcher.py` (`requests.get(newurl)`),
`sources/getty/fetcher.py` (`self.session.get(newurl)`),
`sources/oclc/fetcher.py` (`self.session.get(url, allow_redirects=False)`); and the artic mapper site above.

**Confirm first.** `grep -rn "requests.get(\|session.get(\|session.post(\|requests.post(" lux_pipeline | grep -v "timeout="`: the sites with none (multi-line calls with `timeout=` on the next line are false hits). Compare with the list above; report any extra.

**Steps.**
1. Test (`tests/test_untrusted_input.py`): a source scan that fails when a
   `requests.get/post` or `session.get/post` call under `lux_pipeline/`
   (outside `sources/fast`, `old/`) has no `timeout=`; and, for DUP-3.2 (done: #756)'s
   client, that no call can pass `timeout=None`.
2. In DUP-3.2 (done: #756): the client's default (connect, read) pair.

**Must stay identical.** What a successful fetch stores.

**Docs.** None beyond DUP-3.2 (done: #756)'s.

**Size.** In DUP-3.2 (done: #756); or 5 lines, 4 files, 30 min.

#### The same item in assessment 2026-12-25, bugs: BUG38. VIAF fetcher: no timeout, unbounded redirect recursion

- **Ids:** `BUG38` (assessment bugs); overlaps `SEC19` (assessment security: the missing timeout)
- **Status:** Approved by Rob (2026-12-26), not implemented. Folded into DUP-3.2 (done: #756)'s fetcher PR with the other network items (SEC14, SEC18, SEC19, SEC20): the timeout is SEC19's, the redirect loop is fixed there too. DUP-3.2 (done: #756) (one `HttpClient`) is not on main.
- **Priority:** 3
- **Source says it needs:** DUP-3.2 (done: #756) (`HttpClient`), which will replace this code; Rob's VIAF decision (VIAF's place in the build is open).

**Overlap:** the missing timeout at `:17` is also one of SEC19's four sites; it is passed once, by whichever is done first. The redirect recursion is this item's alone.

**Now.** `sources/oclc/fetcher.py:17` `self.session.get(url, allow_redirects=False)`; `:33` `return self.fetch(newid)` for a `directto` record; `:55` `new = self.fetch(newid)` for a 3xx, guarded only by `newid == identifier` (`:51`).

**Problem.** A hung connection blocks a worker for ever. A -> B -> A recurses to RecursionError, which the acquirer reports as a failed record.

**Proposed.** `timeout=self.timeout` as the base fetcher passes (`process/base/fetcher.py:64`); a `seen` set carried through the recursion, None on a repeat.

**Benefit.** A bad response costs one record, quickly.

**Risk: L.** Fetch path, failures only.

**Steps.**
1. Tests (`tests/test_viaf_fetcher.py`, stub session): the `get` is called with `timeout`. A redirects to B and B to A: None, two requests (today RecursionError). A `directto` record naming itself: None. A single redirect: the target's record, the networkmap entry as today.
2. Pass the timeout; a `seen` set as an optional argument of `fetch`, defaulting to None.

**Must stay identical.** Successful fetches and single redirects.

**Docs.** None.

**Not verifiable locally.** One live fetch of a known redirected VIAF id.

**Size.** 8 lines + tests.

### SEC20. The base `Fetcher` names itself and retries

- **Ids:** `SEC20` (assessment security; finding F3 of the Wikipedia review)
- **Status:** Approved by Rob (2026-12-25), as a requirement of DUP-3.2 (done: #756), done **together with SEC14, SEC18 and SEC19** (the network items) in DUP-3.2 (done: #756)'s fetcher PR. The non-JSON rule as recommended: yes, after the count on databox_dev. Waits on DUP-3.2 (done: #756) (not on main; how to land it is an open question to Rob).
- **Priority:** 2
- **Source says it needs:** inside DUP-3.2 (done: #756)'s PR; SEC22's `MAX_WAIT` (done, #715) for the ceiling.

Finding F3 (L). A **fix**, inside DUP-3.2.

**Now.** `Fetcher.__init__` (`process/base/fetcher.py:11-22`):
`self.headers = config.get('fetch_headers', {'Accept-Encoding':
'gzip,deflate'})`, so the session sends `python-requests/x`;
`self.timeout = 5`; one attempt. A non-JSON body is stored whole:
`data = {"value": resp.text, "ct": ct}` (`:79-83`).

**Problem.** Wikimedia answers 403 to generic agents and other hosts
throttle them (Wikipedia refuses python-requests' User-Agent today); 5 s is short for LC and Getty under load, so a slow answer
is recorded as a failure; there is no retry; an HTML error page is stored
as the record. Every per-record fetcher inherits this.

**Proposed.** In DUP-3.2 (done: #756)'s client: `USER_AGENT` on the session by default
(`fetch_headers` still overrides); the timeout as a (connect, read) pair;
`ask()` with a small number of retries and a ceiling on any server-given
wait (SEC22's `MAX_WAIT`); a non-JSON, non-RDF body is an error, not a
record.

**Benefit.** `lux refetch` behaves like a polite, identified client.

**Risk: L.** Fetch only. Changing what a non-JSON answer stores alters the
datacache row for such identifiers: the PR lists how many rows today have
the `{"value", "ct"}` shape per source.

**Task.**

**Files and symbols.** `process/base/fetcher.py`: `Fetcher.__init__`
(`headers`, `timeout`, `session`), `fetch` (the non-JSON branch).
`process/base/downloader.USER_AGENT`. `process/network/wikidata.py`:
`WikidataApi` (the retry loop to share).

**Confirm first.** `grep -n "User-Agent\|USER_AGENT" lux_pipeline/process/base/fetcher.py`: no hit. On databox_dev, per source: `select count(*) from <datacache> where data ? 'ct' and data ? 'value'` (rows stored from a non-JSON answer). Report the counts before applying the non-JSON rule.

**Steps.**
1. Tests (the client's tests): the session's `User-Agent` is `USER_AGENT`
   unless `fetch_headers` sets one; the timeout is a pair; a 503 then a 200
   returns the 200 after one retry; a `Retry-After` above `MAX_WAIT` waits
   `MAX_WAIT` (stub `time.sleep`). The non-JSON rule: an
   HTML body is a failed fetch, not a record.
2. The client's defaults and `ask()`.

**Must stay identical.** What a JSON answer stores.

**Docs.** `docs/modules.md`: fetcher.

**Not verifiable locally.** The counts; a refetch of ten records per source.

**Size.** ~25 lines within DUP-3.2.

### SEC25. `FileUploader.directory()` checks its path

- **Ids:** `SEC25` (assessment security; finding UP-1)
- **Status:** Approved by Rob (2026-12-25), as written. Not implemented; it waited on SEC2, which is merged (#712), so it can start.
- **Priority:** 3
- **Source says it needs:** SEC2 merged (met: `Transfer.path_problem` is on `process/network/base.py:83`).

Finding UP-1 (L). A **fix**.

**Now.** `FileUploader.record_problems` (`process/base/uploader.py:591-598`)
refuses a `path` that is absolute or has `..`. `directory()` (`:607-616`)
does not: `return os.path.join(base, self.record.get("path") or "")`.
`DIRECTORIES` (`:111`) includes `indexes_dir` (which holds `refgraph/access_token`)
and `log_dir`.

**Problem.** A record that did not pass through `record_problems` can send
files from outside the directory it names. No live record does.

**Proposed.** Both call SEC2's `Transfer.path_problem`; `directory()`
raises.

**Benefit.** The rule holds where the path is used, not only where the
record is checked.

**Risk: L.** None.

**Task.**

**Files and symbols.** `process/base/uploader.py`:
`FileUploader.record_problems`, `FileUploader.directory`, `DIRECTORIES`.
`process/network/base.py`: `Transfer.path_problem`.

**Confirm first.** `grep -n '".." in path.split' lux_pipeline/process/base/uploader.py`: one hit, in `record_problems` only.

**Steps.**
1. Tests (`tests/test_uploads.py`): `FileUploader.directory()` raises for
   `path: "../x"` and `"/abs"` on a record that never went through
   `record_problems`; `record_problems` still reports both.
2. `record_problems` uses `path_problem` for its rule (its message may
   change: update the test that pins it); `directory()` calls it and raises
   `ValueError`.

**Must stay identical.** What `FileUploader` sends for every live upload
record (`tests/test_uploads.py`, `test_s3_upload.py`).

**Docs.** `docs/modules.md`: uploaders.

**Size.** ~8 lines, 1 file, 30 min. pipeline-configs: no change.

### SEC36 (remainder). The `google_sheet_id.txt` fallback goes

- **Ids:** `SEC36` (assessment security; finding SH-2)
- **Status:** Approved by Rob (2026-12-25): "(2) the `data_dir` fallbacks (`token.json`, `credentials.json`, `google_sheet_id.txt`) go, after `ls` on both build servers shows what is still there (moved first if so)." The first two went in #737; the sheet-id fallback was held because #723 edited the same test (#723 is now merged). Not implemented.
- **Priority:** 3
- **Source says it needs:** the production build server checked (databox_dev has none of the three files in `data_dir`, and its `~/.lux/google-token.json` is 0600): `ls -l ~/.lux/ $LUX_GOOGLE_SERVICE_ACCOUNT` and `ls <data_dir>/{token.json,credentials.json,google_sheet_id.txt}`, reported to Rob; once #737 is deployed the Google files must be in `~/.lux` at 0600 or Sheets reads fail.

**Now.** `process/sheets.py` still reads the sheet id from `<data_dir>/google_sheet_id.txt` when `LUX_GOOGLE_SHEET_ID` is not set (`:373`, with a warning; docstrings `:34-35`, `:343`; the label at `:366`).

**Problem.** Old paths kept working against the no-legacy-paths rule.

**Steps.** Test (the sheets client's tests): a `data_dir/google_sheet_id.txt` alone gives no sheet id. Remove the fallback, its warning and its docstring lines. Docs: `docs/artifacts.md`, `env.template`, `docs/data-files.md` (the file no longer read). pipeline-configs: no change.

### SEC37 (remainder). A readable `.env` holding a secret is refused

- **Ids:** `SEC37` (assessment security; finding EN-1)
- **Status:** Approved by Rob (2026-12-25), as recommended: "warn now; refuse once the build servers' files are checked (`ls -l ~/.lux/*.env`)". The warning is done (#730); the refusal waits on the check of both build servers' `.env` permissions (the production one cannot be seen from the agents' machine).
- **Priority:** 3
- **Source says it needs:** `ls -l ~/.lux/*.env` on both build servers, reported to Rob.

**Now.** `EnvFile.warning()` (`environment.py:85`) reports a group/other-readable `.env` that sets a key ending `PASSWORD`, `TOKEN` or `DSN`; `EnvFile.problem` refuses only another owner or group/other-writable.

**Proposed.** Once the servers' files are 0600: such a file is refused (the warning becomes part of `problem()`), with the `chmod 600` to run. Tests in `tests/test_env_settings.py` change from one warning to a refusal. Docs: `env.template`, `docs/install.md` (ask Rob before editing it).

### SEC42 (remainder). ORCID's fetch template over https

- **Ids:** `SEC42` (assessment security; open since the 2026-11 scan)
- **Status:** Awaiting Rob's decision. SEC42 was approved (2026-12-25) with a check first: a template whose host does not upgrade, or answers differently, is reported to Rob and left as it is. ORCID was reported: over https it answers 403 to the pipeline's request, as http does, so pipeline-configs #92 leaves `orcid.json` on `http://orcid.org/{identifier}`. Proposed small item (question to Rob): ORCID's fetcher sends `Accept: application/xml` (then orcid.org redirects to pub.orcid.org/v3.0) and uses https; DUP-3.2 (done: #756) brings the User-Agent.
- **Priority:** 3
- **Source says it needs:** pipeline-configs #92 (the other four templates) open; a pipeline-configs companion for the ORCID template.

ORCID's refetch is probably broken today (403 without the `Accept` header). The fix is in `sources/orcid/` (its fetcher's headers) plus the template in pipeline-configs `subs/sources_cache/orcid.json`, checked with `lux config check` (the SEC42 warning then no longer fires for it). Not verifiable locally: `lux refetch` of three ORCID records on databox_dev returns the same records over https.

### SEC45. An LMDB input is documented as trusted

- **Ids:** `SEC45` (assessment security; finding SC-10)
- **Status:** Awaiting Rob's decision (no decision recorded): approve the sentence (recommended), or close SC-10 with no change.
- **Priority:** 3
- **Source says it needs:** none.

Finding SC-10 (L; a note).

**Now.** `Loader._lmdb_env` (`process/base/loader.py:447-452`):
`lmdb.open(path, max_dbs=3, readonly=True, lock=False)`; the sniffer opens
one the same way (`process/utils/sniff.py:576`).

**Problem.** LMDB does not validate a file: a corrupt or crafted one can
crash the worker with a segfault, not an exception. Only LUX makes these
files (`lux export --format lmdb`), and loading one is deliberate.

**Proposed.** One sentence in `docs/modules.md` (loader, containers): an
`lmdb` container is opened as it is (LMDB does not validate a file, and a damaged one can crash the worker); load only stores made by `lux export --format lmdb`; never load one from outside.

**Risk: L.** None. **Benefit.** The assumption is written down.

**Task.** Confirm first: `grep -n "lmdb" docs/modules.md | head`: where LMDB inputs are described (no such sentence on main 2027-01-02). Must stay identical: all code. Size: 2 lines of documentation.

### SEC5 (decision 2). A record key outside `KEY_RE` refused when the configuration is read

- **Ids:** `SEC5` (assessment security; finding SW-2), its decision 2
- **Status:** Awaiting Rob's decision: Rob approved SEC5 (2026-12-25) with "Decision 2 (refusing such keys at load) is not part of it." The first half of the recommendation is on main: `lux config check` reports a key failing `KEY_RE` as an error (`ConfigRecords.validate`, `config_store.py:191`, reached from `FsCache.check`).
- **Priority:** unset (SEC5 was priority 1)
- **Source says it needs:** the live configuration checking clean first.

From SEC5: "(2) Separately: should `Config` refuse a record whose key fails
`KEY_RE` at read? It closes the class of problem (SEC27 is the same class)
but a configuration with an odd key stops loading. Recommend: an error in
`lux config check` first, a refusal at load only after the live
configuration checks clean; not in this item."
