# Security: what is trusted, where the credentials are

What a record from outside can and cannot make the pipeline do, where each
credential lives and where it goes, and what has been checked and found
sound. The web UI's own rules (token, CSRF, the areas) are in
[web.md](web.md); the Wikidata uploads' signing in
[wikidata-ids.md](wikidata-ids.md).

## What is trusted

Trusted: the configuration (pipeline-configs and the machine's `.env` and
local overrides), which alone names download URLs, mirrors, S3 prefixes and
`*Class` paths; the dumps it names (decompressed as they are, with no size
limit); an LMDB input (the `lmdb` container), opened as it is, which only
`lux export --format lmdb` makes; the machine's own AWS credentials.

Not trusted: a record. A record is a dump line, a harvested or fetched
document, a Sheet row or a chai row, and what it controls is its identifier
and its `equivalent` URIs. A build never goes to the network
(`allow_network: false` in the live system record, read by
`Fetcher.__init__`), so in `lux build` a record's URIs reach the caches, the
indexes and the idmap, never a socket.

## What a record can do

| What | How far | Bounded by |
|---|---|---|
| **Become identity.** `equivalent: [<another source's URI>]` is an assertion identify reads; with no different-from against it the two are one entity under a published YUID. | By design for an authority or a unit. A Sheet row or a chai `sameAs` row does the same with fewer checks. | the differents artifacts; `maxShrink` / `maxGrowth` on artifact files; chai `sameAs` rows must name canonical records, with `minConfidence` |
| **Put LUX's id on the wrong Wikidata item.** A wrong Q-id in `equivalent` puts it in the next plan. | The value is always an idmap-minted YUID: a record chooses neither value nor property. | `maxChange` (0.25) and the review kinds; plan rows validated; plans signed; a `--file` plan checked against the latest pointer's machine; the S3 bucket policy |
| **Reach the network, in a harvest.** The feed chooses every page URL; the answer is stored as a page. A fetched authority can redirect the fetcher off its host; a stalled host holds a worker. | `lux harvest`, `lux refetch` only. | the feed walk stays on the feed's registrable domain, with timeouts; a fetch's redirects and timeouts are not bounded |
| **Write outside `dumps_dir`.** An S3 key with `..` under a synced prefix. | Needs write access to a Yale bucket. | `Transfer.path_problem` |
| **Forge a harvest line.** A feed item id with a newline is two identifiers in the phase-1 list. | That feed's own source. | nothing |
| **Cost.** Many `equivalent`s are that many cache reads; a decompression bomb in a dump takes one worker's memory; a download can be larger than the disk. | One run. | the collector's `done` set; the Wikidata client obeys `Retry-After` for an hour at most; the crawl has no cap |

What it cannot do: execute code (no `eval`, `pickle`, `yaml.load` or shell
on record data), write SQL, write to S3 or Wikidata directly, read a
credential, name a file outside its cache (the filesystem cache turns `/`
into `___`; the Postgres caches refuse control characters), expand an XML
entity (everything from outside goes through `process/utils/safe_xml`), or
delete a YUID. Archives are read in place, never extracted to disk.

## Credentials

Where each secret is read from and where it goes. No value is ever in the
configuration records or the repository.

| Secret | Read from | Sent to | Protection | In argv, env or logs |
|---|---|---|---|---|
| Postgres password, `LUX_PG_PASSWORD` | the `.env` (`./.env`, then `~/.lux/default.env`) | psycopg2 | written 0600 (`write_private`); refused if another user owns it or group/other can write it; a group/other-readable `.env` holding a `*PASSWORD`, `*TOKEN` or `*DSN` key is warned about once | not argv; inherited by every child process and Ray worker; never logged; `lux config show` and the web show a `password` key as `***` (`config_schema.SECRET_KEYS`) |
| chai DSN, `LUX_CHAI_DSN` | the `.env` | chai's Postgres | as the `.env` | an AI artifact's `made_from` keeps the variable's name only |
| QLever access token | `<refgraph_dir>/access_token` and the Qleverfile, both 0600, made by `lux initialize` for a local graph | the local `qlever-server` | 0600 files | `qlever-server -a <token>` shows in `ps`; logged as `***`; a URL parameter on every update |
| AWS credentials | boto3's chain, or the profile `LUX_AWS_PROFILE` names | S3 | `~/.aws` or the instance role | the method only, at info |
| Wikidata bot password | `~/.lux/wikidata-bot.json` | `www.wikidata.org/w/api.php`, in a POST body | refused unless private (`check_private`) | no |
| Upload signing keys | `~/.lux/keys/<upload>.key` (idmap backups: `<upload>.<machine alias>.key`), 0600 | nowhere: an HMAC over what is uploaded | made by the signing machine, copied by hand to those that check | no |
| Google OAuth client, user token, service-account key | `~/.lux/google-*.json`; `LUX_GOOGLE_SERVICE_ACCOUNT` | Google OAuth, Sheets v4 (read-only scope) | each refused unless private (`check_private`) | the account's email, at info |
| Web UI token | `lux serve --token`, `LUX_WEB_TOKEN` | the browser | none when absent on loopback | in `ps`; `?token=` in URLs and the access log; handed to every run the web starts |
| Machine alias, idmap update token, hostname | the `.env`, the idmap | the S3 pointer `latest-<map>.json` | not secrets: the alias is all that tells machines apart | in the pointer |

## Checked and found sound

Reviewed on 2026-12-25:

- Web: authentication and CSRF on every route that changes anything; XSS
  (autoescape, `|tojson`, a CSP, no `innerHTML`); path traversal in runs,
  timing, config keys and artifact names; no route fetches a URL from a form.
- The `.env` ownership rules.
- SQL: every record, idmap, CLI and manifest value is bound; table names pass
  `StoreName` at load; no `pg_dump` or `psql` is run.
- Archives are never extracted; all outside XML goes through `safe_xml`.
- Every subprocess is a list argv: no `os.system` or `shell=True` in
  `lux_pipeline`.
- `HttpTransfer` verifies TLS and checksums; boto3 uses the machine's
  credential chain and deletes nothing.
- Wikidata edits carry `assert=bot`, `maxlag` and `baserevid`; the Sheets
  scope is read-only.
- Ray's and multiprocessing's pickle transport run on a private cluster
  (docs/modules.md, `process/tasks/_task_manager.py`).
- The repository makes no LLM calls: `artifacts/ai.py` reads rows chai-engine
  wrote to its own Postgres (`LUX_CHAI_DSN`).
