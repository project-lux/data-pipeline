# databox_dev: the installation (2026-12-14)

The dev box as it was installed on 2026-12-14 and 15, for whoever runs
it: where things are, what is set on this machine only, and what had to be
put there by hand. [install.md](install.md) is the general guide; this is
the only note for this machine. It is the state at the end of the install
and has not been checked against the box since. The problems the install
found that are still open are in `docs/reviews/outstanding.md` (`DEV-…`).

## Where things are

| | |
|---|---|
| Machine | `databox_dev` (ip-10-5-34-67): 16 cores, 62 GB RAM, one 1.9 TB filesystem |
| Python | 3.12, `~/lux/ENV` |
| data-pipeline | `~/lux/dev/data-pipeline` |
| pipeline-configs | `~/lux/pipeline/pipeline-configs` |
| Data (`input`, `files`, `indexes`, `logs`, `temp`) | `~/lux/pipeline` |
| `.env` | `~/.lux/.env`; `LUX_LOCAL_CONFIG=local`, so local overrides are in `~/lux/pipeline/local` |
| Postgres | 16, the systemd unit `postgresql@16-main`; database `rs2668` |
| Updating both checkouts | `~/lux/update.sh` |

## Set on this machine only

Local overrides (`lux config set ... --local`), not in pipeline-configs:

* **wikimedia** reads a dated dump directory, because the mirror's
  `commonswiki/latest/` kept links to the previous dump's parts and
  `rsync -L` stops on them (exit 23, nothing copied):

      lux config set wikimedia rsync.source rsync://dumps.wikimedia.your.org/wikimedia-dumps/commonswiki/20261201/ --local
      lux config set wikimedia rsync.include '["commonswiki-20261201-pages-articles-multistream[0-9]*.xml-p*.bz2"]' --local
      lux config set wikimedia rsync.delete true --local

  `delete` because the dated names change every month: without it the next
  month's parts would sit beside these and the loader would read both. A
  newer dump means writing all three again with its date.
* **viaf** is disabled (`lux config set viaf disabled true --local`):
  its download answers 403, and a configured source that was never loaded
  blocks the build through its `reconcile_id` index.

`LUX_MAX_WORKERS` is not set: a command with no `--max-workers` uses 13
(cpus - 3).

## Put there by hand

* `~/.lux/google-token.json`: the Google sign-in the `google_sheets`
  artifact needs (Rob, 2026-12-15). Without it `google_sheets`,
  `entity_judgments`, `record_fixes` and `rule_tables` cannot be made and
  the build is blocked.
* `~/lux/pipeline/files/sameAs/matches-llm.csv`, copied from the build
  server for `llm_matches`. pipeline-configs has since replaced
  `llm_matches` with `ai_links` ([ai-artifacts.md](ai-artifacts.md)),
  which needs `LUX_CHAI_DSN` or a dump read with `--read` instead.

## Not loaded

VIAF (`https://viaf.org/api/download/files` answers 403) and BNE (every
`www.bne.es/media/datosgob/...-JSON.zip` answers 403) could not be
downloaded; wikipedia has no download URL and was not needed; pleiades is
disabled in pipeline-configs until its loader streams the file (below).

## Postgres and memory

`postgresql@16-main` has `OOMPolicy=stop`: when the kernel's OOM killer
takes one Postgres process, systemd stops the whole server, every worker
dies (`BrokenProcessPool`, or `server closed the connection unexpectedly`
in all of them), and it does not start again by itself: `sudo systemctl
start postgresql@16-main`, once the stop has finished. It happened twice
during the install; the second was the `graph` container parsing
pleiades' 1.87 GB file in all 12 workers at once (about 10 GB each).

## What the loads took

| Source | Workers | Time | Records |
|---|---|---|---|
| wikidata (156 GB dump) | 16 | 6 h 16 min; one slice alone 3 h 8 min (gzip decompression bounds it, not Postgres) | ~112M in the datacache; `wikidata.reconcile_id` 28,776,094 entries |
| wikimedia (138 parts, 131 GB) | 12 | 4 h 30 min | 81,418,227 |
| orcid (24 shards) | 16 | 79 min | ~5.7M |
| ils | 12 | 49 min | 40,418,422 (82 GB) |
| bnf | 8 | 21 min | 2,880,472 |
| ypm (its export) | | 5 min | ~2.7M |
| gbif (its export) | 4 | 2 min | ~462k |
| aat, ulan, tgn (their exports) | | 4 min together | 59,602 / ~410k / ~3.0M |
| geonames, ror | | 3 min together | ~13.5M / ~149k |
| lcdgt | 2 | seconds | 2,571 |

Every artifact was then made in about 45 minutes (`lux artifact --stale`).
Disk after the loads and the artifacts: 1.1 TB used, 895 GB free; Postgres
625 GB (wikidata 233, orcid 124, wikimedia 104, ils 82). The downloaded
dumps that can go if space runs short: wikidata 146 GB, wikimedia 123 GB,
orcid 59 GB, yul 16 GB.

To run one failed slice of a load again without the others (wikidata's
slice 7 here), give it the failed run's own directory name under another
parent, so its index rows complete the same set:

    lux load --source wikidata --max-workers 16 --my-worker 7 --prefix ~/lux/pipeline/logs/retry/load-2026-12-15-055057
