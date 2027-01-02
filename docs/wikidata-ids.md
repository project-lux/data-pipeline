# LUX identifiers on Wikidata

Wikidata items carry the LUX record they are as *Yale LUX ID*
([P13591](https://www.wikidata.org/wiki/Property:P13591)), `<slug>/<uuid>`.
The first upload, in 2025, added 1.24 million and nothing has updated them
since, so some name records LUX no longer has. Two uploads keep them right
(`lux_pipeline/sources/wikidata/uploader.py`):

* `wikidata_ids_plan` (`LuxIdPlanner`), on the production machine: works
  out what should change, writes the plan, and publishes it to S3. It runs
  after each `lux update` (`after: update`), or by hand.
* `wikidata_ids` (`LuxIdUploader`), anywhere with the bot's credentials (a
  small machine of its own): takes the latest published plan and makes its
  edits, through a transfer (`WikidataTransfer`,
  `lux_pipeline/process/network/wikidata.py`). It needs no idmap, no
  Postgres and no build, so production can shut down while it runs.

Nobody reviews a daily plan before it goes; `maxChange` refuses one that
changes too much, and `review.tsv` lists what a person should look at.
Both records are in pipeline-configs `subs/uploads_cache/`, disabled, and
each is switched on only on its own machine (a local override):

```json
{
    "name": "wikidata_ids_plan",
    "type": "upload",
    "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdPlanner",
    "dest": "s3://yale-lux-data/wikidata/{machine}/",
    "after": "update",
    "maxChange": 0.25,
    "disabled": true
}
{
    "name": "wikidata_ids",
    "type": "upload",
    "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader",
    "dest": "https://www.wikidata.org/",
    "plans": "s3://yale-lux-data/wikidata/prod/",
    "perMinute": 60,
    "disabled": true
}
```

## Making a plan

Only on the production machine: YUIDs are random, so another machine's idmap
gives identifiers that exist nowhere else. The command refuses unless that
machine's `.env` names the map LUX is published from:

```
LUX_CANONICAL_IDMAP=idmap
```

Never set it on another machine, or copy a `.env` that has it. A value in
the shared system record does not count.

What the bot has done is the `wikidata_lux_id_edits` artifact
(`BotEdits`, `lux_pipeline/artifacts/wikidata.py`): each of the bot's
edits to P13591, from its accounts' contributions on Wikidata (`users`:
YaleLuxBot, and Kkdavis14, its operator's own, which it ran as on 2 and 3
June 2025, before it was approved). Without it an
identifier a person removed cannot be told from one never added, so it is
required. No build reads it, so its record is disabled in pipeline-configs;
switch it on for this machine and make it once:

```
lux config set wikidata_lux_id_edits disabled false --local
lux artifact --type wikidata_lux_id_edits
```

The first make reads the whole history, 1.2 million edits at 500 a request.
Wikidata allows 10 requests a minute (about four hours) to a client that
does not say who to contact, and 200 to one whose User-Agent gives an
address or a URL: the record's `userAgent`, with `perMinute` to match. Its
`api` may only be https on `wikidata.org` or a subdomain (`test.wikidata.org`):
`lux config check` and the make refuse any other. It is
only needed once anywhere: a file made on another machine is published with
`lux artifact --type wikidata_lux_id_edits --from-file PATH`. After that
only newer edits are asked for, which each plan does before it starts.

Then switch the planner on here; each `lux update` runs it after its
export step (`<update>/upload-export`). By hand, when a build is finished
and is what LUX serves:

```
lux config set wikidata_ids_plan disabled false --local
lux upload --type wikidata_ids_plan
```

It reads the idmap's snapshot (made again first when an update has changed
the map since), asks the merged recordcache which records exist, and asks
Wikidata's query service for every P13591 statement (two queries, seconds
each). By hand it refuses while a build is running (`--force`), and
`lux upload --all` leaves it out.

## What it writes

In `<data_dir>/wikidata_ids/plan-<UTC time>/`:

* `plan.tsv`: `item`, `action`, `old`, `new`, `reason`.

  | Action | Reason | |
  |---|---|---|
  | `add` | `new` | The item is in a LUX record and has no LUX ID. |
  | `replace` | `dead` | Its ID names a record LUX no longer has. |
  | `replace` | `other_record` | Its ID, which the bot uploaded, names another record. |
  | `remove` | `dead`, `other_record` | The same, where there is no right ID to put in its place. |
  | `remove` | `unlinked` | Only with `--remove-unlinked` (below). |
  | `replace`, `remove` | `same_class` | Its ID, which the bot uploaded, is one of two records of one class (below). |

* `review.tsv`: items for a person, with what is on the item, what LUX has,
  and where else those IDs were uploaded to or are now. Several of these are
  corrections made by hand on Wikidata, which may be mistakes in LUX to put
  right (the curators' sheet, *Same As* / *Different From*).

  | Kind | |
  |---|---|
  | `removed_since_upload` | The bot gave it an ID and it has none now: never put back. |
  | `added_by_hand` | It has the ID of a live record LUX does not have it in, which the bot did not upload: left alone. |
  | `deprecated` | The ID LUX would give is on the item, marked deprecated. |
  | `same_class` | The item is in two LUX records of one class: they are one thing LUX has not merged, often two items since merged on Wikidata. Neither is listed until that is fixed. |
  | `shared_record` | Another item is in the item's LUX record too: LUX merged several things into one (Lorraine, Alsace and Champagne in one concept), or Wikidata has one thing twice (a town and its settlement). Nothing of that record's class changes on any of those items until that is decided; the rows of one record (`in_lux`) are its group. |
  | `malformed` | It has a value that is not a LUX ID. |

* `plan.json`: the counts, `unlinked` among them (below), and `files`:
  `plan.tsv`'s md5, size and rows. `over_limit` is true, and the command
  fails without publishing it, when more than the record's `maxChange`
  (0.25) of the values on Wikidata would be replaced or removed.
* `signature.json`: the plan signed with the planner record's key,
  `~/.lux/keys/wikidata_ids_plan.key`: an HMAC-SHA256 over the SHA-256 of
  every file in the directory, the directory's name, the idmap's update
  token, the key's name and the signature's version. The key is made,
  readable by its owner alone, the first time a plan is signed (a warning
  in the log says so), and read before anything else, so a key that cannot
  be read stops the command before Wikidata is read; the sending machine
  needs a copy (below). A plan made before plans were signed is signed
  when it is sent again with `--file` (a warning says so: check it is one
  this machine made).

The directory is then sent to `<dest>plan-<time>/`, `plan.json` last, and
`<dest>latest-plan.json` is pointed at it: the plan's name and URL, when it
was made, the idmap's update token and its rows. The newest `keep` (7)
plans are kept here, the older ones removed. A plan whose sending failed is
sent again, as it is, with `lux upload --type wikidata_ids_plan --file
<data_dir>/wikidata_ids/plan-<time>`.

An ID the bot uploaded is *wrong* when its record is gone, when LUX has
another item for that record, or when LUX has another record of that class
for the item. Where there is none of these it is *unlinked*: LUX has the
record but nothing that joins it to Wikidata any more. Most were joined
through VIAF, which is no longer a source because it brought in many errors,
so some are wrong and nothing here can say which. The first plan
(2026-12-22) had about 200,000, too many to review. They are left alone and
counted; to remove them all:

```
lux upload --type wikidata_ids_plan --remove-unlinked
```

An item merged into another on Wikidata is followed to the one it is now,
where that one has a LUX ID. Several items in one LUX record get none of it
(`shared_record`): LUX merged things that are not one, or Wikidata has one
thing twice, and that is decided before anything is sent.

An item in LUX records of different classes (a person, and the concept of
them as a subject) gets the ID of each, and each class is settled by itself:
a person's ID removed by hand does not hold back the concept's. The class is
the first part of the ID, so a Type and a Material are both `concept`.

## Sending a plan

```
lux upload --type wikidata_ids --limit 30
```

reads `latest-plan.json` in `plans`, copies that plan to
`<data_dir>/wikidata_ids/incoming/<pid>/<plan>/` (one directory a run),
checks it there and only then
moves it to `<data_dir>/wikidata_ids/fetched/<plan>/` (the last two are
kept; a plan that fails a check is removed, and never counts as one of
them), and sends it only whole: `plan.tsv` must be the file `plan.json`
describes, the pointer's token the plan's, and the plan not over
`maxChange`. What it reads from the bucket is checked before it is used:

* the pointer must name a plan directory (`plan-<YYYYMMDD>T<HHMMSS>Z`)
  directly below `plans`, and nothing is copied otherwise;
* the plan must not be older than the newest signed one this machine has
  checked (kept in `<data_dir>/wikidata_ids/sender.json`): a pointer turned
  back to an old plan is refused, so an old plan is never sent again. An
  unsigned plan sent with `--allow-unsigned` never becomes that mark, so
  a forged name cannot keep the real plans after it out. Do not delete
  `sender.json` to clear an error without looking at what the pointer
  names: without it the latest plan is taken as new, whatever it is;
* every row of `plan.tsv` must be one the planner writes: five cells, an
  item (`Q123`), `add`, `replace` or `remove`, and LUX IDs
  (`<slug>/<uuid>`) where the action has them, empty where it has none;
  the first that is not stops the run, naming its line;
* the plan must be signed (`signature.json`) as it is, for the pointer's
  token, with the planner record's key (`wikidata_ids_plan`, its record
  disabled on this machine but there), and hold no file the signature does
  not list. This is checked first, before any of its files is read. A
  wrong signature is always refused; an unsigned plan (one published
  before plans were signed) is sent only with `--allow-unsigned`.

Only the production machine can write below `plans` (the bucket's policy:
only its role may write `wikidata/prod/`), and only it holds the key, so a
plan from another idmap neither lands there nor passes the signature. Before each turn of 500
items the pointer is read again, and once a newer plan is there the run
stops: the next run takes that one, and what this one made is `done` in it.
A plan all sent (every upload arrived, without `--limit`) is marked so in
`sender.json` (never in the plan's directory: whatever is there came from
the bucket), and a run that finds the latest plan sent says so and does
nothing more, copying nothing; with `--remove` it sends one whose removals
were left out.

The bot logs in with a bot password (Special:BotPasswords, the "Edit
existing pages" grant), kept in `~/.lux/wikidata-bot.json` and readable by
its owner alone; the command refuses if others can read it:

```
{"username": "YaleLuxBot@lux", "password": "..."}
chmod 600 ~/.lux/wikidata-bot.json
```

Before fetching the plan it logs in and checks the account has the `bot`
and `edit` rights.

* `--limit N` makes only the first N edits, whole items: a small run to
  look at on Wikidata before the rest.
* `--dry-run` rehearses the send against Wikidata as it is now: it fetches
  and checks the plan as a send does, reads each item and decides each row
  the same way, but logs in to nothing and posts nothing. Each row is a
  line of the run's `w<n>.edits` as in a send, an edit it would make marked
  `would` with the statement it would change; the plan is not marked sent.
  It reads at the bot's pace (`perMinute`).
* The plan's removals are left out, and counted, unless `--remove`.
* `perMinute` (60) is every request the workers make, reads and edits,
  shared between them: run it with `--max-workers 1`.
* While Wikidata's servers lag (`maxlag`, often the query service for an
  hour or more) each edit waits, as long as Wikidata says (an hour at most
  for one answer, then it asks again), and the log says
  so once in ten minutes, not at every wait. The lag is only seen by edits
  (POSTs): the items are still read, so a run can go a long time with no
  edit made. An edit is sent with `maxlag=5`, as Wikidata asks of bots.
  After six hours of lag the run stops; the next run carries on.

Each item is read again before it is edited, and an edit is made only if
the item is still as the plan found it: a row already made is `done`, so a
plan sent again carries on where it stopped; an item edited, merged or
deleted since is `skipped`. A refused login or a blocked account stops the
run at once. Each row is a line of `w<n>.edits` in the run's directory
(`<log_dir>/upload-<time>/`): the row, then `made` and the revision,
`done`, `skipped` or `failed` and why. The run's last line adds them up
over the workers: `uploaded 2 (...), failed 0; 1,234 edits made; 56 edits
done already; 3 rows skipped; 0 edits failed`. Each edit's summary ends `#luxplan`,
which the edits artifact keeps, so a value a plan took off can be put back
by a later plan, and one a person took off cannot.

On the production machine a plan can also be sent from where it was made,
without S3: `lux upload --type wikidata_ids --file
<data_dir>/wikidata_ids/plan-<time>`. That refuses a plan made on another
machine, from another idmap, or before the last build (the idmap's update
token has changed since: make a new plan), and one that is not signed
(`--allow-unsigned` sends it anyway).

A `--file` send also reads `latest-plan.json` in `plans` and refuses a plan
made on another machine than the latest published plan was, with no
`--force`: a machine that sets `LUX_CANONICAL_IDMAP` to its own map and has
the bot's credentials still cannot send its own YUIDs. With no plan
published yet there is nothing to compare with, and it refuses: publish one
first.

## The sending machine

A small machine of its own, which runs while production sleeps:

1. Install the package (`pip install -e '.[s3]'`) and check out
   pipeline-configs beside it.
2. Its `.env` (`env.template`): `LUX_BASEPATH` (pipeline-configs
   `system/`), `LUX_MACHINE_ALIAS`, `LUX_DATA_DIR` and `LUX_LOG_DIR`, and a
   way to read `s3://yale-lux-data/wikidata/prod/`: an instance role, or
   the `~/.aws` profile `LUX_AWS_PROFILE` names. Never
   `LUX_CANONICAL_IDMAP`: it has no idmap.
3. The bot's credentials in `~/.lux/wikidata-bot.json`, mode 0600, and a
   copy of the production machine's `~/.lux/keys/wikidata_ids_plan.key` at
   the same path, mode 0600 (in `~/.lux/keys/`, mode 0700): without it no
   plan passes its signature. Only that key: the idmap backup's never goes
   on this machine.
4. `lux config set wikidata_ids disabled false --local`, then
   `lux upload --type wikidata_ids --check` (logs in, sends nothing).
5. A timer runs `lux upload --type wikidata_ids --max-workers 1` every
   hour or so, one run at a time (`flock -n`): a run with nothing new reads
   only the pointer; one that stopped carries on, reading again the items
   the last one reached.

When the latest plan in the bucket is unsigned (one published before
plans were signed), each run of the timer fails on it until the production
machine publishes a signed plan (after its next update). Leave it failing, or send
that plan once by hand with `--allow-unsigned`: never put
`--allow-unsigned` in the timer, where it would let anyone who can delete
`signature.json` in the bucket past the check. A machine whose only mark of a sent plan is the
old `sent.json` beside the plan's copy (no longer read) does not know the
latest plan was sent already, so it reads that plan's items once more; each
is `done` already.

The plan is made from the build of the day before, so an item edited on
Wikidata since is skipped, and settled by the next plan.
