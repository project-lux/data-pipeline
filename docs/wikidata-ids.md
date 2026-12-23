# LUX identifiers on Wikidata

Wikidata items carry the LUX record they are as *Yale LUX ID*
([P13591](https://www.wikidata.org/wiki/Property:P13591)), `<slug>/<uuid>`.
The first upload, in 2025, added 1.24 million and nothing has updated them
since, so some name records LUX no longer has. `lux upload --type
wikidata_ids` works out what should change. **It only plans; there is no
code here that edits Wikidata.**

It is an upload like the others (`LuxIdUploader`,
`lux_pipeline/sources/wikidata/uploader.py`), whose file is the plan: the
uploader decides what goes, and a transfer moves it. A person checks a plan
before it goes, so the command stops once it is made, and `lux build` and
`lux upload --all` never run it. The transfer is not written yet: `--file
<plan.tsv>`, which will send a checked plan, says Wikidata is somewhere it
cannot upload to. The record, in pipeline-configs `subs/uploads_cache/`:

```json
{
    "name": "wikidata_ids",
    "type": "upload",
    "uploaderClass": "lux_pipeline.sources.wikidata.uploader.LuxIdUploader",
    "dest": "https://www.wikidata.org/",
    "maxChange": 0.25
}
```

## Running it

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
address or a URL: the record's `userAgent`, with `perMinute` to match. It is
only needed once anywhere: a file made on another machine is published with
`lux artifact --type wikidata_lux_id_edits --from-file PATH`. After that
only newer edits are asked for, which each plan does before it starts.

Then, when a build is finished and is what LUX serves:

```
lux upload --type wikidata_ids
```

It reads the idmap's snapshot, asks the merged recordcache which records
exist, and asks Wikidata's query service for every P13591 statement (two
queries, seconds each). It refuses while a build is running (`--force`).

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

* `plan.json`: the counts, `unlinked` among them (below). `over_limit` is true, and the command fails, when
  more than the record's `maxChange` (0.25) of the values on Wikidata would
  be replaced or removed.

An ID the bot uploaded is *wrong* when its record is gone, when LUX has
another item for that record, or when LUX has another record of that class
for the item. Where there is none of these it is *unlinked*: LUX has the
record but nothing that joins it to Wikidata any more. Most were joined
through VIAF, which is no longer a source because it brought in many errors,
so some are wrong and nothing here can say which. The first plan
(2026-12-22) had about 200,000, too many to review. They are left alone and
counted; to remove them all:

```
lux upload --type wikidata_ids --remove-unlinked
```

An item merged into another on Wikidata is followed to the one it is now,
where that one has a LUX ID. Several items in one LUX record each get its
ID.

An item in LUX records of different classes (a person, and the concept of
them as a subject) gets the ID of each, and each class is settled by itself:
a person's ID removed by hand does not hold back the concept's. The class is
the first part of the ID, so a Type and a Material are both `concept`.
