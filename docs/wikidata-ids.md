# LUX identifiers on Wikidata

Wikidata items carry the LUX record they are as *Yale LUX ID*
([P13591](https://www.wikidata.org/wiki/Property:P13591)), `<slug>/<uuid>`.
The first upload, in 2025, added 1.24 million and nothing has updated them
since, so some name records LUX no longer has. `lux wikidata-ids` works out
what should change. **It only plans; there is no code here that edits
Wikidata.**

## Running it

Only on the production machine: YUIDs are random, so another machine's idmap
gives identifiers that exist nowhere else. The command refuses unless that
machine's `.env` names the map LUX is published from:

```
LUX_CANONICAL_IDMAP=idmap
```

Never set it on another machine, or copy a `.env` that has it. A value in
the shared system record does not count.

Put the log of what the bot has uploaded (CSV, `Q42,person/<uuid>,...`; the
2025 bot's is `lux_upload_success.csv`) at
`<data_dir>/wikidata_ids/uploaded.csv`. Without it an identifier a person
removed cannot be told from one never added, so it is required. Then, when
a build is finished and is what LUX serves:

```
lux wikidata-ids
```

It reads the idmap's snapshot, asks the merged recordcache which records
exist, and asks Wikidata's query service for every P13591 statement (two
queries, seconds each).

## What it writes

In the run's directory:

* `plan.tsv`: `item`, `action`, `old`, `new`, `reason`.

  | Action | Reason | |
  |---|---|---|
  | `add` | `new` | The item is in a LUX record and has no LUX ID. |
  | `replace` | `dead` | Its ID names a record LUX no longer has. |
  | `replace` | `other_record` | Its ID, which the bot uploaded, names another record. |
  | `remove` | `dead`, `other_record` | The same, where there is no right ID to put in its place. |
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
  | `malformed` | It has a value that is not a LUX ID. |

* `plan.json`: the counts. `over_limit` is true, and the command fails, when
  more than `--max-change` percent (25) of the values on Wikidata would be
  replaced or removed.

An item merged into another on Wikidata is followed to the one it is now,
where that one has a LUX ID. Several items in one LUX record each get its
ID.

An item in LUX records of different classes (a person, and the concept of
them as a subject) gets the ID of each, and each class is settled by itself:
a person's ID removed by hand does not hold back the concept's. The class is
the first part of the ID, so a Type and a Material are both `concept`.
