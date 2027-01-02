# AI results as artifacts

Status: the core (step 1 of "Building it") is built, in
`lux_pipeline/artifacts/ai.py`, and the first processor, `links` into
`pairs` (step 2), in `lux_pipeline/artifacts/ai_links.py`, and class
overrides into `entity_judgments` (step 3), in
`lux_pipeline/artifacts/ai_classes.py`. Designed on
2026-12-15 with Rob's reviews.

AI processing runs outside the pipeline, in chai-engine
(`../llm/chai-engine`). This plan is for how its output comes into the
pipeline.

What is fixed now is the **core**: values keyed by a record's URI,
collected the same way for every kind of AI processing. What a value
means, and what the pipeline does with it, is a **processor**: a class
named in the artifact's record, added as uses appear and refactored as
they turn out to share code. The examples below (class overrides, name
parts, links, descriptions, vectors) show the core is enough for each.
They are not the list of what it is for.

## Decided (Rob, 2026-12-15)

1. **One LMDB per AI artifact**, keyed by record URI. A key can hold
   several values, and what to do with them is the processor's job.
2. **The core is standard; uses are open.** Any task's results are
   collected with no code. A processor is needed only to apply them.
3. **Pulled from chai's Postgres.** We will not have chai's Parquet
   files. A Parquet export to S3 is the fallback if pulling proves
   unsustainable.
4. **A contract on the chai side**, with examples (below).
5. **Only the URI and the value are kept.** Not the model, token counts,
   cost, run or timings: those stay in chai.
6. **Nothing is deleted in chai until the project is finished.** A
   correction is a new row pointing at the row it replaces
   (`previous_id`), so LUX updates its copy by following those links.
7. **Several values for one record come from one run**, when the task
   gives several answers (a workflow predicting same-as links one at a
   time). Values from different runs of the same task are not expected:
   a re-run that replaces earlier answers says so by pointing at them.
8. **A superseded value is replaced; a rejected value is deleted** from
   LUX's copy.
9. **At the end of a project chai exports a frozen final dump.** LUX
   builds the LMDB from it (`lux artifact --type NAME --read FILE`:
   `AiResults` reading the dump's rows instead of the view, below) and
   makes it again from that file, never pulling from chai again. (Built
   as `--read`, not as a stand-in: the generator reads the dump, so the
   contract's checks apply and the file is made again the same way.)
10. **Attribution, when a use needs it, is in the value**, at the level
    the use needs ("Gemini", not the exact model version).

## What chai stores

A row of the CHAI-TEA `results` table (`chai/persistence/schema.py`):

| Column | What | LUX reads it |
|---|---|---|
| `id` | the result's UUID | yes: to replace or delete it later |
| `workflow_run_id`, `process_id` | the run and the component that made it | no |
| `input`, `input_hash`, `input_segment`, `input_sequence` | what it was made from, and where in it | no |
| `was_successful` | false for an error row | yes: an error row is skipped |
| `value` (JSONB) | the answer | yes |
| `metadata` (JSONB) | `model`, `engine`, `token_usage`, `cost`, `duration` | no |
| `extra_data` (JSONB) | values the workflow chose to carry | the `lux` block only (C2) |
| `previous_id` | the result this row replaces | yes |
| `editor_user_id`, `md_*` | who corrected it; promoted metadata | no |
| `created`, `modified` | timestamps | `created`: what is new since the last pull |

An `annotations` row attaches review to a result: `target_result_id`,
`flag` (free text in chai), `comment`, `user_id`, `md_timestamp` (when).
LUX reads only whether a result is flagged `rejected`, and when.

## The core

```
chai Postgres ──SELECT (the lux_results view)──▶ AiResults ──▶ <name>.lmdb ──▶ processor ──▶ a store, or read directly
   results rows                                    (one class,      URI → [values]      (per use, a class
                                                    every task)                         named in the record)
```

### The LMDB

One file per AI artifact: `<indexes_dir>/artifacts/<name>.lmdb`,
alongside the source indexes and stores.

* **`values`:** key a canonical record URI (the result's subject), value
  zlib JSON, a list of that record's current results in the order chai
  made them:

  ```json
  [{"id": "6ba2af43-…", "value": {...}},
   {"id": "9d01c7e2-…", "value": {...}}]
  ```

  The `id` is bookkeeping, there only so a later correction or rejection
  can find the entry it replaces. A processor sees the subject and the
  values.
* **`ids`:** chai id → subject. A correction or rejection names an id;
  this finds the record it was about, even when a correction moves the
  answer to another subject.
* **`meta`:** the task, what the values were taken on (`basis`: the
  record's `task`, `versions` and `valueSchema`), chai's clock at the
  last pull, the count of values, and the rows left out (the first 1,000,
  and counts by reason).

"Current" means:

* successful;
* not replaced by a later row's `previous_id`;
* not flagged `rejected`.

The LMDB is the artifact's file, so the existing artifact machinery
applies with no new code: manifest, md5, `left_out`, staleness, backup,
restore and stand-ins. It answers both ways of reading: a lookup by URI
at mapping time, and a walk in key order when a store is compiled from
it.

### Keeping the copy up to date

The first make is a **full pull**: every current row of the task,
streamed from a server-side cursor in subject order (Postgres sorts,
`COLLATE "C"`) and written to the LMDB a batch of subjects at a time.

Every later make is an **update**: the previous LMDB is copied, the
changes since the last pull are applied, and the copy is published as
the new artifact. The changes are:

| In chai since the last pull | In LUX's copy |
|---|---|
| a new row, no `previous_id` | add it under its subject |
| a new row replacing another (`previous_id`) | drop the replaced id; add the new row |
| a new row replacing another, `value` null | drop the replaced id; add nothing (a retraction) |
| a `rejected` flag on a result | drop that id |

Replacing a row that LUX never held (it was rejected, or a failure) just
adds the new row. A record left with no values loses its key.

Applying a change is idempotent (adding an id already held, or dropping
one not held, does nothing), so each update re-reads an overlap (an hour
before the last pull's clock) and a row committed late is not missed. A
row re-read in the overlap is added only if it is current now (not
superseded, not rejected), so a row rejected before the last pull does
not come back. The rows left out by earlier pulls are kept in the file's
meta and the manifest until a full pull; a row left out is counted once,
not again when the overlap re-reads it.

A full pull is made again when the artifact's record changes (a new
`versions` list, a new `valueSchema`), or on request with
`lux artifact --type NAME --full`.

`changed()` asks chai whether there is a row or a rejection newer than
the last pull (the manifest entry's `from.clock`). If there is, the
artifact is stale (a warning), the same way a newer datacache makes an
index stale. So `lux artifact --stale` (and a build) updates only when
chai has something new. Unlike other generators' `changed`, this one
asks a server: it waits at most 5 seconds and says nothing when chai
cannot be asked (no setting, not reachable). With no connection string
set, making the artifact is blocked (`blocker_steps`), and `lux
artifact` says to set it.

The manifest entry's `from` says what each make did: `pull` (`full` or
`update`, and `why_full`), `clock`, `since`, `subjects`, `values`,
`added`, `dropped`, and `left_out` counted by reason. The file's row
count (what `lux artifact` shows, and what `maxShrink` and `maxGrowth`
judge) is its `values`, not its `subjects`: a pull that adds many values
to the records already there is growth.

#### Made from a dump

A machine that cannot reach chai, and the end of a project, make the
artifact from a file: `lux artifact --type NAME --read FILE`, a JSONL
dump of the `lux_results` view's rows (`.jsonl` or `.jsonl.gz`), read
whole as a full pull (`DumpSource`). Made with

```
psql -At -o links.jsonl -c "SELECT row_to_json(r) FROM lux_results r
    WHERE task = 'links' ORDER BY created, id"
```

(not `\copy`: COPY's text format escapes the JSON's backslashes). A row
of another task is skipped; with no `superseded` or `rejected_at`
columns, the dump's own `previous_id`s say what is superseded and
nothing is rejected.

One made from a dump is made again from the same file (by its path, in
the manifest's `from.file`), never from chai, until `--full`; it is stale
when the dump is gone or changed (md5), and making it is not blocked by
a missing `LUX_CHAI_DSN` while the dump is there.

## `AiResults`: the generator, the same for every task

```json
{
  "name": "ai_links",
  "type": "artifact",
  "generatorClass": "lux_pipeline.artifacts.ai.AiResults",
  "chai": "LUX_CHAI_DSN",
  "task": "links",
  "versions": [1],
  "processorClass": "lux_pipeline.artifacts.ai_links.Links",
  "files": ["ai_links.lmdb"],
  "maxAgeDays": 365
}
```

* **`chai`:** the name of the machine setting holding the connection
  string (a libpq connection string, `host=… dbname=… user=…`, or a
  `postgresql://` URL: a "data source name", hence DSN). It is a secret,
  so it goes in the `.env`, never in pipeline-configs, and must start
  `LUX_` (only those are read from a `.env`). It defaults to
  `LUX_CHAI_DSN`, a machine setting (`config_schema.SETTINGS`,
  `env.template`). LUX's user should be read-only on chai's database;
  every query runs in a read-only transaction.
* **`task`:** the task name in the contract's `lux` block. One artifact
  is one task.
* **`versions`:** which value versions this artifact takes. Rows of
  other versions are left out and counted.
* **`valueSchema`** (optional): a JSON Schema each value is checked
  against. A value that fails is left out with the reason.
* **`processorClass`** (optional): what applies the values. Without one,
  the artifact is collected and shown (`lux show` lists a record's AI
  values), but nothing changes in records.

### Processors

```python
class AiProcessor:
    """What an AI artifact's values do. `self.record` is the artifact's record."""

    def combine(self, subject, values):
        """What to use for `subject`, from its current values (in the
        order chai made them). Default: all of them."""
        return values

    # then any of the member methods the stores already call:
    #   judgments(), fix_rows(), table_rows(), pairs()
    # each walking the LMDB and calling combine per subject
```

* **Feeding a store:** a processor that makes judgments, fix rows, table
  rows or pairs makes the AI artifact a **member** of that store, listed
  in the store's `artifacts` like the sheet. Nothing else changes: the
  store compiles it, applies it at mapping, and keeps each entry's
  origin (`{artifact, id}`, the chai id), so `lux show` says which AI
  result changed a record.
* **Read directly:** a processor can also be read at mapping, through
  `records`/`post_mapping`, or by a later phase, without a store.
* **Filtering on the value** (a `confidence` below a threshold) is the
  processor's, in `combine`, with any threshold it needs as a key of the
  artifact's record. The core filters only on what chai says
  (successful, replaced, rejected).

New families come as uses need them: additions for descriptive text, a
vector store. Each is a processor plus, if needed, a store. The core does
not change.

How the examples fit, to show the core is enough. These are examples,
not a registry:

| Use | Values per record | `combine` | Feeds |
|---|---|---|---|
| class override | one | the newest | `entity_judgments`: `{type, replaces}` on the subject |
| name parts | one per name | each applied to the name it names | `record_fixes` (parts on that Name), then a sort-name rule |
| same-as / different-from | one per link | every link, deduplicated | `pairs` |
| descriptive text | one per kind and language | each | a `record_additions` store (statements attributed to AI), when built |
| vectors | one | the value | a vector store, or read directly |

The curators' sheet still wins: it is listed after the AI artifact in
every store, and a curator's different-from beats an AI same-as as
today.

## The contract with chai

These are the rules chai workflows writing for LUX must follow. Each one
is checked when the artifact is made. A row that breaks one is left out,
counted by reason in the manifest's `left_out`, so a broken workflow
shows up in `lux artifact` straight away.

### C1. A view: `lux_results`

chai gives LUX one view, so its tables can change without LUX's query
changing:

```sql
CREATE VIEW lux_results AS
SELECT r.id,
       r.extra_data->'lux'->>'subject'          AS subject,
       r.extra_data->'lux'->>'task'             AS task,
       (r.extra_data->'lux'->>'version')::int   AS version,
       r.value,
       r.was_successful,
       r.previous_id,
       r.created,
       (SELECT max(a.md_timestamp) FROM annotations a
         WHERE a.target_result_id = r.id AND a.flag = 'rejected') AS rejected_at,
       EXISTS (SELECT 1 FROM results c WHERE c.previous_id = r.id) AS superseded
FROM results r
WHERE r.extra_data ? 'lux';
```

It needs an index on `results ((extra_data->'lux'->>'task'))`. The one
on `results (previous_id)` exists already (`idx_results_previous_id`),
and so does one on `annotations (target_result_id)`.

A full pull reads:

```sql
SELECT id, subject, version, value FROM lux_results
 WHERE task = %s AND was_successful AND NOT superseded AND rejected_at IS NULL
```

An update reads:

```sql
SELECT id, subject, version, value, previous_id, was_successful FROM lux_results
 WHERE task = %s AND created > %s ORDER BY created, id;
SELECT id FROM lux_results
 WHERE task = %s AND rejected_at > %s;
```

### C2. Every row for LUX has a `lux` block in `extra_data`

A workflow sets it through its storage step's `constants` (`task`,
`version`) and `sources` (the subject, from the component that read the
record).

```json
"extra_data": {
  "lux": {
    "subject": "https://linked-art.library.yale.edu/node/2e7c6f1a-…",
    "task": "name_parts",
    "version": 1
  }
}
```

* **`subject`:** exactly the URI LUX gave chai for the record. It is the
  canonical URI of a source record: its own `id` as LUX's recordcache
  holds it, with the same scheme, host and trailing slash or none.
  * Never a YUID (`https://lux.collections.yale.edu/data/…`): YUIDs
    change when the identity map is rebuilt.
  * Never a URL chai made up: a IIIF manifest, an image file, a CSV row.
    If the workflow's input was a manifest, the record it belongs to is
    the subject, and the manifest is the row's `input`.
* **`task`:** a name agreed with LUX: lower case, `[a-z0-9_]`. One task,
  one meaning.
* **`version`:** an integer, raised whenever `value`'s shape changes.
  LUX takes only the versions an artifact names.
* LUX keeps nothing about a row but its subject and value. Anything LUX
  must tell apart goes in `task`, `version` or `value`. Vectors from a
  new embedding model, which cannot be compared with the old ones, are a
  new task or version, not a different `metadata.model`.
* One row is about one subject. A result about two records (a same-as
  link) has one as its subject and names the other in `value`.

### C3. `value` is the task's shape, every time

* It is the shape the task's version says, in every row: no
  sometimes-string, sometimes-object.
* A model's reply is parsed before it is stored: no YAML or Markdown
  fences in a string.
* URIs in a value are canonical, like `subject`.
* A row with no answer is `was_successful: false`. It never has an empty
  or null `value` while marked successful, except a retraction (C4).

### C4. Replacing is a new row; rows are never rewritten or deleted

* A person's or another model's correction is a new row with
  `previous_id` set to the row it replaces. That is chai's
  `save_postgres_correction` / `correction_row`.
* It has a `lux` block with the same `task`. Its `subject` is normally
  the same; if the answer was about the wrong record, it names the right
  one.
* A correction of a correction points at the row it replaces, the newest
  in the chain.
* Retracting an answer is a replacement whose `value` is `null`, with
  `was_successful: true`. LUX drops the answer and adds nothing.
* A re-run of a task that replaces earlier answers points each new row
  at the one it replaces. Rows that point at nothing are new answers and
  are kept beside the old ones.
* Updating `value` in place, or deleting a row, is invisible to LUX: the
  copy keeps the old value until a full pull.

### C5. Rejection is the flag `rejected`

`annotations.flag` is free text in chai. The one flag LUX acts on is
`rejected`, exactly: LUX drops the result. Every other flag (`approved`,
`needs_review`, …) is chai's own business.

A rejected result that someone then corrects is replaced as in C4; the
new row is current.

### C6. Several answers for one record say, in `value`, what they answer

When a run gives several answers for one record (several links, several
names, several images), each is its own row with the same `subject`.
Since LUX keeps only the value, the value says which part it answers:
the other record of a link, the name's text as it stands in the record,
the image's URI. The processor uses that to apply each answer to the
right part.

## Examples of conforming rows

Each is the `lux_results` view's row, the columns LUX reads.

**Class override.** A Concept record that is really a place:

```json
{"id": "41c0…", "subject": "http://id.loc.gov/authorities/subjects/sh85068924",
 "task": "class_override", "version": 1,
 "value": {"class": "Place", "was": "Type", "confidence": 0.94},
 "was_successful": true, "previous_id": null}
```

**Same-as links, one run, one row each.** The workflow predicted two
links for the same record; LUX keeps both under the subject:

```json
{"id": "a1f3…", "subject": "http://id.loc.gov/authorities/names/n79017932",
 "task": "links", "version": 1,
 "value": {"relation": "sameAs", "other": "http://www.wikidata.org/entity/Q1340012",
           "confidence": 0.88},
 "was_successful": true, "previous_id": null}
{"id": "a1f4…", "subject": "http://id.loc.gov/authorities/names/n79017932",
 "task": "links", "version": 1,
 "value": {"relation": "sameAs", "other": "http://vocab.getty.edu/ulan/500018666",
           "confidence": 0.81},
 "was_successful": true, "previous_id": null}
```

LUX's copy:

```
http://id.loc.gov/authorities/names/n79017932 →
  [{"id": "a1f3…", "value": {"relation": "sameAs", "other": "…/Q1340012", …}},
   {"id": "a1f4…", "value": {"relation": "sameAs", "other": "…/500018666", …}}]
```

**A correction.** A curator says the ULAN link was wrong: it is a
different-from. A new row replaces `a1f4…`; at the next update LUX drops
`a1f4…` and adds `b702…`:

```json
{"id": "b702…", "subject": "http://id.loc.gov/authorities/names/n79017932",
 "task": "links", "version": 1,
 "value": {"relation": "differentFrom", "other": "http://vocab.getty.edu/ulan/500018666"},
 "was_successful": true, "previous_id": "a1f4…"}
```

**A retraction.** The Wikidata link should not have been made at all,
and nothing replaces it. LUX drops `a1f3…`:

```json
{"id": "c9e0…", "subject": "http://id.loc.gov/authorities/names/n79017932",
 "task": "links", "version": 1, "value": null,
 "was_successful": true, "previous_id": "a1f3…"}
```

**A rejection.** The same effect as a retraction, by review: an
`annotations` row with `target_result_id` `a1f3…` and `flag`
`rejected`. LUX drops `a1f3…`.

**Name parts.** A library person record has two names, so the run gives
two rows; `value.name` says which name each answers:

```json
{"id": "6ba2…", "subject": "https://linked-art.library.yale.edu/node/2e7c6f1a-…",
 "task": "name_parts", "version": 1,
 "value": {"name": "Ford, Brinsley [Sir, 1908-1999]",
           "first_name": "Brinsley", "last_name": "Ford", "middle_names": [],
           "titles": ["Sir"], "extra_info": [],
           "temporal": [{"start": 1908, "end": 1999, "type": "life_span"}]},
 "was_successful": true, "previous_id": null}
```

**Alt text.** The workflow read a YUAG IIIF manifest, but the subject is
the object record, and the image is in `value`:

```json
{"id": "e310…", "subject": "https://linked-art.art.yale.edu/object/12345",
 "task": "alt_text", "version": 1,
 "value": {"image": "https://images.collections.yale.edu/iiif/2/yuag:abc/full/full/0/default.jpg",
           "text": "A small bronze figure of a standing horse…", "language": "en"},
 "was_successful": true, "previous_id": null}
```

**Vectors.** Packed rather than a JSON array of floats, which would be
several times larger. The embedding model is in the task's name (C2):

```json
{"id": "f055…", "subject": "https://linked-art.art.yale.edu/object/12345",
 "task": "embedding_text_005", "version": 1,
 "value": {"dims": 768, "encoding": "f32le-base64", "data": "AACAPwAAAEA…"},
 "was_successful": true, "previous_id": null}
```

**Rows LUX leaves out**, and the reason each is counted under:

| Row | Reason |
|---|---|
| `"subject": "https://lux.collections.yale.edu/data/person/…"` | `subject_is_yuid` |
| `"subject": "https://manifests.collections.yale.edu/yuag/obj/12345"` | `subject_not_a_record` (no configured source's namespace) |
| no `lux` block | not in the view: never read |
| `"version": 2` when the artifact takes `[1]` | `version` |
| `"value": "first_name: Brinsley\nlast_name: Ford"` (unparsed YAML) | `schema` |
| `"was_successful": true, "value": null` with no `previous_id` | `empty` |
| a processor's own check of a valid value (`AiProcessor.value_problem`): for `links`, a `sameAs` whose `other` is in no configured source's namespace (an `other_external_matches` URI too), or a LUX URI | `other_not_a_record` |
| the same, an `other` that is not canonical (`https://id.loc.gov/...` for `http://...`) | `other_not_canonical` |

Error rows (`was_successful: false`), replaced rows and rejected rows
are not left out: they are simply not current, and not counted.

## Building it

One PR each:

1. **The core** (built):
   * `AiResults`: the full pull from `lux_results`, versions and the
     schema checked, the LMDB written;
   * the update (replacements, retractions, rejections) and `changed()`
     against chai;
   * the `chai` connection setting;
   * `lux artifact --type NAME --full`;
   * `AiProcessor`, the base of processors, and `AiResults` handing a
     processor's judgments, fix rows, table rows and pairs to the stores;
   * `lux show` listing a record's AI values (`records.Journey`'s `ai`).

   Tested against a Postgres-free stub of the view's rows
   (`tests/test_artifact_ai.py`), and by hand against a local chai
   database holding `matches-llm.csv` as `links` rows (79,791 rows:
   79,727 values for 20,616 records in 1.9 s; the 64 left out are LCSH
   subjects, LCSH not being configured in the test installation).
   The frozen final dump (decided item 9) is not read yet.
2. **The first processor** (built): `links` into `pairs`
   (`lux_pipeline.artifacts.ai_links.Links`). This retires
   `matches-llm.csv`, which a new machine does not have (install note
   #27): pipeline-configs' `llm_matches` (a `PairFile`) is replaced by
   `ai_links`, a member of `pairs` in its place.
   * A value is `{"relation": "sameAs" | "differentFrom", "other": URI}`,
     optionally `"confidence"`, a share from 0 to 1; other keys (labels)
     are ignored. The processor's `value_schema` checks values as they
     are pulled when the record has no `valueSchema` of its own: a
     `confidence` outside 0 to 1 (a 0-100 scale) is left out as `schema`.
   * `minConfidence` (optional, a key of the record, 0 to 1: `lux config
     check` says so of any other number) leaves out a value less sure
     than it; one with no `confidence` is kept. The same relation to the
     same record twice gives one pair. pipeline-configs sets 0.75 to
     start, to be raised later (on 2026-12-26 no current `links` row in
     chai carried a `confidence`, so it leaves nothing out yet), and
     `maxGrowth` 0.5 (counting values, each one pair), so a burst of new
     pairs from one pull stops until `--force`.
   * A `sameAs` must name a canonical record of a configured source as
     `other` (`value_problem`): one that does not is left out where it is
     pulled, counted as `other_not_a_record` or `other_not_canonical`,
     not made canonical later by the pairs store. A source, not only a
     URI `canonicalize` keeps: it keeps any URI with an
     `other_external_matches` fragment in it (`orcid.org`, any VIAF URI),
     which names no record a reconcile reads. A `differentFrom` is
     not checked: the pairs store makes it canonical, as before. An
     update leaves new rows out so; rows already in the file stay until
     a full pull (`--full`).
   * Each pair's origin is `{artifact, id}` (the chai id), so `lux show`
     says which result made it.
   * A processor's keys are its `required_keys` / `optional_keys` and
     `record_problems`; `lux config check` takes them through
     `AiResults.extra_keys` and `AiResults.part_problems`.

   Checked against the CSV: `matches-llm.csv` loaded into a local chai
   database as `links` rows, dumped with the command above and read with
   `--read`, compiles to exactly the pairs `llm_matches` compiled to
   (39,365 pairs; the 54 rows whose subject is in no configured source
   are left out by `ai_links` instead of by the store).
3. **Class overrides** (built): `class_override` into `entity_judgments`
   (`lux_pipeline.artifacts.ai_classes.ClassOverride`). No chai workflow
   writes this task yet, so pipeline-configs has no record for it; one is
   added (an `AiResults` record with this `processorClass`, listed in
   `entity_judgments`' `artifacts` before `google_sheets`) when one does.
   * A value is `{"class": C, "was": C, "confidence"?}`, both classes one
     LUX keeps records in (`RECORD_CLASSES`: the sixteen classes of the
     exports). The processor's `value_schema` checks them as they are
     pulled, so a value naming another class is left out (`schema`)
     rather than stopping the store's compile, which refuses a judgment
     with an unknown class.
   * `was` is required: it is the judgment's `replaces`, so the class
     changes the record and its references only while the record is
     still the class the model saw. A record its source has retyped
     since is left alone (a partial answer to "Records that change
     after the model saw them", below).
   * One value per record: of several current ones, the newest at or
     above `minConfidence` (shared with `links`: `ai.at_confidence`,
     `min_confidence_problems`); one whose `class` is its `was` gives
     nothing.
   * Each judgment's origin is `{artifact, id}`, shown by `lux show`.
4. Further processors as the uses arrive: name parts and the sort name,
   descriptive additions, vectors.

## Still open

1. **Merged-record tasks:** a biography written from everything LUX
   knows is about the merged record. Its subject would be one member's
   URI (the lowest internal), applied in the merged mapper as `merged`
   fix rows are. Agree when the first such task appears.
2. **How a record shows AI-made content** (an `assigned_by`, a
   "machine-generated" classification, or both), and whether the UI
   shows it. Decided (Rob): when a use needs attribution, it is part of
   the task's value, not chai's metadata, and as general as the use
   needs (`"attributed_to": "Gemini"`, not the exact model version).
   C2 and C3 cover it: a value with attribution is that task version's
   shape.
3. **Records that change after the model saw them** (Rob: needs
   thought at build time and in the existing caches, not only here).
   With `input_hash` not kept, LUX cannot tell a value made from an older
   version of the record. The same question stands for every derived
   thing keyed by a record: the sheet's fixes and pairs, the entity
   judgments, the record caches. To be settled for all of them together.
4. **Pull size:** whether a full pull is fast enough at millions of
   rows. The update reads only what is new, so a full pull happens once
   per record change. If even that is too slow, a Parquet export to S3.
