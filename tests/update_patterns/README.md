# Update patterns

One file a pattern: a small synthetic dataset, the changes a unit's feed
delivers, and what `lux update` must do with them.
`tests/test_update_patterns.py` runs every `*.json` here (how, and what is
stubbed: its docstring; why: docs/incremental.md, "Testing").

The installation has two internal sources, `ycba` and `yuag` (each
harvesting from a file feed, `lux_pipeline/process/base/file_feed.py`),
and three external ones: `aat` (concepts), `ulan` (people and groups),
`lcnaf` (works). `max_distance` is 3.

## A pattern

```json
{
  "scenario": "the line of docs/incremental.md's list it covers",
  "description": "what happens and why, in a sentence or three",
  "settings": {"max_distance": 3},
  "globals": {"primaryName": "300404670"},
  "records": {"<source>:<identifier>": {<record>}, ...},
  "updates": [{"harvests": [[<activity>, ...], ...], "deleted": [<handle>, ...]}, ...],
  "expect": {...},
  "oracle_xfail": "why a full build gives something else",
  "xfail": "why the update itself is wrong"
}
```

- **A handle**, `<source>:<identifier>`, names a record: `ycba:object/1`
  is `https://ycba-lux.s3.amazonaws.com/v3/object/1`. A merged record is
  named by a handle of one of its members (before the update).
- **`records`**: every source record there is, each a Linked Art record
  without its `id` (the handle gives it) and `@context`. Inside it, any
  `"id": "<handle>"` becomes the URI. They all go into the datacaches; the
  build reconciles the internal ones and whatever they reach within
  `max_distance`, so an external record nothing reaches is there for an
  update to reach and is not built. A cluster is an `equivalent` list
  (the reconciler passes records through).
- **`settings`** (optional): keys for the `base` record. **`globals`**
  (optional): the globals record's entries (AAT ids), over the ones every
  pattern has (`primaryName` and the rest, on concepts no record uses).
- **`updates`**: each is one or more harvests and then one `lux update
  --to cascade`. A harvest is a list of activities, each `{"change":
  "create" | "update" | "delete", "record": <handle>, "body": {<record>}}`
  (a body for a create or update), written as the source's feed and
  walked by `lux harvest`. The feed is walked newest first and takes only
  each record's newest activity, so a delete and a re-create of one
  record are two harvests. An update's `deleted` (optional) is what its
  cascade must delete: `[]` for an update that must change nothing.
- **`expect`**, after the last update:
  - `deleted`: every merged record the updates delete, and only those;
  - `kept`: every other merged record the build made (the globals'
    aside), so `deleted` and `kept` are all of them;
  - `created`: merged records the updates make (`kept` and `created` are
    then every merged record after);
  - `absent`: records that must have no merged record after (one beyond
    `max_distance`);
  - `globals_kept`: globals' records that must be there before and after;
  - `removed`: members that must have left the idmap;
  - `clusters`: lists of handles that must be one cluster after, whose
    merged record's members are exactly those;
  - `refs`: `[from, to]` pairs, `from`'s merged record referencing `to`'s.
- **`oracle_xfail`** (optional): the update's own checks must pass, and
  the full build of the changed dataset is known to give another result
  (the reason says why; the test fails once they agree). **`xfail`**
  (optional): the pattern fails because the update is wrong; the reason
  says how.

## Adding one

Write the file, run `python -m pytest tests/test_update_patterns.py -k
<name>`. A failure names the records by YUID and handle. Do not change
the expectation to what the code does: when the code is wrong, say so in
`xfail` or `oracle_xfail` and leave the expectation as it should be.
