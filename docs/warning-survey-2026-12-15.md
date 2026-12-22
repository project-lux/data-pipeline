# Warnings that could be accumulated: a survey, 2026-12-15

Scope: the ~360 `logger.warning` / `error` / `critical` calls under
`lux_pipeline/` that are not already event logs. That excludes the three
kinds in PR #517:

* `dates`;
* `diffs`;
* `merges`.

Most are once-per-run messages: configuration, a missing artifact, a
download. Those are fine in the run's log, and they are not listed here.
Below are the per-record ones, grouped by the pattern they share, each
with what ignoring it costs.

**Evidence.** databox_dev has only load runs: 34 runs, 1,595 warning
lines. Reconcile and merge frequencies need the build server's logs
(command at the end).

## Candidate event kinds, by impact

### 1. `identity`: a record without a usable YUID (high)

| Where | Message |
|---|---|
| `process/reidentifier.py:247` | `!!! reidentifier couldn't find YUID for {qrecid}` |
| `process/reidentifier.py:285` | `IDMAP-GAP: {qrecid} resolved to {uu} only via equivalents` |
| `process/reidentifier.py:294` | `!!! Found missing yuid: {uu} from {recid}` |
| `process/reidentifier.py:390` | `Couldn't find YUID for record {recid}` |
| `process/phases/merge.py:298`, `:315` | `!!! Couldn't find YUID for internal record` |
| `process/phases/merge.py:346`, `:484` | `*** Could not reidentify {src}/{recid}` |
| `process/phases/merge.py:353`, `:473`; `merger.py:186` | `CLUSTER-ESCAPE` |
| `process/merger.py:149` | `OVERSIZED-CLUSTER: {yuid} has N members; merging the N largest` |

**Ignoring it costs** records missing from the output.

* An internal record that cannot be reidentified, or escapes its cluster,
  is skipped by merge: a Yale record is missing from LUX, and nothing
  else reports it.
* IDMAP-GAP is still built, but it is a hole identify should fill, and
  the same hole recurs every build.
* An oversized cluster is merged from its largest members only. Today that
  is "anonymous": 88k europeana people.
* Each line should name the internal record, the cluster and its size.
  `identity_conflicts.jsonl`, from identify, belongs with these.

### 2. `maps`: a record or part of one dropped while mapping (high)

| Where | Message |
|---|---|
| `process/base/acquirer.py:184` | `Failed to map record {id} for {source}: {e} [file:line]` (the record is not stored) |
| `process/base/acquirer.py:82` | schema validation errors (the record is dropped when `validate` is on); one line per error, naming no record |
| `sources/lux/final/mapper.py:822` | `Final mapper failed to find sane names in {id}, dropping` (a merged record dropped) |
| `sources/lux/final/mapper.py:114` | `Failed to get WM license for {id}` (the image is removed from the record) |
| `sources/lc/mapper.py:667`, `:741-743` | `Failed to split URI` for birth or death place (the link is dropped); three lines for one problem |
| `sources/dnb/mapper.py:434` | `Failed to build a DigitalObject with URI` |
| `sources/wof/mapper.py:226` | `FAILED: {coords}` (no geometry) |
| `sources/orcid/mapper.py:59`, `sources/fast/mapper.py:702` | XML the mapper could not parse (record lost) |
| `process/base/mapper.py:300` | `Found record without a URI??` (prints the whole record) |
| `sources/yale/library/mapper.py:107` | `Failed to remove {d} from ...` |

**Ignoring it costs** a record or a field silently missing. Grouped by
source and by the `[file:line]` the acquirer already reports, one bug
shows up as one row with a count, instead of thousands of lines.

### 3. `exports`: a merged record that does not reach the site (high)

| Where | Message |
|---|---|
| `process/phases/export.py:201` | `{yuid} errored in marklogic mapper: {e}` (the record is not exported) |
| `process/phases/export.py:285` | `*** {key} failed in the qlever mapper: {e}` (the record is not exported) |
| `sources/lux/qlever/mapper2.py:287`, `sources/lux/marklogic/mapper.py:127`, `:202` | unknown prefix, dates without seconds (field or search missing) |

**Ignoring it costs** records in the database that the public site never
shows; the record-level failures are the worst case of all of these. Some
qlever lines print the exception as a second line with no record.

### 4. `refs`: references that cannot be fetched or built (medium to high)

| Where | Message |
|---|---|
| `process/phases/reconcile.py:307` | `*** Failed to acquire any record for {name}/{recid}` (an internal record not mapped) |
| `process/phases/reconcile.py:412` | `Failed to acquire {rectype} reference: {source}:{recid}` |
| `process/merger.py:144` | `Reference to non-existent record {ident} in {source}` |
| `process/base/fetcher.py:41`, `:46`, `:52`, `:64`, `:84`; `sources/bnf`, `oclc`, `getty` fetchers | network disabled, invalid identifier, no response, HTTP status |
| `process/reconciler.py`, `reference_manager.py:483` | `Reference walk error in {id}` |

**Ignoring it costs** links in the merged records that lead nowhere, and
the same failures every build.

* Many are transient: a 5xx or a timeout.
* Accumulated, with the HTTP status, this is the input `lux refetch`
  wants, which today refetches everything a recordcache used.
* `reconcile.py:307` for an internal source is a lost Yale record. It
  belongs in `identity`'s priority, not here.

### 5. `fixes`: a curator's fix that did not apply (medium)

| Where | Message |
|---|---|
| `process/utils/xpath_ops.py:132` | `{operation} could not follow {p} (from {xpath})` |
| `process/utils/xpath_ops.py:145-176` | APPEND / UNLINK that does not fit the record |
| `process/utils/xpath_ops.py:258` | `Unknown operation` |

**Ignoring it costs** a correction on the sheet that silently does
nothing. Most are logged with no record or sheet row. The store has each
row's origin (`record_fixes` rows carry the sheet `row`), so a line could
name both. Bad rows are already left out at compile time (`left_out`).
These are the rows that compile but do not fit the record they meet.

### 6. Authority disagreements: into `diffs` (medium)

| Where | Message |
|---|---|
| `sources/wikidata/reconciler.py:59-60` | `WD: Record suggests {truth} and reconciler suggests {recommend} ... NOT making recommendation; but FIXME: add to log for manual check` |
| `sources/wikidata/reconciler.py:81` | `Wikidata value in record ... but NOT found from reconciliation! FIXME: add to log for manual check` |
| `sources/oclc/reconciler.py:83-86`, `:112` | the same for VIAF |

**Ignoring it costs** a match not made because the source record's own
Wikidata or VIAF id disagrees with the identifiers. Either the source has
a wrong id or an identifier is wrong. The code asks for exactly this log
(the FIXMEs). It is the same question as `diffs` (a prediction refused),
so it fits there as `conflict: "record_disagrees"`, with the reconciler,
`truth` and `predicted`, rather than as a kind of its own.

### 7. Merge oddities: into `merges` at a lower level (low to medium)

| Where | Message |
|---|---|
| `process/merger.py:237-245` | `Strange creation influences - different counts!` (then dumps both) |
| `process/merger.py:279`, `:800` | Type creation / unknown activity type with parts |
| `process/merger.py:311`, `:323` | multiple features; unknown `defined_by` value |
| `process/merger.py:744` | `Record's timespan: {rts}` (half of a two-line message) |
| `process/merger.py:1002`, `:1066` | broken `referred_to_by`; no `digitally_shown_by` or `access_point` |
| `process/merger.py:1087`, `:1095` | unknown base or merge source |
| `process/merger.py:1140` | `No id in equivalent[0]` |
| `process/merger.py:124` | `Failed to split uri` (the member is skipped) |

**Ignoring it costs** a merge that keeps one side's value and drops the
other's: data-quality loss, not record loss. The Unknown-source ones mean
a source missing from the merge order, which is configuration, and is
worth one line per source, not per record.

### 8. `loads`: records a load skipped (medium; partly counted already)

| Where | Message |
|---|---|
| `process/base/loader.py:861` | skipped a record: identifier not usable |
| `process/base/loader.py:972` | `Failed to store {id}` |
| `process/base/loader.py:636`, `sources/bnf/loader.py:43`, `sources/fast/loader.py:100-103`, `sources/yale/archive_loader.py:73-78`, `sources/ashmol/loader.py:99`, `sources/mds/loader.py`, `sources/wikidata/loader.py:103` | a record or file that would not parse |
| `process/base/index_loader.py:136`, `sources/lux/final/index_loader.py:51` | `Dropping name as too long` (18 on the box) |

**Ignoring it costs** a record never in the datacache, so missing from
everything after. Several loaders already end with a count
(`not_json_names`, `outside_namespace`). These would complete that.
Lower priority: a load is one step, and its log is read.

### 9. Names (low)

`process/base/reconciler.py:93`, `:98` (`None in Name language` /
`classifications`): only that name's language or class is lost for
matching. Could join `maps` at a low level.

## Corrections

* `reference_manager.py`'s idmap errors are in `manage_identifiers`, which
  nothing calls any more: identify replaced it. They cannot fire.
* `sources/lux/qlever/mapper.py` is the old QLever mapper. Export uses
  `mapper2`, and no configuration names the old one, so its warnings
  cannot fire either.
* `wof/mapper.py:226` re-raises, so the acquirer's mapping failure
  already reports it.

Identity, maps and exports are built as event kinds in PR #518.

## Not an event log: a finding

**`Deadlock in bnf_data_cache while deferring`.**

* Hundreds of these in bnf's load on the box (106 of one pattern, more
  with other ids).
* Each worker ended with `~50 deadlocked batch(es) were committed one
  write at a time (~25,000 writes)`.

The message says it: workers are writing the same keys. In bnf's dump the
same record is in more than one file, so two slices both load it.

* Nothing is lost, but the load is slower.
* Which copy wins is a race: the datacache is not deterministic for
  those records.
* Worth finding the duplicates: are they the same record, or different
  versions? Then dedupe them or pick one, rather than logging them.

## Counting them on the build server

The patterns above are from the code, and the box has no reconcile or
merge runs. On the build server this counts a phase's warnings by
pattern (numbers folded to N):

```
cd <log_dir>
cat reconcile-*/w*.log merge-*/w*.log export-*/w*.log 2>/dev/null \
  | grep -E " (WARNING|ERROR|CRITICAL) " \
  | sed -E 's/^[0-9:]+ +//; s/[0-9]+/N/g' | cut -c1-100 \
  | sort | uniq -c | sort -rn | head -60
```

Builds' steps are under `build-*/<phase>/`, so use
`build-*/reconcile/w*.log` and so on for those.
