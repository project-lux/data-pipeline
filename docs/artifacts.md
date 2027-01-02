# Artifacts: generated files with a record of when and how

What an artifact is, how one is configured, made, checked and read; the
four stores of changes applied at mapping (entity judgments, record edits,
record rules, pairs); each artifact LUX has; and the source indexes, which
are artifacts derived from the sources' records.

## Why

A build reads a number of files that are neither source data nor
configuration: the replaced Getty ids, the language identifiers, the
curators' Google Sheet, Wikidata's `differentFrom` pairs, the tables the
record rules read. A file made by hand, by a one-off script or by a
command that leaves no trace says nothing of how old it is, what made it,
or when it should be made again: the language file this pipeline once read
was a 2022 snapshot with no generator anywhere, hundreds of its entries
out of date.

An **artifact** is such a file (or a few files made together) with:

* a configuration record saying how to make it, kept in pipeline-configs
  beside the sources, so its URL, endpoint or query changes without a code
  change;
* a way to make it from that record: a generator class that computes it, or
  a download, configured with the same keys a source's downloads use
  ("Downloaded or generated");
* the sources it is derived from, if any, named in the record and checked
  to be loaded before it is made ("Sources an artifact needs");
* an entry in a manifest saying when it was made, by which code and which
  configuration, and what it should checksum to;
* an age after which it is stale enough to warn about, and one after which
  it is an error ("Stale: warnings and errors").

`lux artifact --type <name>` makes it again and updates the manifest.

Files with no generator are not artifacts. A file curated by hand that
cannot be made again moves into the codebase beside the code that reads
it, and an artifact copies it in ("The other files").

## Layout

* `artifacts_dir`: an optional base key, falling back to
  `<data_dir>/artifacts` as `backup_dir` falls back to `<data_dir>/backups`.
  Relative paths resolve against `base_dir` like the other directories.
* `<artifacts_dir>/manifest.json`: one entry per artifact made at least
  once, kept by `ArtifactCache` (see "The cache and the manifest").
* `<artifacts_dir>/<file>` for each file an artifact lists; subdirectories
  allowed (`sameAs/google.csv`).
* `<indexes_dir>/artifacts/<file>` instead for an LMDB file (`.lmdb`: the
  compiled stores, and the source indexes once they are artifacts:
  "Source indexes"), since `indexes_dir` may be a faster disk than
  `artifacts_dir`. With `indexes_dir` not set (it defaults to
  `data_dir`) the two are the same directory. Making one again removes a
  copy left in `artifacts_dir` from before; until then it is missing (an
  error, which says so).

## Configuration records

Artifacts are configuration records of a new `type`, `"artifact"`, filed by
`Config.handle_config_record` into `cfgs.artifacts` (name to record). In
pipeline-configs they are a sub-config store like sources and maps:
`subs/artifacts_cache/<name>.json`, registered by one `config`
record, `system/config_cache/artifacts.json`, the same shape as
`maps.json`.

```json
{
  "name": "getty_replacement_uris",
  "type": "artifact",
  "generatorClass": "lux_pipeline.artifacts.getty.ReplacementUris",
  "files": ["getty_replacement_uris.json"],
  "maxAgeDays": 90,
  "maxShrink": 0.5,
  "endpoint": "https://data.getty.edu/vocab/sparql",
  "query": "SELECT ?from ?to WHERE { ?from <http://purl.org/dc/terms/isReplacedBy> ?to }"
}
```

Keys every artifact has:

| Key | Meaning |
|---|---|
| `name` | required; the record's key, as for sources |
| `type` | `"artifact"` |
| `generatorClass` | the generator, resolved with `importObject` (`process/utils/objects.py`) like every `*Class`. Optional when the record has a download key (`input_files`, `remoteDumpFile`, `downloaderClass`): it then defaults to `lux_pipeline.artifacts.download.Download` ("Downloaded or generated"); with neither, `lux config check` says nothing makes it |
| `files` | required; the files the artifact is, relative to `artifacts_dir`, unique across artifacts, no `..` |
| `sources` | optional: the sources the artifact is derived from, by name (`["wikidata"]`). Each must be configured and loaded before the artifact is made ("Sources an artifact needs") |
| `maxAgeDays` | optional; older than this is stale, a warning. Absent or `null`: never stale by age |
| `errorAgeDays` | optional; older than this is an error ("Stale: warnings and errors"). Absent or `null`: never an error by age |
| `maxShrink` | optional, default `0.5`: refuse to replace a file whose row count drops by more than this fraction (a SPARQL endpoint that answers with nothing) unless `--force` |
| `maxGrowth` | optional, no default (no limit): refuse to replace a file whose row count grows by more than this share (`0.25`: a quarter more) unless `--force`. A file never published before is not judged; one published with 0 rows is judged as from 1, so any real growth from it needs `--force`. For an artifact whose rows change identity in bulk when someone edits its source (the curators' sheet, the AI links) |

Everything else in the record is the generator's own: an endpoint, a query,
a sheet id, which properties to keep, or a download's URLs. Every setting a
generator reads is written out in the pipeline-configs record, defaults
included, so the record is where to look to see the URL or query in use and
where to change it; the class's `optional_keys` defaults are only a
fallback for a record that leaves one out. Each generator class lists its keys
(`required_keys`, and `optional_keys` as `{key: default}`) and
`lux config check` checks them (`config_checks.ArtifactCheck`): a
required key missing is an error; a key neither the generator nor the
catalogue knows is a warning, not an error, since the catalogue never
forbids a key, but a typo would be silently ignored. The catalogue in
`config_schema.py` has an `ARTIFACT` table for the common keys.

Records are read, never instantiated by `instantiate_all`: a generator is
built only when `lux artifact` runs it. Its `__init__` opens nothing (the
rule for every component).

## Generators

Artifacts have their own part of the package, `lux_pipeline/artifacts/`,
beside `lux_pipeline/sources/` (a namespace package like the rest: no
`__init__.py`):

| Module | Holds |
|---|---|
| `artifacts/base.py` | `ArtifactGenerator`, the base class |
| `artifacts/cache.py` | `ArtifactCache`: the files, `manifest.json`, staleness |
| `artifacts/getty.py` | `ReplacementUris` (`getty_replacement_uris`) |
| `artifacts/languages.py` | `LanguageTypes` (`type_overrides`) |
| `artifacts/download.py` | `Download`, the generator of a downloaded artifact; `download_problems` |
| `artifacts/sheets.py` | `SheetArtifact`, the curators' spreadsheet (`google_sheets`), over `process/sheets.py`'s `SheetImport` |
| `artifacts/pairs.py` | `PairFile` (a CSV of pairs made outside), `SparqlPairs` (pairs a SPARQL endpoint gives: `wikidata_differents`) |
| `artifacts/pairs.py` `NtPairs` | `dnb_mappings`, `bnf_links`: downloaded N-Triples (or a tar of them) whose links are pairs |
| `artifacts/wikidata.py` | `SourceDifferents` (`wikidata_source_differents`: different records of one authority, through Wikidata) |

An artifact does not need a configured source unless its record names one
in `sources`. A generator without `sources` reads public services (SPARQL
endpoints, downloads) or files, never a source's datacache, so an
installation without Wikidata as a source still gets `type_overrides` for
languages. An artifact that is by nature derived from a source's data
(the `differentFrom` pairs in the wikidata datacache would be) names it ("Sources an artifact needs").

The base class:

```python
class ArtifactGenerator:
    required_keys = ()
    optional_keys = {}     # {key: default}
    needs_sources = ()     # the default for a record without "sources"

    def __init__(self, config, cfgs, progress=null_progress, sources=None): ...
    # self.sources: {name: source configuration} of the record's sources

    def generate(self, out_dir):
        """Write every file in config["files"] under out_dir (a temporary
        directory with the same relative layout). Return
        {relative path: row count}."""
```

Generators log through `lux_pipeline` and never print.

## Downloaded or generated

An artifact is made in one of two ways, chosen by its record:

* **generated**: `generatorClass` names a generator that computes the files
  (a SPARQL query, a sheet, a pass over a datacache);
* **downloaded**: the record has the download keys a source has, and the
  files are fetched as they are.

A downloaded artifact uses a source's download keys and code, not new ones:

| Key | As for a source, except |
|---|---|
| `input_files` | `{type: [{"url", "path", "checksum", "decompress"}]}`; each `path` is relative to `artifacts_dir` and must be one of `files`; the type (`records`, …) is not used |
| `remoteDumpFile` + `dumpFilePath` | one URL and the file it is saved to, `dumpFilePath` being one of `files` |
| `rsync`, `s3` | the same entries; see below |
| `download_verify_ssl` | the same, and the base configuration's applies too |
| `download_connections` | the same: connections to fetch each big file over (default 1) |
| `downloaderClass` | optional, default `BaseDownloader`: a subclass finds the real URL behind a splash page (`get_urls`, `get_value_from_json`, …), as sources' do |

`artifacts/download.py`'s `Download` is the generator a record with any of
these keys and no `generatorClass` gets. It builds the record's
`downloaderClass` (nothing opened in `__init__`), takes its `get_urls()`,
points each entry's `path` into `make`'s temporary directory instead of
`dumps_dir`, and runs `BaseDownloader.process` on each: streamed to
`.part`, the `checksum` checked, the same `User-Agent`, the bar following
the transfer. So everything `lux download` does for a source, an artifact
download does too, and a fix to one is a fix to both. Rows are counted by
the file's kind (`line_rows` for CSV, TSV, N-Triples and JSON lines, also
compressed: gz, bz2, z; `json_rows` for JSON; None otherwise), so `maxShrink` checks a
download that comes back nearly empty.

An `rsync` or `s3` entry brings a directory, not a list of files known in
advance, while an artifact's manifest has an entry per file. Neither is
supported for an artifact: `lux config check` says so, and `Download`
refuses.

* A `downloaderClass` alone also makes a record a download (a splash-page
  downloader finds its own URLs). A record with both a `generatorClass`
  and download keys is a `lux config check` warning (the generator makes
  it), unless the generator is itself a `Download` (`NtPairs`,
  `TableDownload`: a download that is also a store member;
  `config_checks.ArtifactCheck.downloads`).
* `BaseDownloader.get_urls` carries an `input_files` entry's `checksum` to
  `process`, so a checksum configured on an artifact's or a source's
  `input_files` is checked.

## Sources an artifact needs

A record names the sources it is derived from
in `sources`, replacing the generator class's `needs_sources` (which the
record's key overrides; a class may still give a default). The link is a
checked dependency, not documentation:

* `lux config check`: each named source must be configured (an error).
* `lux artifact` making it: before the generator runs, each source must be
  configured and its datacache loaded, meaning it holds at least one record
  (`latest()` is not the empty cache's `0000-01-01T00:00:00`); otherwise an
  error naming the source and how to load it (`lux load --source
  wikidata`), and nothing is made. This is the early error: a global
  `differentFrom` built from an empty wikidata datacache would be an empty
  file, or worse a short one.
* The generator is given the sources' configurations
  (`self.sources`, `{name: config}`) and opens their caches in `generate`,
  never in `__init__`.
* Stale: a source whose datacache has records newer than the artifact
  (`latest()` later than `generated_at`) makes the artifact a warning
  ("Stale: warnings and errors"). `latest()` reads one entry off the
  datacache's `insert_time` index, which data caches keep
  (`TIME_INDEX = True`; `lux pg-maintain --drop-time-indexes` leaves it).

Checking a source needs its datacache, so `lux artifact` builds the caches
of the named sources (and only those, `ArtifactCache.datacache`, not the
sources) when an artifact has `sources`, and `ArtifactCache.close` shuts
them; `lux build` closes them before its first phase. An artifact without
`sources` needs no database. Listing, when a datacache cannot be reached,
reports the source check as unknown rather than failing. `lux initialize`
suggests `lux artifact --stale` when the configuration has artifacts.

## The cache and the manifest

`ArtifactCache` (`artifacts/cache.py`) is `artifacts_dir`, and the only
thing that writes in it. Every write updates `manifest.json` as part of the
write, so the manifest cannot drift from the files: there is no separate
"now record it" step for a generator or a command to forget. Readers go
through it too.

It holds what concerns the directory, the manifest and the sources:

| Method | Does |
|---|---|
| `artifact(name, entry=None, check_sources=True, now=None)` | the `Artifact` of a configured artifact (`ArtifactError` when there is no record) |
| `entries()` | the manifest, `{name: entry}` |
| `home(rel)` / `file_path(rel)` / `old_copy(rel)` | where a file goes (an LMDB file under `indexes_dir`) |
| `datacache(source)` / `source_state(source)` / `source_step(source, name)` / `close()` | a source's datacache, when it was last written to, what mends it |
| `disabled(name)`, `make_order(names)`, `versions(names)` | across artifacts |
| `status(now=None)` | a row per artifact (`Artifact.status_row`), the manifest read once |
| `set(name, files, generator=None, seconds=None, force=False, ...)` | publish `files` (`{relative path: (temporary path, rows)}`) as artifact `name` |
| `check(name=None)` | recompute sizes and md5s against the manifest |

`Artifact` (`artifacts/artifact.py`) is one artifact: its record, its
`ArtifactRecord` (`files`, `members` less the disabled ones,
`disabled_members`, `inputs`, `sources`, `is_index`, `generator`,
`sha256`) and its manifest `entry`, each read once, and what is asked of
that one artifact:

| Method | Does |
|---|---|
| `path(file=None)` / `file_name(file=None)` | the artifact's file (`file` for one with several); `None` when missing |
| `stale()` / `stale_step()` | `None`, or `(level, why)` / `(level, why, do)` (see "Stale: warnings and errors"); built with `check_sources=False` it does not read the sources' datacaches |
| `cannot_make_steps()`, `needed_problems()`, `source_steps()` | what stops it being made (see "What `lux artifact` shows") |
| `make(force=False, params=None)` | build the record's generator (`build_generator`), run it into a temporary directory, `ArtifactCache.set` the result |
| `stand_in(paths, force=False)` | publish existing files as it ("Stand-ins") |
| `status_row()` | its row of `status` |

An `Artifact` answers from the manifest as it first read it, so one is
built for each question (`cache.artifact(name).stale()`), not kept; the
members and inputs it asks about share that reading and are each built
once. `make` and `stand_in` read the manifest again.

It is not an `FsCache`: an artifact is a file of any format (CSV, N-Triples,
JSON), not a JSON record, and has several files under one name. It borrows
`FsCache`'s ways: temporary file then `os.replace`, and `manifest.json`
written normalized (2-space, sorted, `/` unescaped) so it diffs well.

`set`:

1. checks each listed file exists, and its row count against the manifest's
   (`maxShrink`; `force` passes);
2. renames each into place (temporary files are made in
   `<artifacts_dir>/.tmp-<name>-<pid>/`, or for an artifact whose files are
   all LMDB in `<indexes_dir>/artifacts/.tmp-…`, on the same filesystem, so
   atomic per file);
3. updates the artifact's entry in `manifest.json`: under an `fcntl` lock on
   `manifest.json.lock`, read the file, replace the entry, write a temporary
   file and rename it, so two artifacts made at once cannot lose each
   other's entries;
4. removes the temporary directory, on failure too. A failed run leaves the
   previous files and entry as they were.

`Artifact.make` is what `lux artifact` calls; `params` hands the generator
what the command adds for one run (`--read`: the sheet from an export).
Code that writes an artifact's files itself calls `set` with what it wrote,
and gets the same checks and manifest entry.

`Config.artifacts_cache` is built on first use, not at construction, like
the other lazily opened stores.

`manifest.json`:

```json
{
  "getty_replacement_uris": {
    "generator": "lux_pipeline.artifacts.getty.ReplacementUris",
    "generated_at": "2026-11-18T14:02:11+00:00",
    "seconds": 4.2,
    "files": [
      {"path": "getty_replacement_uris.json", "size": 8226003,
       "md5": "…", "rows": 40606}
    ],
    "code": {"commit": "12cb4b5…", "dirty": false, "version": "0.1.0"},
    "config": {"commit": "d4e202d…", "dirty": false,
               "path": "/…/subs/artifacts_cache/getty_replacement_uris.json",
               "record_sha256": "…"}
  }
}
```

* `generated_at` is in the entry, not taken from the files' mtimes, so
  copying or restoring the directory does not make an artifact look new.
* `code.commit` / `dirty`: `git rev-parse HEAD` and `git status --porcelain`
  in the checkout `lux_pipeline` was imported from; `null` when it is not a
  checkout. `version` is the installed `lux-pipeline` version.
* `config.commit` / `dirty`: the same for the record's file
  (`Config.record_origins`), `dirty` for that one file
  (`git status --porcelain -- <file>`); `null` outside a checkout (a
  configuration directory that is not a git repository).
* `config.record_sha256`: SHA-256 of the record as read
  (`json.dumps(record, sort_keys=True, separators=(",", ":"))`). It catches
  a local edit the commit does not, and can be compared after the config
  repo has moved on.
* `rows`: the generator's count (lines of a CSV, keys of a JSON object,
  bindings of a SPARQL result), for the shrink check and for `--list`.

## Stale: warnings and errors

A stale artifact is a **warning** (it should be made again, and
a build can still use it) or an **error** (a build should not start with
it). `Artifact.stale()` returns `(level, why)`, or None when the
artifact is current; when several apply, the error is the one reported.

Errors:

* it has no manifest entry, or a listed file is missing;
* `generated_at` is more than `errorAgeDays` ago (`errorAgeDays: 365`: a
  year-old artifact is an error);
* a source in its `sources` is not configured, or its datacache is empty:
  it could not be made again here.

Warnings:

* `generated_at` is more than `maxAgeDays` ago;
* its record's SHA-256 differs from `config.record_sha256` (the URL, the
  query, the sheet, the filters changed);
* `generatorClass` differs from `generator`;
* a source in its `sources` has datacache records newer than
  `generated_at`: the source was loaded or harvested since. A source kept
  up to date by harvesting raises this after every harvest; `lux artifact
  --stale` after the harvest clears it;
* its generator left something out when it was made (the entry's
  `left_out`, `[{"origin", "problem"}]`: a store's bad rows), until it is
  made without any;
* it is a stand-in (`"stand_in": true`, "Stand-ins" under `lux artifact`),
  until its generator makes it.

A new code commit alone does not make an artifact stale (it changes on
nearly every merge); the manifest records it so a file can be traced to the
code that made it. A checksum that no longer matches is reported by
`--check` as damaged, an error.

Where the levels count:

| Where | A warning | An error |
|---|---|---|
| `lux artifact` (`--list`), `lux list --artifacts` | `warning: why`, and the step that mends it | `error: why`, and the step that mends it |
| `lux artifact --stale` | made again | made again |
| `lux testinstall`'s artifacts check | listed, the check passes | the check fails |
| `lux build`, before its first phase | logged | with its artifacts phase, refused only when making it cannot mend it (a source not configured or not loaded: `Artifact.cannot_make`); without that phase (`--skip artifacts`, `--from reconcile`), refused; `--force` starts it either way |
| `lux build`'s artifacts phase (`lux artifact --stale --type google_sheets`) | made again; one not made leaves the build carrying on | made again; one not made stops the build after that phase (`--force` carries on) |
| `Config.artifact_path` (mappers, the reference manager, in workers) | logged once per process | logged at error level once per process; the worker carries on, as with a missing file |

### What `lux artifact` shows

The listing is ordered by what the operator has to do, not by name. Each
artifact is marked by what it needs:

* `✓`: current.
* `↻`: `lux artifact --stale` makes it again.
* `✗`: a step first. Making it again cannot mend it (`cannot_make`), so
  `--stale` leaves it and `lux build` refuses to start on one that is an
  error.
* `·`: a manifest entry with no record.

The listing is a tree: each store, or artifact with inputs, that nothing
else is made from, with its members and inputs under it, then every artifact
that is neither. A member in several stores is listed in full the first
time and as `(above)` after that. Under an artifact marked `✗` come the
reason and the step that mends it (`→ lux load --source aat`,
`→ configure source …`). A store blocked by a member says only that it
waits for it: the reason and step are under the member. The last lines say
what to run next. `--no-ui` prints the same lines without colour, which is
what `lux build`'s artifacts phase logs; `--json` gives the rows.

The step is data. `Artifact.stale_step` is `stale` with a third item,
`do`: mostly `lux artifact --type NAME`, which `--stale` does. Other values:

* a left-out row: mend it at its origin, then make it again;
* a member or input not configured: `lux config edit`;
* an input disabled: `lux config unset NAME disabled` (a disabled member is
  left out of its stores, so needs no step).

`Artifact.cannot_make_steps` gives `[(why, do)]`. Its sources' steps come
from `ArtifactCache.source_step`: `lux load --source S` for an empty
datacache, or configuring
the source (or taking it out of `sources`). A generator's own come from
`blocker_steps`: an index fed by a load with no rows gives
`lux load --source S`. `cannot_make`, `source_problems` and `blockers` are
the same as text (`base.said`: `why: do`). Every `status` row
(`Artifact.status_row`) has `do` and `blocked` (`[{"why", "do", "via"}]`,
`via` the member or input a reason comes from).

After making (`--stale`, `--type`, `--all`, `--source`, `--from-file`),
`lux artifact` ends with a summary:

* counts of what it made, what failed and what it left;
* one line per artifact (rows, time, any stand-in or rows left out), with
  the reason and step under each one that failed or was left (a shrink past
  `maxShrink` names `--force`);
* what is still an error, which stops `lux build`, and what is still a
  warning.

A store `--stale` left is not made again because one of its members was.

A worker never stops for an artifact: by the time it reads one the build is
under way, and the place to refuse is before it starts. Reading one not
made yet but still found in `data_dir` is a warning.

## Reading an artifact

`Config.artifact_path(name, file=None)` is `artifacts_cache.path`. `file`
is the file's name: which one, for an artifact with several, and the name
it had in `data_dir` before artifacts (for an artifact with one file, only
that), so a reader needs no knowledge of the record. With:

* a warning, once per process, when the artifact is stale (several mappers in
  each of many workers read the same files);
* until it is made, or when the configuration has no record for `name`,
  `<data_dir>/<file>`, with a warning;
* `None` when the file exists in neither place; readers skip a missing
  file, or warn.

Most artifacts are not read this way at all: the files that are members
of a store (`type_overrides.json`, `getty_replacement_uris.json`,
`xpath_fixes.json`, the CSVs of pairs) are read only by the store's
compile, and mappers, reconcile and identify read the stores
(`JudgmentStore`, `FixesStore`, `TableStore`, `PairsStore`).

## `lux artifact`

A `BaseHandler` (sequential, one-shot; gets a run record from
`_entry.start_record` like the other one-shot commands):

| Option | Does |
|---|---|
| (none), `--list` | every configured artifact: files, rows, age, max age, current, or warning / error and why |
| `--type NAME[,NAME…]` | make these again |
| `--stale` | make every stale one again, warning or error |
| `--all` | make every one again |
| `--check` | recompute sizes and md5s against the manifest; exit 1 on a mismatch |
| `--force` | past the shrink check and the build guard |
| `--json` | `--list` / `--check` as JSON (for the web UI) |
| `--type NAME --from-file [FILE=]PATH` | publish existing files as artifact NAME instead of running its generator: a stand-in (below) |
| `--type NAME --read PATH` | make artifact NAME with its generator reading PATH instead of what it reads by default, for a generator that takes one (`ArtifactGenerator.reads_file`): `google_sheets` from an `.xlsx` workbook or a directory of `<tab name>.csv` files. The generator runs, so it is made, not a stand-in; its entry's `from` names the file |

Making an artifact refuses while a build runs (`Runs.refuse_while_building`):
mappers read these files as they start, so workers would see different
versions. Listing and checking never refuse.

The curators' sheet is made this way too: `lux artifact --type
google_sheets`. `lux build`'s artifacts phase makes it every build, stale
or not, since the curators change the sheet between builds: `lux artifact
--stale --type google_sheets`, every stale artifact and the sheet in one
make order, so a store compiled from the sheet and from something else
stale is compiled once. A configuration with no `google_sheets` record
leaves out the `--type` (`build.sheet_configured`). The phase is not given
`--force` (which would also replace a file that shrank past its
`maxShrink`); when it fails, the build checks the artifacts again and
stops only on one still an error. So the sheet failing to come (Google
down, no token) leaves the build carrying on with the copy there is, and
stopping only when there is none.

### Stand-ins

Old data is better than none: when a generator cannot run (an endpoint
down for a day) and a store cannot be compiled because a member was never
made, a copy of the file can stand in. `lux artifact --type NAME
--from-file PATH` (`Artifact.stand_in`) publishes files that exist
already, typically the copy still in `data_dir`, as artifact NAME. `FILE=`
says which of the record's files PATH is, needed only when it has more
than one; each needs one. The files are copied (the originals stay), counted
and checked as a made artifact's are (the shrink check, `--force`), and the
entry gets `"stand_in": true` and `from`: `{"files": {FILE: {"path",
"md5", "modified"}}}`.

* It is a warning until its generator makes it ("a stand-in, published from
  PATH (changed DATE), not made by its generator"), so `lux artifact
  --stale` tries the generator each time and keeps the stand-in while it
  fails.
* Its age counts from when it was published, not from the files' dates: a
  file from 2023 would otherwise be past `errorAgeDays` at once, an error
  that stops the build the stand-in is there for. The warning gives the
  date instead.
* The stores compiled from it are made again, as for a made member; a store
  with another member never made waits for it (a warning, not a failure),
  so stand-ins can be given one after the other.
* A store cannot be a stand-in: it is compiled from its members.

Also:

* `lux testinstall`: a last check listing missing and stale artifacts (a
  warning-level one is a warning; an error-level one fails the check).
* `lux list --artifacts`: `list.artifact_rows`, as `--maps` uses `map_rows`.
* `lux config check`: the record checks above; `config_store` gets
  `ConfigError`s for an unknown generator key and an overlapping `files`
  entry.
* The web UI's config page shows the records with no change (it lists every
  store). The artifacts page (list, check, "make again" through the runner) is
  `/artifacts` (docs/web.md).
* `lux backup` takes no artifacts but the index artifacts ("Source
  indexes"): the others can be made again, and the manifest says how.

## Applied changes: judgments, edits, rules and pairs

Many artifacts are not read as data but applied as changes. They fall
into four families. Each family is one compiled store, built by the same
machinery from member artifacts:

| Family | Keyed by | Applied | Members |
|---|---|---|---|
| **entity judgments** | a URI | `Mapper.post_mapping`, wherever the URI occurs: the record itself, its references, its equivalents | `getty_replacement_uris`, `type_overrides`, `unidentified_people_ulan`, `ndl_subject_redirects`, the sheet's Replacements tab; AI class overrides ([ai-artifacts.md](ai-artifacts.md)) |
| **record edits** (`record_fixes`) | one record | `Mapper.post_mapping`; rows for the merged record in the merged mapper | the sheet's Fixes tab (cycle breaks and `part_of` / `broader` links to remove among them) |
| **record rules** (`rule_tables`) | a pattern in the record's content, and a table | `Mapper.post_mapping`, for the sources each rule lists | the sheet's Parenthetical Places tab; `place_parentheticals`, generated from the library's place names and LCNAF; `periods_by_name`, generated from the library's and LCSH's datacaches; `ils_ycba_links`, downloaded from YCBA's S3 bucket |
| **pairs** (`pairs`) | a pair of URIs | reconcile (`GlobalReconciler`) and identify; a different-from pair also at mapping (`trash_different_from`) | the sheet's Same As and Different From tabs, `wikidata_differents`, `wikidata_source_differents`, `wikidata_merged`, `getty_differents`, `yul_wiki_recon`, `ai_links`, `dnb_mappings`, `bnf_links`, `periods_by_name` |

### When: at mapping

The datacache is the source's view; the recordcache is our representation
of it, and every build regenerates it whole (`lux build --clear`, every
two weeks). So every change is applied as a record is mapped, and the
recordcache holds the changed record. Reconcile, identify and merge then
read records whose ids and classes already agree. A change to a store
takes effect at the next build.

Every record of a build must be mapped with the same version of each
store. Making an artifact is refused while a build runs, so this holds.
The build's run record names each store's manifest entry, so `lux show`
can say which version a record was mapped with.

The order in `post_mapping`:

1. `fix_links`, which makes every id canonical;
2. entity judgments, which match canonical URIs;
3. `trash_different_from`;
4. rules;
5. record edits, which still win.

All four stores are LMDB, in `<indexes_dir>/artifacts` ("Layout"). A worker reads only the
keys it needs instead of loading every file at start, and the processes
on a machine share one copy in the page cache.

### Compiling

Each member artifact keeps its own file in its own shape:
`type_overrides.json` stays `{uri: class}`, the replaced Getty ids stay a
SPARQL result, and the sheet stays a sheet. A member's generator class
says how its files become entries of a store:

```python
class ArtifactGenerator:
    def judgments(self, files):
        """Yield (uri, judgment) for the entity judgments."""
        return ()

    def fix_rows(self, files):
        """Yield record_fixes rows (dicts, the fields below)."""
        return ()

    def table_rows(self, files):
        """Yield (key, value) for a rule's table."""
        return ()

    def pairs(self, files):
        """Yield (which, a, b): which is "equivs" or "diffs"."""
        return ()
```

`files` is `{relative path: absolute path}` of the artifact's made
files.

What generators of different bases share as members is a mixin, put
before the base: `artifacts/copied.py` `GivesTables` (`TableFile`,
`TableDownload`: each file the table `tables` names), `GivesJudgments`
(`UriJudgments`, `getty.SparqlUriJudgments`: each URI of a list given the
record's `judgment`) and `artifacts/pairs.py` `GivesPairs` (`PairFile`,
`SparqlPairs`, `NtPairs`, `PeriodsByName`: CSVs of pairs of a
`relation`). Each also has its `lux config check` problems
(`table_problems`, `judgment_problems`, `relation_problems`), which the
class's own `record_problems` adds where its order puts them.

The stores are artifacts themselves, and their input is other artifacts.
A new record key, `artifacts`, lists the members in order, for example
`"artifacts": ["type_overrides", "google_sheets"]`. It is checked like
`sources`:

* each member is configured (`lux config check`);
* each member is made and not an error before the store is built
  (`lux artifact`);
* a member made since the store was is a warning ("Stale: warnings and
  errors").

The stores' generators (`artifacts/stores/`) only compile and check.
The manifest entry's `rows` is the count per member. Every entry keeps
its `origin`: the member artifact and, for the sheet, the row number.
URIs are made canonical when the store is built.

* A store's generator is a `CompiledStore` whose `compiles` names the
  member method it reads (`EntityJudgments.compiles = "judgments"`); its
  `required_keys` is `artifacts`.
* `Artifact.build_generator` refuses to build a store whose member is not
  configured or is an error for its files (never made, missing, past
  `errorAgeDays`; the member's own `sources` are not checked: only its
  made files are read), and hands the store each member's generator and
  `{relative path: absolute path}`.
* The store's manifest entry keeps `artifacts`: each member's
  `generated_at` and files' md5s when it was compiled. A member whose md5s
  differ since is a warning ("m changed since it was compiled"); one made
  again with the same content is not. A member not configured is an
  error.
* A member switched off (`lux config set NAME disabled true`) is left
  out: the store is compiled from the others (`Artifact.members`,
  `disabled_members`), `lux config check` does not count it a problem,
  and a store compiled with it is a warning ("compiled with m, disabled
  since") until it is compiled again; enabled again, it is "changed". A
  disabled input is an error, as its reader's generator reads it.
* `lux artifact` makes members before their stores, and making a member
  makes every store compiled from it again (`ArtifactCache.make_order`);
  a store whose member failed is made from the files that member has from
  before, with a warning, and is not made only when it has none to use.
* `lux config check` (`config_checks.ArtifactCheck.member_problems`):
  `artifacts` on a generator that compiles nothing, a member listed
  twice, the store itself, a member not configured, a member whose
  generator does not implement the store's method, a cycle of stores.

### Entity judgments

The key is a canonical URI. The value is
`{"id": …, "type": …, "replaces": …, "origin": …}`; any of `id` and
`type` may be given:

* **`id`, a replacement URI.** Every reference and equivalent naming the
  URI names the replacement instead. The record whose own URI it is is
  dropped.
  A member may rename a whole namespace this way: `ndl_subject_redirects`
  (`artifacts/ndl.py`) replaces the `ndlna` (name authority)
  URI of every NDL subject heading loaded in `japansh` with its `ndlsh`
  one, because Wikidata's P349 does not say which of the two it is. The
  URI replaced must be canonical, so its namespace is a source's or in
  `other_external_matches`. `japansh` is loaded before it is made, and
  loading it again makes it stale.
* **`id: null`.** Links to the URI are removed: a reference keeps its
  label and class and loses its id. The unidentified ULAN people are the
  `unidentified_people_ulan` member, `{"id": null}` for each.
* **`type`, with an optional `replaces`.** Every reference and equivalent
  naming the URI gets the class; `replaces` limits this to nodes of that
  class (`type_overrides`: `Type` becomes `Language`, nothing else). The
  record whose own URI it is is retyped by `RETYPE`: the class changes
  and the properties move as Linked Art needs (Place to Type: `part_of`
  becomes `broader`; `defined_by` and `approximated_by` are dropped).
  `lux validate` catches what `RETYPE` misses. A class judgment must
  reach both the record and its references: Place to Type changes the
  idmap key (`##quaPlace` to `##quaType`), while Language to Type does
  not.
* **`id` and `type` together:** a record that should be another record of
  another class (the sheet's Replacements tab).

Chains are resolved when the store is built (`a` to `b` and `b` to `c`
store `a` to `c`); a cycle is an error.

Applying is one more step in `fix_links`' walk (`_walk_fix_links`),
which already visits every node. That walk covers:

* the record's own id and class;
* every nested reference;
* every equivalent.

The walk collects the URIs and reads them in one read transaction
(`Cursor.getmulti`).

Consequences:

* References reach reconcile, identify and merge already changed, so
  nothing after mapping follows a replaced id (the reference manager, the
  Getty fetcher and the reidentifier have no redirects of their own).
* Each `type_overrides` URI is the judgment
  `{"type": "Language", "replaces": "Type"}`, so references to a language
  become `Language` too.
* A retyped entity gets a new YUID, because its class is part of its key.
  The old YUID goes missing and expires after the retention window, and
  the entity's LUX URL changes.

**The store.** `artifacts/stores/entity_judgments.py` `EntityJudgments`
(`compiles = "judgments"`), one LMDB file (no lock file): database
`judgments`, canonical URI to compact JSON, and `meta` (`b"store"`: the
members' counts, chains, conflicts). `JudgmentStore` reads it (`get`,
`get_many` in one transaction, `meta`), opened once per process and file
(`JudgmentStore.opened`), on first use, never in a mapper's `__init__`.
With no `entity_judgments` record: a warning once per process, nothing
applied.

* A later member's `id`, or `type` with its `replaces`, wins over an
  earlier one's (a warning counts the URIs judged differently); `origin`
  is a list, one `{"artifact": member, ...}` per member that judged the
  URI. A URI or a replacement the configuration cannot make canonical is
  left out and counted, since `fix_links` drops such ids anyway; a
  replacement by itself keeps only its class. A chain keeps the URIs it
  went through in `via`; a judgment with no class takes the first one on
  its chain. The class names are checked against cromulent's model.
* Canonical URIs need each source's `fix_identifier`, and `lux artifact`
  reads the configuration without building the sources. Every mapper's
  `fix_identifier` reads only the identifier, so `Config.fix_identifier`,
  for a source with no mapper built, calls the mapper class's method on an
  instance whose `__init__` never ran (`Config.class_fix_identifier`).

**Applying.** `Mapper.apply_judgments` calls `JudgmentStore.apply`, which
reads the store's entries for every id in the record in one transaction
(`Judging.ids`: its own, its equivalents', every nested reference's but
access points' and `conforms_to`) and applies them (`Judging.apply`): the
record dropped when its own URI is replaced or judged null; a nested
reference renamed, or its id removed (label and class kept); an
equivalent renamed or removed, and not kept twice or naming the record
itself; a class given to every node it applies to.

* The record's class comes from its own URI's judgment, else from the
  first equivalent's that applies to its class (an LCSH heading linked to
  a Wikidata language).
* `Judging.retype`: the classes' parent properties (`PARENT_PROPERTY`:
  `part_of`, `member_of`, `broader`). A parent moves to the new class's
  property only when it is judged to be of the new class too; any other is
  dropped, since a concept's parent is not a place. Then every property
  cromulent's model does not give the new class goes (Place to Type:
  `defined_by`, `approximated_by`, ...), and the equivalents of the old
  class get the new one.
* **Order:** after `trash_different_from`, not before it as "When: at
  mapping" lists it: an equivalent the different-from index rejects must
  not give the record its class. A different-from pair naming a
  replacement does not remove an equivalent still naming the replaced id.
* `Acquirer.do_post_map` keys an external record by the class
  `post_mapping` left it with: a Place judged a Type is stored as
  `##quaType`, as its references ask for it. A Type become Language keeps
  `##quaType` (Language's parent class).
* `lux build`'s record has `artifacts`: each configured artifact's
  `generated_at` and md5s as the build starts (`build.artifact_versions`).
  `lux show` lists a record's judgments ("Seeing what a record got").
* A new or changed store takes effect at the next build with `--clear`:
  records mapped before keep the old references, and the acquirer returns
  stored records without mapping them again.

**Members.**

* `getty_replacement_uris`, `type_overrides` ("The artifacts").
* `unidentified_people_ulan`: `artifacts/copied.py` `UriJudgments`, a
  list of URIs copied in (a `CopiedFile`: `from`, `note`, a changed source
  a warning), each given the record's `judgment`, `{"id": null}`, origin
  its line: 34,356 ULAN ids, kept in the codebase
  (`lux_pipeline/sources/getty/data/unidentified_people_ulan.csv`) since
  Getty's current endpoint has no ULAN hierarchy. `artifacts/getty.py`
  `SparqlUriJudgments` makes the same list from a SPARQL endpoint that
  has one (the members, `gvp:broaderPreferred`, of "Unidentified Named
  People and Firms", `ulan:500355043`, and of its "Unidentified Named
  Non-Artists", `500780113`, without those group nodes, "temporary
  holding for revision", `500476273`, or Arup, `500514400`):

  ```sparql
  PREFIX gvp: <http://vocab.getty.edu/ontology#>
  PREFIX ulan: <http://vocab.getty.edu/ulan/>
  SELECT DISTINCT ?uri WHERE {
    { ?uri gvp:broaderPreferred ulan:500355043 } UNION { ?uri gvp:broaderPreferred ulan:500780113 }
    FILTER (?uri NOT IN (ulan:500780113, ulan:500476273, ulan:500514400))
  }
  ```
* `ndl_subject_redirects` (above).
* The sheet's **Replacements** tab (A: URI, B: replace with, a URI, `none`
  for no record, or blank; C: a Linked Art class; D: a note; B or C),
  read into `replacements.json`, a `google_sheets` file
  (`SheetImport.parse_replacements`), and given to `entity_judgments` by
  `SheetArtifact.judgments`, origin the sheet row. The sheet is the
  store's last member, so curators win. A bad row (A not a URI, B neither
  a URI nor `none`, C not a class, neither, a URI that cannot be made
  canonical) is left out, logged, and listed in the manifest's
  `left_out` (a warning until it is corrected): one bad row never stops
  the store. The judgments apply to every source's references.

A member switched off (`lux config set NAME disabled true`) is left out:
see "Compiling".


### Record edits: `record_fixes`

The Fixes tab's columns, `source, identifier, class, equivalent, path,
operation, argument`, plus `origin`. Compiled, not as the sheet has
them:

* **`argument`** is JSON, typed. The sheet's strings are converted once:
  `{…}` parsed, `"…"` unquoted, a number on a path ending `/value`.
* **`source`** is the source whose mapper applies the row, `merged` for
  the merged record (`sources/lux/final/mapper.py`), or `*` for every
  mapper.
* **`operation`** is one of (`process/utils/xpath_ops.py`):
  * `DELETE`; with the path `/`, the record is dropped.
  * `UPDATE`.
  * `APPEND`. Its path ends in a property name, and the rest of the path
    selects the nodes to append to (the record itself when the property
    is the only step). `/equivalent` appends the argument to the record's
    `equivalent`. `split_last_step` takes the last top-level step (a `/`
    inside a predicate or quotes does not count) and refuses one that is
    not a plain property name, or a `//` path. For each node the rest of
    the path selects: a missing property is created as a list; an equal
    value already in the list is not added again; a property holding a
    single value (`born`, `_label`) is left alone, with a warning to use
    `UPDATE`; each node gets its own copy of the argument.
  * `UNLINK` (`xpath_ops.unlink`): the path names a property and the
    argument the target's external URI. On the merged record, where
    references are LUX URIs, the target is resolved to its YUID when the
    row is applied: the mapper's `resolve_yuid` is None, and the merged
    mapper's (`Cleaner.resolve_yuid`) looks up the target's YUID for each
    reference's class in the idmap, then compares UUIDs. This is how
    `part_of` / `broader` links are removed: on the merged record,
    because merge combines those properties from every member, so
    removing one from a single source's record leaves the others.

Keys:

| Key | Rows | Looked up by |
|---|---|---|
| `<source>:<identifier>` | rows with an `identifier` | the mapper of that source, once per record |
| `uri:<URI>` | rows with an `equivalent` (one key per URI in it), and `*` rows | every mapper, for the record's own URI and each of its equivalents. A row applies when its `source` is this source or `*`, and its `class`, if any, is the record's class. The merged mapper looks up the merged record's equivalents |

A row with an identifier is filed under that alone, not also under its
equivalents. A row's `class` limits it to records of that class,
identifier rows too: the same Wikidata id can be mapped once per class.

The store is `artifacts/stores/record_fixes.py` `RecordFixes`
(`compiles = "fix_rows"`), read by `FixesStore`. The value of a key is
its rows as compact JSON, like the entity judgments, not zlib: the rows
are small. Each row keeps `n`, its place across the store (member order,
then row order), so a record found under several keys gets each row
once, in order; positional paths make the order matter.

**Checked when compiled** (`fix_row_problem`). A bad row is left out and
logged as an error naming the row (`google_sheets row 12`); the store is
made with the rest, so one typo in the sheet never holds back every other
fix. The rows left out are the manifest entry's `left_out`
(`[{"origin", "problem"}]`, from the generator's `left_out`), a warning
from `stale` (`lux artifact --list`, `lux build`) until the store is made
without any. Only a store with bad rows and no good one is not made. A
row is bad without:

* a known operation (upper-cased);
* a path that parses on a record;
* `/` only with `DELETE`;
* an argument for `UPDATE`, `APPEND` and `UNLINK`;
* a property as the last step of `APPEND` and `UNLINK`;
* an identifier or an equivalent;
* a `*` row with an equivalent and no identifier;
* a known `class`;
* an argument starting `{` that is JSON.

Left out with a warning naming the rows (and in `left_out` when the whole
row goes): a row whose source the configuration does not have; an
equivalent or `UNLINK` target the configuration cannot make canonical (a
row keeps its other equivalents). Two members changing the same path of
one record is a warning, and both are applied.

**Applying.**

* `FixesStore.opened` opens the store once per process
  (`Config.open_stores`, as for every store), never in `__init__`.
* `FixesStore.rows_for` looks up the record's `<source>:<identifier>`
  (less `##qua`) and the `uri:` keys of its id and its equivalents in one
  transaction, and keeps this source's and `*` rows of its class.
* `FixesStore.apply` applies them; `DELETE /` returns None for the
  record.
* `Mapper.apply_record_fixes` is the last step of `post_mapping`.
  `Cleaner.transform` calls it at its end, with the YUID's UUID as the
  identifier (`record_fixes_identifier`); a merged record it drops is not
  stored.
* Each fix converts the record to XML once, about a millisecond.
* With no `record_fixes` store made, no fixes are applied, with one
  warning per process.

`process/sheets.parse_fixes` keeps each fix's sheet `row`;
`SheetArtifact.fix_rows` gives it as the origin (a file made before:
`entry n`). `lux artifact --type google_sheets` (and so `lux build`'s
artifacts phase) makes the store again after the sheet (`make_order`).
`xpath_fixes.json` is the sheet artifact's file, read only by the store's
compile. `records.Journey` has `fixes`, `{source or "merged": rows}`, for
the record as stored (a fix that removed an equivalent no longer finds the
rows filed under it); `lux show` prints the rows, and so does the web UI's
record page.

### Record rules

A rule is a class and a table. The class says what to look for and how
to change the record; the table is data. A rule is a configuration
record in pipeline-configs, filed into `cfgs.rules`:

```json
{
  "name": "parenthetical_places",
  "type": "rule",
  "ruleClass": "lux_pipeline.artifacts.rules.places.ParentheticalPlace",
  "table": "parenthetical_places",
  "sources": ["lcnaf", "ils"],
  "classes": ["Place"],
  "mode": "replace"
}
```

* **`sources`** is required: the rule runs only in the mappers it lists.
  Add a source when its names turn out to fit.
* **`mode`** is per rule: `replace` (the default) or `add_if_none`, which
  fills a property only when the record has none (and `append` for the
  rules that add to a list).
* **`table`** names the table the rule reads. A curated table is a tab of
  the sheet (the `google_sheets` artifact); a generated or downloaded
  table is its own artifact.

Tables are compiled into one LMDB, keyed `<table>:<key>`. A record of a
class no rule covers costs one dict lookup.

The rules:

| Rule | What | Table |
|---|---|---|
| `ParentheticalPlace` | a Place named `Name (Parent)` gets `part_of` Parent. One parser, the library's, which also handles `(Abbey : Paris, France)`, `(Potsdam, Germany)` and `(X and Y)` | `parenthetical_places`: generated (`place_parentheticals`), the sheet's tab after it |
| `ParentheticalPlaceType` | a Place named `Name (Province)` or `Name (Italy : Province)` gets that type in `classified_as` | `parenthetical_place_types`: generated (`place_parentheticals`) |
| `PeriodComponents` | an LCSH heading's period components resolved by label to library periods; an unknown period is left out on its own | `periods_by_name`: generated from the library's and LCSH's datacaches |
| `IdentifierLookup` | a library record's `ils:yul:` number (in `identified_by`) adds `about` links to YCBA objects and exhibitions | `ils_ycba_links`: `ils-exhs.csv`, `ils-objs.csv`, downloaded from YCBA's S3 bucket (`TableDownload`) |

How they work:

* **Records.** `"type": "rule"`, filed into `cfgs.rules`; in
  pipeline-configs, the `rules` sub-config store (`subs/rules_cache/`).
  `ruleClass` (a `lux_pipeline.artifacts.rules.base.Rule`), `table`, `sources`
  required; `classes` (default: the class's), `mode` (one of the class's
  `modes`, the first its default: `replace`, `add_if_none`, `append`),
  `note`, and the class's own keys (`required_keys`, `optional_keys`, as
  an artifact generator's). `lux config check` (`config_checks.RuleCheck`):
  the class a `Rule`, the sources configured and the classes Linked Art
  classes (warnings for sources), the mode, the class's required keys and
  a warning for a key it does not know, and warnings for no
  `rule_tables` record and for two rules reading one table as different
  classes.
* **Tables.** One store, `rule_tables` (`artifacts/stores/rule_tables.py`
  `RuleTables`, `TableStore`), compiled from its members' `table_rows`,
  which yield `(table, key, value[, origin])`; `table` is the name a rule
  record's `table` reads, so one member can give several tables (the
  sheet). Keyed `<table>:<key>`, each value `{"value", "origin"}`. The
  rule class reading a table checks its rows (`Rule.table_row`: a key
  stripped, a `uri` value made canonical), so a bad row is left out when
  the store is compiled, logged and in the manifest's `left_out`, not met
  while mapping. Rows of a table no rule reads are not compiled (a
  warning); a key given twice keeps the later row.
* **Applied** by `Mapper.apply_rules` in `post_mapping`, after the entity
  judgments and before the record fixes (`artifacts/stores/rule_tables.py`
  `RuleSet`: the source's rules, built on first use, by class; one
  `get_many` for every key the class's rules could use). A rule's
  `keys(data)` says which keys it could use, `apply(data, found)` changes
  the record. Values a rule adds are canonical but not judged: a table
  naming a replaced URI keeps it (the entity judgments run first).
* **`ParentheticalPlace`** (`lux_pipeline/artifacts/rules/places.py`): the
  record's first primary name, else its `_label`; the text in its closing
  parentheses looked up whole first (as the LCNAF mapper did), then by
  the library mapper's parser (each side of a `:`, a comma's second then
  first part, either side of an `and`), each side stripped before it is
  looked up (the library mapper looked up `" Paris, France"` and fell
  back to France). `part_of` replaced (`replace`) or set only when there
  is none (`add_if_none`); never a place part of itself. Its table is the
  sheet's **Parenthetical Places** tab (A: the text in the parentheses,
  B: the place URI, C: a note), `parenthetical_places.json`, the fifth
  `google_sheets` file, given as table `parenthetical_places` by
  `SheetArtifact.table_rows`. The rule record lists `lcnaf` and `ils`
  (lcdgt, which shares the LCNAF mapper, has no places). The generated
  `place_parentheticals` (below) gives the table too, before the sheet in
  `rule_tables`, so a sheet row wins. Punctuation after the closing
  parenthesis is ignored (`Quebec (Province).`).
* **`ParentheticalPlaceType`** (`lux_pipeline/artifacts/rules/places.py`): the same parenthetical and pieces (`candidates`) looked up
  in table `parenthetical_place_types` (a piece -> a concept URI); each
  found is added to `classified_as` (`append`, the default: a type the
  record has is not added again; `add_if_none`: only when it has none),
  in the order the parenthetical names them. `Kent (England : County)`
  is part of England and a county.
* **Parenthetical places: `place_parentheticals`, generated**
  (`lux_pipeline/artifacts/places.py` `PlaceParentheticals`, record
  `sources` `ils`, `lcnaf`, `lcsh`, `wikidata`). The generator reads the library's Place records (`iter_records_type`, the
  rule's own `primary_name` and `parenthetical`, so a key is what the
  rule looks up) and resolves each piece:
  * a piece in the **types** list (`artifacts/data/place_types.csv`,
    `text,uri,label,note`: 45 type words with an AAT or LCSH concept,
    approximations noted; 42 with no URI,
    words with no concept chosen, or several AAT ids, and `Proposed`)
    is a type: into the types table, never looked up as a parent;
  * any other piece is looked up as written, or as the **aliases** list
    gives its LC heading (`artifacts/data/place_aliases.csv`,
    `text,heading,note`: LC's qualifier abbreviations, `Calif.` ->
    `California`, `R.S.F.S.R.` -> `Russia (Federation)`; names whose
    heading has a qualifier, `Quebec` -> `Québec (Province)`, `New York`
    -> `New York (State)`, `Georgia` -> `Georgia (Republic)`; and pieces
    several headings start with, `Kent` -> `Kent (England)`; every heading
    checked against the authoritative label of its id.loc.gov record), in
    the label indexes (the index artifacts `<source>.reconcile_label`,
    made by `lux artifact`, which the record names in its `inputs`) of the `authorities`: LCNAF, then LCSH, which has the
    continents, regions and physical features (`Africa`, `West Bank`). A
    Place heading found exactly, in either, is used; else the one Place
    heading starting with the piece and a qualifier (`Hesse` -> `Hesse
    (Germany)`, `Henan Sheng` -> `Henan Sheng (China)`: one range read,
    `Lmdb.items_with_prefix`; another class's label, a title or a corporate
    body, `Hesse (Germany). Verfassung`, is passed over); several find
    none, and the report names them. The parent is the one TGN place the
    heading's record links to (`identifiesRWO`, `hasExactExternalAuthority`,
    ...; `-place` dropped), else the one TGN id (P1667) of the Wikidata
    items it links to (the `wikidata` datacache; LC links no TGN place for
    England, Russia, Iran or New York (State), but their Wikidata items
    have one), else the LC record itself.

  It writes three files: the parents table
  (`place_parentheticals/parents.json`, only the piece `parent_of` picks
  for each parenthetical), the types table (`.../types.json`), and a
  report (`.../unresolved.tsv`, `text, records, why`, most records first:
  the parentheticals left with no parent, for the sheet's tab; no row
  count, so it may shrink). A member of `rule_tables` (`table_rows`, both
  tables). `optional_keys`: `library` (`ils`), `authorities` (`["lcnaf", "lcsh"]`,
  those in the record's `sources`), `wikidata` (`wikidata`, used when in
  `sources`),
  `parents_table` (`parenthetical_places`), `types_table`
  (`parenthetical_place_types`), `types` and `aliases` (paths, or
  `package:` files). It does not read LCNAF's own place headings (the
  rule runs on LCNAF too, but its datacache cannot be read by type
  cheaply, and the label index keeps labels lower-cased while the tables
  are keyed as written), and gives no Wikidata parent where LC has no
  heading. About 85% of the library's Places with a parenthetical get a
  parent from it.
* **Copied tables.** A table made outside the pipeline is a
  `artifacts/copied.py` `TableFile` member: `files` copied from
  `data_dir` (or `from`), `tables` `{file: table}`; a `.json` file is one
  object, `{key: value}`, a `.csv` a key in the first cell and the
  other cells with text its value, a list.
* **Downloaded tables.** `TableDownload` (`artifacts/copied.py`) is the
  same tables over `Download`'s keys (`input_files`), for a table with a
  stable home: `ils_ycba_links`, YCBA's `ils-objs-updated.csv` and
  `ils-exhs-updated.csv` from its S3 bucket (`alma2entities/`), saved as
  `ils-objs.csv` / `ils-exhs.csv` under `artifacts_dir`, a member of
  `rule_tables` after the sheet; the manifest counts table rows. They are
  keyed by Alma MMS id (`995830003408651`), the number the library
  records' `ils:yul:` identifiers carry (not the old Voyager bib number).
* **Periods: `periods_by_name`, generated**
  (`lux_pipeline/artifacts/periods.py` `PeriodsByName`, record `sources`
  `ils` and `lcsh`): the library's Period records by name, made from the
  datacaches. It reads the library's Period records
  (`iter_records_type("Period")`, primary name else `_label`), LCSH's
  period labels (the `madsrdf:Temporal` blank nodes of its headings'
  component lists, `artifacts.periods.lcsh_periods`) and LCSH's own
  period records (34 whose type is `madsrdf:Temporal`, "10th century",
  "Edo period, 1600-1868"). Each name is read into the span it says
  (`lux_pipeline/process/utils/period_spans.py`: `1800-1900` =
  `1800 to 1900` = `19th century` = `XIXe siècle` = `18--`; a range
  between round hundreds or tens is the centuries or decades; BC/AD,
  open ends, `ca.` kept as a qualifier; a label before or after the
  dates), else kept as written, cleaned (`name_key`). It writes two files:
  * the table (`periods_by_name.json`, `{LCSH label: URI}`): only labels
    LCSH uses, each the first (lowest) URI of the library records with
    its key, else LCSH's own period record. A library record named
    "New York" typed Period can never be a key. It finds about 98% of the
    period components in LCSH; the rest are pattern headings (`[period
    subdivision]`, `Revolution, 1775-1783, [War of 1812, etc.]`) and
    events no library record has (`Siege, 1880-1881`);
  * pairs (`sameAs/periods.csv`, `from,to,key`): the records with one key
    are `equivs`, the first library record with each other one and with
    LCSH's period record, so they reconcile together (about 1,150: mostly
    bare dates and labels with dates). A label with dates is a fragment of
    a heading, so `Siege, 1501` from two towns' headings is one key:
    those pairs join what may be two sieges.

  A member of both `rule_tables` (`table_rows`) and `pairs` (`pairs`).
  `optional_keys`: `library` (`ils`), `subjects` (`lcsh`), `table`
  (`periods_by_name`).
* **`PeriodComponents`** (`lux_pipeline/artifacts/rules/periods.py`): the LCSH
  mapper maps a heading's blank-node period components
  (`madsrdf:Temporal`) as placeholders,
  `{"type": "Period", "_label": ...}` with no `id`, in
  `created_by.influenced_by`; the rule gives each its `id` from table
  `periods_by_name` (key the label stripped and lower-cased, value
  `yul:<uuid>`, the library's node, or a URI, made canonical when
  compiled), and leaves out each it does not know, on its own; the
  heading keeps its other components, and `created_by` goes only when
  nothing is left. Without the rule or its table,
  `LcshMapper.post_mapping` removes the placeholders after the rules
  (`drop_unresolved`), so a placeholder never leaves the mapper. A key
  given twice once stripped (two keys padded with no-break spaces) keeps
  the later row, with a warning. LC writes topic, place, genre and name
  subdivisions as blank nodes too; the mapper leaves those out (no URI to
  refer to) and the heading keeps its other components.
* **`IdentifierLookup`** (`lux_pipeline/artifacts/rules/identifiers.py`): the
  record's first identifier starting with `prefix`, its last
  `:`-separated part the key; a reference of class `referenceType` to
  each URI the table gives it, in `property` (default `about`); modes
  `append` (the default, a URI the property has already not added
  again), `replace`, `add_if_none`. A row's URIs are made canonical when
  compiled, a row with one that cannot be left out. Two rules,
  `ils_ycba_objects` (`HumanMadeObject`) and `ils_ycba_exhibitions`
  (`Activity`), for `ils` `LinguisticObject`, `VisualItem` and `Set`.
  Applied in name order, the exhibitions come before the objects in
  `about`.

### Pairs

One global store, `pairs`, built from an explicit list of members, never
from every CSV in a directory. This gives:

* **no accidental loads:** a stray file is never loaded;
* **origin on each pair:** `lux show` can say why two records are joined
  or kept apart;
* **staleness per member;**
* **a rebuilt store that matches its record.**

The per-source `reconcile_id` indexes (`lcnaf.reconcile_id`,
`wikidata.reconcile_id`, …) are not part of this; they are derived
artifacts of their own ("Source indexes").

**The store.** `artifacts/stores/pairs.py` `Pairs` writes `pairs.lmdb`
(under `<indexes_dir>/artifacts`, like every LMDB artifact) with three
databases: `equivs` and `diffs`, each canonical URI to its partners (both
ways, in the order first given), and `origins`, `pair_key`
(`<which>\t<a>\t<b>`, the URIs in order) to where the pair came from
(`[{"artifact", "row" | "line" | "file"…}]`). `PairsStore` reads it;
`rows` in the manifest is the number of distinct pairs.

* **Checked when compiled.** A pair that is not two http(s) URIs, has a
  LUX URI (`internal_uri`), or a URI the configuration cannot make
  canonical is left out, logged (the first 20 one by one) and listed in
  `left_out` (the manifest keeps the first 100 and `left_out_count`), a
  warning until it is made without any; only a store with no good pair is
  not made. A pair whose two URIs are the same record once canonical is
  counted (`itself`). A pair both same and different is a warning; both
  are kept and different-from wins.
* **Readers.** `GlobalReconciler.reconcile` (`uri` and `diffs`),
  `Mapper.trash_different_from` through it, and identify's
  `load_diff_pairs` read the store (`artifacts/stores/pairs.PairsStore`,
  opened once per process; its path resolved again once a minute,
  `stores.base.OpenStores`, since `Config.artifact_path` reads the
  manifest). With no `pairs` record there are no pairs, with a warning.
* `records.Journey` has `pairs` (the record's URI's and its equivalents',
  with origins); `lux show` and the web record page list them.
* Compiling with `bnf_links` and `wikidata_merged` takes several GB of
  memory (about 9 GB for `wikidata_merged`'s 5M pairs).

**Members**, in LUX's order:

* **The sheet** (`SheetArtifact.pairs`): its Same As and Different From
  tabs, each pair with its sheet row as a third column, the origin
  `{"row"}`.
* **`yul_wiki_recon`**: `artifacts/pairs.py` `PairFile`, a CSV of pairs
  made outside the pipeline: `relation` (`sameAs` / `differentFrom`),
  `files` (copied from `<data_dir>/<file>`, or where `from` says:
  `{file: path}`, or `package:<package>/<path>`, a file kept in the
  codebase), `note` (where it came from, into the manifest's `from` with
  each file's path and md5), `maxAgeDays: null`. A first line that is not
  two URIs is a header (`s,o`); cells after the second are ignored. A
  source file that changed or is gone since the copy was made (by md5) is
  a warning (`ArtifactGenerator.changed`, which `Artifact.stale` asks)
  until it is made again. `yul-wiki-recon.csv`, YUL nodes matched to
  Wikidata by hand and not to be made again, is
  `lux_pipeline/sources/yale/library/data/yul-wiki-recon.csv`.
* **`ai_links`**: chai's same-as and different-from links
  ([ai-artifacts.md](ai-artifacts.md)).
* **`getty_differents`**: `artifacts/getty.py` `DistinguishedFrom` asks
  Getty's SPARQL endpoint for each file's predicate (`predicates`:
  `{file: predicate URI}`; `gvp:aat2100_distinguished_from`,
  `gvp:tgn3001_distinguished_from`, `gvp:ulan1007_distinguished_from`),
  where each pair is an attribute assignment (`?from
  crm:P140i_was_attributed_by [ crm:P177_assigned_property_of_type
  <predicate> ; crm:P141_assigned ?to ]`), and writes the pairs as a
  sorted `from,to` CSV; a predicate with no pair, or a row that is not two
  URIs, makes nothing. About 6,500 pairs (AAT ~4,900, TGN ~1,100, ULAN
  ~470). `maxAgeDays` 90, `errorAgeDays` 365.
* **`wikidata_differents`**: asked of Wikidata's SPARQL endpoint
  (`https://query-next.wikidata.org/sparql`, QLever) by
  `artifacts/pairs.SparqlPairs`, so it needs no wikidata datacache and is
  as current as Wikidata. The record holds the queries, a file each:
  `differentFrom/wikidata.csv`, P1889 between items, a disambiguation
  page's (Q4167410) own statements left out, and
  `differentFrom/wikidata_disambiguations.csv`, every two items one
  disambiguation page says are different from it (about 700,000 and
  200,000 pairs, 15 s). Fetched as TSV and streamed to disk
  (`SparqlClient.tsv`), written as sorted `from,to` CSVs with each pair
  once either way round; a row that is not two IRIs (Wikidata's unknown
  value, a property) is left out with a warning, and the queries filter
  them anyway. `maxAgeDays` 90, `errorAgeDays` 365.
* **`wikidata_source_differents`**: different records of the same
  authority, through Wikidata. Two items Wikidata says are different
  (P1889, or both on one disambiguation page), each with an identifier in
  one authority (P1667 for TGN), make the two identifiers a different-from
  pair: they stay apart at reconcile and identify even when neither record
  reaches Wikidata, so a reconciliation mistake is caught where it is
  made. `artifacts/wikidata.SourceDifferents`: `properties`
  {file: property}, one `query` with `{property}` in it, asked per file;
  each value made a URI as the wikidata mapper makes its equivalents
  (`sources/wikidata/base.property_uri`: LC's P244 names or subjects by
  its first letter, BnF's `cb`, Who's On First's path), the store making
  them canonical. One file per property a configured source lists in
  `wikidata_property`: 14 files, about 195,000 pairs in 30 s. The
  properties are the wikidata source's lists, `PREF_MAP` (a property's
  values indexed as `<prefix>:<value>`) and its inverse
  `NAMESPACE_PREFIXES` (a record's equivalent URI looked up by the same
  key), module constants in `sources/wikidata/base.py` with
  `EQUIVALENT_URIS` / `property_uri`. `lux config check` warns where a
  source's `wikidata_property` and the lists disagree
  (`config_checks.SourceCheck.wikidata_problems`, when the source sets
  the key or a wikidata source is configured).
* **`wikidata_merged`**: every item merged into another on Wikidata, as a
  same-as pair (`SparqlPairs`: the redirects, `?from owl:sameAs ?to`, from
  `query-next.wikidata.org`; about 5M pairs in 35 s). The dump leaves a
  merged item out without saying where it went, so a source still citing
  it reaches nothing; and one merged since the dump was made is still a
  record of its own in our copy, beside the one it is now, with nothing to
  join them (Q31856553 and Q57719, both Xuzhou). Reconcile follows the
  pair to the current item, and the collector drops the merged ones
  Wikidata's dump has no record of, so the long lists some items have (422
  for one) stay off the records; only one the record itself cites stays,
  beside the current item. It needs `allow_network` off: on, each merged
  item met would be fetched. People make these merges and some are wrong:
  a *Different From* row in the sheet keeps the two apart. `maxAgeDays` 7,
  so a build asks again.
* **`dnb_mappings`**: `artifacts/pairs.NtPairs`, a `Download` that is
  also a pairs member: every triple whose predicate the record's
  `relations` names ({predicate URI: sameAs or differentFrom}) is a pair,
  origin its file and line. DNB's MACS file
  (`https://data.dnb.de/opendata/mapping-authorities-gnd-lcsh-ram_lds.nt.gz`:
  GND to LCSH, a few LCNAF, and RAMEAU (BnF), `skos:closeMatch` and
  `exactMatch` both ways) and `…-gnd-embne_lds.nt.gz` (GND to BNE): about
  210,000 distinct same-as pairs. A triple with whitespace in an IRI is
  left out with a warning, not as a bad pair. BnF's other URI forms in it
  (`ark.bnf.fr/ark:/12148/`, `data.bnf.fr/{fr,en,de}/ark:/12148/`) are
  `matches` of the bnf source; what is left (DNB's typing slips) is left
  out as bad pairs. The DNB mapper reads none of it.
* **`bnf_links`**: `NtPairs` again, over `databnf_externalrefs_nt.tar.gz`
  from https://api.bnf.fr/fr/node/270 (a permanent
  `transfert.bnf.fr/link/…` URL, Licence Ouverte), one N-Triples member
  per target and match kind, read in place. `include` names the members
  with a LUX source on the other side: GND, LC names (`lca`) and LCSH,
  Wikidata, BNE (`datos`), GeoNames (close and exact) and ORCID.
  `rewrites` ({regex: replacement}) mends BnF's LC URIs, written
  `http://id.loc.gov/authorities/n…` (no `names/`) or as `lccn.loc.gov`
  permalinks. Left out: VIAF (2.6M exactMatch links, already on both
  VIAF's and BnF's records, and the store's memory: 9.8 GB to compile
  with it, 4.4 GB without), the French Wikipedia (`canonicalize` makes
  `fr.wikipedia.org/wiki/X` `en.wikipedia.org/wiki/X`, another article),
  ISNI (no source), and targets with no source (IdRef, dbpedia,
  MusicBrainz, ...). About 2.1M same-as pairs, a 0.7 GB store.
* **`periods_by_name`**: the library's Period records whose names say one
  span, and LCSH's period record with it, as same-as pairs ("Record
  rules", "Periods").

Bad equivalent links are different-from pairs, not edits. A different-from
pair removes the equivalent at mapping (`trash_different_from`), stops the
reconcilers adding it, and makes identify refuse the assertion. An edit
would remove only one way the link arrives. A different-from pair also
keeps the two apart when other links connect them, which is what a bad
link almost always means.

`lcsh/external_links.nt` is not a member. It is LC's own supplement,
which the LC loader merges into the records, and the LC mapper chooses
among its close matches. It is a download key on the LC sources.

### Seeing what a record got

`records.Journey`, and so `lux show` and the web record page, lists all
four for a record: `fixes` (the record fixes rows), `pairs`, `judgments`
(each entity judgment of an id in the record, saying whether it applies
to the `record` itself, an `equivalent` or a `reference`, and what it
does: `JudgmentStore.describe`; `FixesStore.describe` and
`PairsStore.describe` for the others) and `rules` (each record rule of
the source and class with the rows of its table the record finds). Judgments and
rules are applied as the record is mapped, so the stored record has
already lost what they found: a reference renamed, an equivalent
removed, a period placeholder filled. With `--map` (the web page's "Map
it now") they are looked up as the mapper does, on the record just
before each step (`Journey.map_steps`); without it, on the stored record,
with a note saying so. A YUID gets neither: they apply to its members'
records.

`lux show` also lists `ai`: each AI artifact's values for the record's
URI and its equivalents (below).

## AI results

AI processing runs outside the pipeline, in chai-engine; its results come
in as artifacts made by `lux_pipeline.artifacts.ai.AiResults`, one per
task, each an LMDB file of a task's current values keyed by the source
record's canonical URI, pulled from chai's Postgres and updated with what
is new since the last pull. What the values do is a processor
(`processorClass`), which can make an AI artifact a member of the stores
above. The first is `ai_links` (`lux_pipeline.artifacts.ai_links.Links`),
same-as and different-from links as a member of `pairs`, which replaced
`llm_matches` (`matches-llm.csv`). Class overrides
(`lux_pipeline.artifacts.ai_classes.ClassOverride`) are a member of
`entity_judgments`: `{type, replaces}` judgments, so a record is retyped
only while it is still the class the model saw. A machine that cannot reach chai makes
one from a dump of its rows (`--read`). The contract with chai, the
file, the updates and dumps are in [ai-artifacts.md](ai-artifacts.md).

## The artifacts

The artifacts LUX's configuration (pipeline-configs
`subs/artifacts_cache/`) has, besides the derived source indexes ("Source
indexes"). Each record lists every setting its generator reads; the
record is where to look for an endpoint, query or URL.

| Artifact | Generator | Reads | Described in |
|---|---|---|---|
| `getty_replacement_uris` | `artifacts/getty.py` `ReplacementFile` (or `ReplacementUris`) | package data (or Getty's SPARQL endpoint) | below |
| `type_overrides` | `artifacts/languages.py` `LanguageTypes` | Wikidata's SPARQL endpoint, an AAT list in package data | below |
| `google_sheets` | `artifacts/sheets.py` `SheetArtifact` | the curators' Google Sheet | below |
| `unidentified_people_ulan` | `artifacts/copied.py` `UriJudgments` | package data | "Entity judgments" |
| `ndl_subject_redirects` | `artifacts/ndl.py` `SubjectRedirects` | the `japansh` datacache | "Entity judgments" |
| `entity_judgments` | `artifacts/stores/entity_judgments.py` `EntityJudgments` | its members | "Entity judgments" |
| `record_fixes` | `artifacts/stores/record_fixes.py` `RecordFixes` | `google_sheets` | "Record edits" |
| `place_parentheticals` | `artifacts/places.py` `PlaceParentheticals` | the library's datacache, LCNAF and LCSH label indexes (`inputs`) | "Record rules" |
| `periods_by_name` | `artifacts/periods.py` `PeriodsByName` | the library's and LCSH's datacaches | "Record rules" |
| `ils_ycba_links` | `artifacts/copied.py` `TableDownload` | YCBA's S3 bucket | "Record rules" |
| `rule_tables` | `artifacts/stores/rule_tables.py` `RuleTables` | its members | "Record rules" |
| `getty_differents` | `artifacts/getty.py` `DistinguishedFrom` | Getty's SPARQL endpoint | "Pairs" |
| `wikidata_differents`, `wikidata_merged` | `artifacts/pairs.py` `SparqlPairs` | Wikidata's SPARQL endpoint (QLever) | "Pairs" |
| `wikidata_source_differents` | `artifacts/wikidata.py` `SourceDifferents` | Wikidata's SPARQL endpoint | "Pairs" |
| `dnb_mappings`, `bnf_links` | `artifacts/pairs.py` `NtPairs` (downloads) | DNB's and BnF's open data | "Pairs" |
| `yul_wiki_recon` | `artifacts/pairs.py` `PairFile` | package data | "Pairs" |
| `ai_links` | `artifacts/ai.py` `AiResults` | chai's Postgres, or a dump | [ai-artifacts.md](ai-artifacts.md) |
| `pairs` | `artifacts/stores/pairs.py` `Pairs` | its members | "Pairs" |
| `wikidata_lux_id_edits` | `artifacts/wikidata.py` `BotEdits` | Wikidata's API (production only) | [wikidata-ids.md](wikidata-ids.md) |

### `getty_replacement_uris`

The replaced AAT, ULAN and TGN ids, `{from: to}` as a SPARQL JSON result
(`getty_replacement_uris.json`); each is the entity judgment `{"id": to}`
in `entity_judgments`. `ReplacementUris` asks a SPARQL endpoint (keys
`endpoint`, `query`: `?from dct:isReplacedBy ?to`, `timeout`). Getty's
current endpoint (`https://data.getty.edu/vocab/sparql`, the vocabularies
as Linked Art / CIDOC-CRM) has no replaced ids (no `dct:isReplacedBy`; a
replaced id has no triples at all), so LUX's record uses
`ReplacementFile`: the same file and judgments, copied from
`lux_pipeline/sources/getty/data/getty_replacement_uris.json` (37,172
replaced ids, 2023-03), `maxAgeDays: null`. When the endpoint gives them
again, set the record back to `ReplacementUris`.

### `type_overrides`

`{uri: "Language"}` for every identifier of a language a record may give
as an equivalent (`type_overrides.json`, one entry per line in key order);
each is the entity judgment `{"type": "Language", "replaces": "Type"}`, so
a `Type` record that is one of them or has one as an equivalent, and
every `Type` reference to one, becomes `Language`. It needs no source, so
an installation without Wikidata as a source still has it.

* **Wikidata** (`wikidataEndpoint`, default
  `https://query.wikidata.org/sparql`): items with any of `codeProperties`
  (default `P218`, `P219`, `P220`, the ISO 639 codes), with their `P1014`
  (AAT), `P244` (LC: kept only when subject headings, `sh…`) and `P4801`
  (LC vocabularies: only under `lcVocabularies`, default
  `["languages"]`). The codes are asked for as a property path
  (`wdt:P218|wdt:P219|wdt:P220`), one query for the items and one per
  identifier property: a `VALUES` list of them is not narrowed by
  Wikidata's Blazegraph, which answers with every triple it has. A SPARQL
  answer that is not a result is asked again (three tries, 10 s then 20 s
  apart), since Wikidata sometimes answers with nothing.
* **AAT**: every concept under `aatRoot` (default `300389739`, "languages
  and writing systems": the "by specific type" hierarchy and the
  alphabetical list `300411913` that `AatMapper.guess_type` tests), from
  `gettyEndpoint`. An AAT id from Wikidata is kept only when it is in that
  set: Wikidata editors put the AAT concept of a people or a culture on
  many language items. A replaced id is kept along with its replacement.
  The hierarchy also has writing systems, writing styles,
  transliterations and guide terms, so it is not taken whole. Getty's
  current endpoint cannot give this part (its AAT hierarchy has gaps,
  `skos:broader` only, and no replaced ids), so LUX's record sets
  `aatFrom`, a list of AAT URIs that stands for the Getty queries:
  `package:lux_pipeline.sources.getty/data/aat_languages.csv`, the 1,478
  AAT ids of the 2023-03 file. Getty is then not asked, nor Wikidata for
  AAT ids; a change to the list since the artifact was made is a warning.

About 11,300 identifiers: 8,330 Wikidata items, ~1,450 AAT, ~1,050 LCSH,
~480 LC languages. `maxAgeDays: 180`.

The judgments are applied by the record's own URI or an equivalent before
the recordcache write. That also types LCSH's language headings
(madsrdf:Topic, mapped as Type) as languages, by their own id or the
Wikidata item LC links them to; AAT and Wikidata records are typed by
their own mappers, and merge prefers Language over Type when a cluster
mixes them. Language's parent class is Type, so `make_qua` writes
`##quaType` for both and the identity key does not change.

### `google_sheets`

The curators' Google Sheet, fetched by `SheetImport.fetch`
(`process/sheets.py`) into the artifact's temporary directory; the record
lists its files: `sameAs/google.csv`, `differentFrom/google.csv` (the
Same As and Different From tabs, each pair with its sheet row as a third
column), `xpath_fixes.json` (the Fixes tab, each fix with its sheet
`row`), `replacements.json` (the Replacements tab) and
`parenthetical_places.json` (the Parenthetical Places tab). It is a
member of `entity_judgments` (Replacements, the last member, so curators
win), `record_fixes` (Fixes), `rule_tables` (Parenthetical Places) and
`pairs` (Same As, Different From), and making it makes those stores again
(`make_order`). `maxAgeDays: 30`; a build's artifacts phase makes it every
build (`--type google_sheets`).

* **Which sheet.** The sheet's id is a machine setting,
  `LUX_GOOGLE_SHEET_ID` in the `.env` (`Config.google_sheet_id`), not a
  record key: pipeline-configs is public. `<data_dir>/google_sheet_id.txt`
  is read without it, with a warning to move it. The credentials are in
  `~/.lux` only, each file its owner's alone. No `google_sheets` record
  means no sheet: nothing is fetched, `--read` refuses, no sheet file is
  read (no fixes); a new installation without the sheet, or access to
  it, never tries to read one.
* **`--read`.** `lux artifact --type google_sheets --read FILE` makes the
  same artifact from a local workbook (xlsx) or CSV directory instead of
  the sheet. The manifest entry's `from` says what it was made from:
  `{"sheet": id}`, `{"file": path, "md5": …}` (a workbook) or
  `{"directory": path, "md5": {tab file: md5}}` (CSVs). Made from the
  sheet again later, it replaces them. (A command passes what is only for
  one run to the generator as `params`, `Artifact.make(params=…)`, and a
  generator's `made_from` goes into the entry, `set(made_from=…)`, for any
  artifact.)
* **A missing tab.** A tab the spreadsheet lacks, or a pairs tab with no
  rows, keeps the artifact's previous file (empty when there is none).
* **Growth and shrink.** `maxShrink` applies: a sheet or file with far
  fewer rows is refused until `--force`. So does `maxGrowth`, when the
  record sets it: a tab with far more rows (after an empty one, judged as
  from 1 row) is refused until `--force`. It judges a tab's net row count:
  rows replaced by as many others (a substitution) pass it, and are seen
  only in the diff below. In a build a refusal is not an error while the
  published sheet is usable: the build carries on with it and warns, so
  every tab's edits wait until someone makes it with `--force`.
* **The diff.** Each tab is compared with the published file: its rows
  added and removed (a pair without its sheet row number, a JSON entry
  without its `row`, so a row moved in the sheet is neither) are logged, a
  line a tab with a change, and kept in the entry's `from` as `diff`
  (`{file: {"added": n, "removed": m}}`).
* **Readers.** Nothing reads the files but the stores compiled from them;
  a `google.csv` left in `data_dir/sameAs/` or `differentFrom/` is read by
  nothing.
* `lux build`: never made is an error, except for an artifact the build's
  artifacts phase makes before anything reads it (`build.made_by_phases`);
  the build's record takes the artifact versions again after that phase.

## Source indexes

The reconciliation indexes are artifacts, made by `lux artifact` (a
build's `artifacts` phase) and recorded in the manifest like any other.
Each belongs to one source's reconciler, so each is *derived* from the
source's record (its `indexes` block), not written as an artifact record
of its own.

### Derived index artifacts

Each entry of a source's `indexes` block becomes an artifact when the
configuration is read (`Config.derive_index_artifacts`), added to
`cfgs.artifacts` beside the records of `subs/artifacts_cache/`:

| | |
|---|---|
| name | `<source>.<index>`: `lcnaf.reconcile_label`, `wikidata.reconcile_id` |
| file | `<source>.<index>.lmdb` under `<indexes_dir>/artifacts/` (`ArtifactCache.home`), as every other LMDB artifact |
| generator | `artifacts/indexes.py` `SourceIndex`, which drives the source's index loader (`indexLoaderClass`; its per-record hooks `acquire_record`, `extract_names`, `extract_uris`) |
| sources | `[<source>]`: not configured, or an empty datacache, is an error, as for any artifact |
| record | the derived record carries `derived_from: <source>`. Its SHA-256 is taken over what decides the index's contents: the index entry, `indexLoaderClass`, `reconcilerClass`, `mapperClass`, `namespace` |

* **One file, not a directory.** An index artifact is a single-file LMDB
  (`subdir=False`), as the compiled stores are (`write_store`), with one
  md5. Readers open it read only with `subdir=False, lock=False`
  (`TabLmdb.open` passes both through).
* **Its md5 is taken by the merge.** The merging process reads the file
  back straight after writing it, while it is still in the page cache, and
  several merges run at once; `ArtifactCache.set` is given the md5
  (`md5s=`) and does not read tens of gigabytes again, serially, on a
  server limited by disk reads. (LMDB does not write a file in order, so
  it cannot be hashed as it is written.) `--check` still reads the file.
* Only the two canonical indexes, `reconcile_label` and `reconcile_id`.
  Different-from pairs are the `pairs` store's ("Pairs").
* An index entry may set `maxAgeDays` (default 90), `errorAgeDays` (default
  none) and `mapExponent` (default the source's `mapSizeExponent`, else
  30).
* An index entry has no `path` or `indexClass` (always `TabLmdb`); the
  source keys `reconcileDbPath`, `inverseEquivDbPath`, `differentDbPath`
  and `reconcileDumpPath` are not read.
* `lux config check`: a record in `artifacts_cache` with a derived
  artifact's name is an error. `lux config show lcnaf.reconcile_label`
  shows the derived record (`config_store.ConfigRecords.derived_record`;
  `--effective`: the source with its local overrides, which is what
  `cfgs.artifacts` holds); stderr names the source's file and the
  `lux config set <source> indexes.<index>.<key>` that changes it, and
  `--path` prints that file. `lux config check <source>.<index>` checks
  the source's record. Any other action on the name, and the web
  configuration page, say it is no record of its own and where to change
  it (`config_store.ConfigRecords.unknown`, `derived_from`).
* Readers open an index through `Config.index_path` /
  `Config.artifact_path(name, file)`, which logs a stale index once per
  process (`LazyIndexes`, as it opens it), as for any artifact. This
  covers the reconcilers (`_init_indexes`), `place_parentheticals`
  (through `inputs`, below), and counts / list / clear / backup / restore
  / the web counts and maintenance pages (`cli/_targets.py`).
* `lux artifact --source lcnaf,lcsh` makes those sources' indexes.
* `LlmNameIndexLoader` (`yuid_personname.lmdb`) is not a source index:
  no source configures it, and the merged mapper reads its file directly
  ([data-files.md](data-files.md)).

### When an index is stale

Age first, then a changed record. A newer datacache does not make an
index stale: every harvest would then rebuild every index, and each costs
hours.

* **Errors:** never made; its file missing; the source not configured, or
  its datacache empty; past `errorAgeDays` when set.
* **Warnings:** past `maxAgeDays`; the derived record's SHA-256 changed;
  the generator class changed; a stand-in; for a load-fed index, a newer
  complete set of load rows than the one it was made from ("Read the big
  files once").
* **Not stale:** the datacache has newer records. `lux artifact` lists
  this as a note ("datacache 12 days newer") and does not count it.

`lux artifact --stale`, and so `lux build`'s artifacts phase, makes stale
indexes again like any other artifact.

Reconcile treats an index that is missing *or out of date* (an error, or
a warning for age or a changed record) as unusable
(`process/base/reconciler.unusable_indexes`, read from the artifacts'
state). Without `--skip-missing-indexes`, reconcile refuses before any
worker starts and lists them, each with the `lux artifact --type <name>`
that makes it. With the flag, each is treated as not configured: that
reconciler declines that kind of match. `lux build` forwards the flag.

### Making them in parallel

LMDB has one writer, but the work before the write does not need to be in
one process, and wikidata's index made in one would take days:

* **Workers.** `lux artifact` makes the index artifacts it is asked for
  (`--type`, `--stale`, `--all`, `--source`) through a task manager,
  `IndexManager` (`process/tasks/index_task.py`). It uses the mp or ray
  engine, `--workers`, and a run directory that `lux watch` and the web
  runs page follow. Worker *n* takes slice *n* of every index being made:
  the datacache's `iter_records_slice(n, N)`, acquired and extracted by
  the source's hooks.
* **Runs.** Each worker writes sorted runs per index, keys with
  `[recid, type]`, into the artifact's temporary directory
  (`.tmp-<name>-*` under `<indexes_dir>/artifacts`), then `w<n>.done`:
  the pattern of `storage/lmdb/runs.py`'s `RunWriter`.
* **Merge.** The driver merges each index's runs into one LMDB
  (`putmulti(append=True)`), one process per index, in parallel. The
  runs are sorted by key, then recid, and the first is kept (the
  collision rule below), whatever the slicing. `ArtifactCache.set` then
  checks the rows against `maxShrink`, moves the file in and writes the
  manifest entry.
* So a failed run leaves the live index as it was, since nothing is half
  written under the real name; no process holds a whole index in memory;
  and several sources' indexes are made at once, one source's by every
  worker.
* **Order.** Index artifacts that no other artifact is waiting on are made
  first, together. Ordinary artifacts are made after them in
  `make_order`, in process; one with `inputs` waits for them.
* `--my-worker` does not apply to index artifacts.

**Collision rule.** When two records give one key, the smallest recid
wins, compared by its number, not as text (`index.recid_rank`: the
letters, the number, what follows): `Q9` before `Q10`, `n79021164` before
`n2001012345`. So the index does not depend on record order or slicing.

### Read the big files once

A dump read once to load is not read again to index. The wikidata and
VIAF loaders pull equivalents out of each line as they load it, so their
`reconcile_id` rows come from `lux load`, not from the datacache:

* **Load.** A loader class lists the indexes it writes in `index_rows`
  (`WdLoader`, `ViafLoader`: `("reconcile_id",)`); its `load` writes them
  through `with self.index_row_writers(slicen, maxSlice) as rows` and
  `rows.add(index, key, recid)` (`artifacts.indexes.LoadRows`). Only the
  indexes the source configures get rows. Such a source needs no
  `indexLoaderClass` (`config_checks.SourceCheck.index_problems` warns
  when one is set and unused).
* **A set per load run.** The rows go in
  `<indexes_dir>/artifacts/.rows/<source>.<index>/<run>/`, `<run>` the
  load's prefix's directory name (`LoadManager.new_rows_run`; a load
  spread over machines with `--my-worker` gives each the same `--prefix`),
  beside `rows.json` (run, prefix, started, slices, source, index, and
  `max_records` for a partial load). A set is complete when every slice
  has its `w<n>.done`; the slice that completes it removes the sets before
  it (`LoadedRowSets.prune`). A load that fails leaves its set
  incomplete, and the index keeps being made from the set before.
* **The index.** `SourceIndex` merges the newest complete set
  (`LoadedRows.merge`, the rows kept), with the same merge as the parallel
  build and no datacache read; the manifest entry's `from` names the run
  (`rows`, `load`, `loaded`, `slices`). `IndexManager` plans it as a merge
  in the driver, with no worker. No complete set is an error naming
  `lux load --source <source>`, and one making it again cannot mend
  (`ArtifactGenerator.blockers`, read by `Artifact.cannot_make`, so
  `lux build` does not try).
* **Reloads.** A newer complete set than the entry's `from.rows` is a
  warning ("the load X wrote newer reconcile_id rows since it was made"),
  through the generator's `changed`, so the index is made again: only a
  merge, the dump not read again and no record mapped. This is the one
  exception to "age, then record".
* **Values.** These indexes hold the bare id (their reconcilers compare
  strings): a row with no class is written as the recid alone
  (`merge_index`).
* **Keeping the rows.** They stay until the next load replaces them, so
  the index can be made again without reading the dump (disaster
  recovery). `lux artifact` lists the rows' run and size.
* `lux artifact --stale` leaves an artifact making again cannot mend
  (`cannot_make`), with a warning, so a stand-in for a load-fed index does
  not fail every build's artifacts phase until the next load; one that is
  an error still fails the command, after the rest are made.
* Mapping every record while it loads, so that every source's index came
  from its load, would slow every load, and reading a datacache costs far
  less than reading a dump; the other indexes are made from the
  datacache.

### `inputs`: artifacts an artifact reads

* **The key.** `inputs`, optional: names of artifacts a generator reads
  but is not compiled from. Stores keep `artifacts`, for their members.
  `place_parentheticals` has
  `"inputs": ["lcnaf.reconcile_label", "lcsh.reconcile_label"]`.
* **Checks.** `lux config check`
  (`config_checks.ArtifactCheck.input_problems`): a list of names, none
  twice nor itself, each configured (derived ones included), no cycle
  through members and inputs. `PlaceParentheticals.record_problems` wants
  each of its `authorities`' label indexes among its inputs.
* **Order.** `make_order` makes an input before what reads it, and adds
  what reads it after it, as it adds a member's stores: making
  `lcnaf.reconcile_label` makes `place_parentheticals` and so
  `rule_tables` again, rather than leaving them stale until the next
  `--stale`. `ArtifactCache` reads `inputs` beside `artifacts`
  (`inputs(name)`, `input_problems`, `input_versions`,
  `inputs_made_since`), and `make_order` / `cannot_make` go through
  `ArtifactRecord.needed` (members, then inputs). An input that is an
  error, and cannot be mended by making it here, stops its reader;
  `lux artifact` does not make a reader when an input failed ("its input
  ... was not made"); a stand-in input makes its readers.
* **Staleness.** An input whose files changed since the artifact that
  reads it was made makes that artifact a warning ("input
  lcnaf.reconcile_label made again since it was made"), as a member does
  for a store: the entry keeps the inputs' md5s (`inputs`), so one made
  again the same is not a change. (A copied file's changed source is a
  different check, the generator's `changed`, asked by
  `Artifact.made_from_changed`.)
* **What the generator gets.** `self.inputs`, `{name: {rel: path}}`.
* The web artifact page lists an artifact's inputs (*Reads*) and the
  artifacts reading it (*Read by*).

### Old index files, backups

* **Old files.** Index files in `<indexes_dir>/` itself
  (`label_to_*.lmdb`, `id_to_*.lmdb`, ...) are not read. Either make the
  index again, or publish the old file as it is: `lux artifact --type
  lcnaf.reconcile_label --from-file
  <indexes_dir>/label_to_lcnaf.lmdb/data.mdb` (an LMDB directory's
  `data.mdb` is a single-file LMDB as it is). A stand-in is a warning
  until its generator makes it, so `--stale` makes it at the next build.
* `lux testinstall` has a check, *no old index files*, after the data
  directories: a warning (never a failure) naming each old index file
  left in `indexes_dir` (`artifacts.indexes.old_index_files`,
  `OLD_INDEX_FILES`: `label_to_*.lmdb`, `id_to_*.lmdb`,
  `global_equivs.lmdb`, `global_diffs.lmdb`, `yul_headings.lmdb`), its
  size on disk, and what to do before deleting it: nothing (no index
  replaces it, or the one that does is made, or was published from it),
  else the `lux artifact --from-file` command that publishes it. The web
  *Health* page shows it as it shows every check. Nothing deletes them:
  `indexes_dir` defaults to `data_dir`, and on an older installation they
  may be the only copy until the indexes are made. `yuid_personname.lmdb`
  is not one of them: the merged mapper reads it.
* **Backups.** `lux backup --index` copies an index's file as it is, with
  its manifest entry, and the newest complete set of load rows where it
  has them (`<stem>.rows/<run>/`); `lux restore` writes them back
  (`artifacts.indexes.IndexFile`). A restored index is current when its
  manifest entry matches, and a load-fed one can be made again without
  the dump.

## The other files

Which files a build reads outside Postgres, which of them are hand-made,
and where the content of the files no longer read lives now, is
[data-files.md](data-files.md). Hand-made data that cannot be made again
goes in a `data/` directory beside its reader, added to
`[tool.setuptools.package-data]` in `pyproject.toml` and read relative to
the module; an artifact copies it in (`PairFile`, `UriJudgments`,
`ReplacementFile`, `TableFile` with `from` `package:<package>/<path>`).

Not artifacts at all: `idmap_update_token.txt`, the change log (`changes/`),
`metatypes.json` (each build's own state), `schema/*.json` (fetched by
`lux initialize`), credentials.
