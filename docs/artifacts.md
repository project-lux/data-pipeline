# Artifacts: generated files with a record of when and how

Status: the framework, `getty_replacement_uris`, `type_overrides` and
item 3 (downloads, linked sources, warning and error levels, decided on
2026-12-01) of "The first artifacts" are implemented; items 4 and 5 are
planned, and items 6 to 9 ("Fixes: record edits and reference changes",
decided 2026-12-02).

## Why

A build reads a number of files that are neither source data nor
configuration: `type_overrides.json`, `getty_replacement_uris.json`, the
CSVs and `xpath_fixes.json` from the Google Sheet, Wikidata's
`differentFrom` pairs. Today each is made by hand, by a one-off script or by
a `lux` command that leaves no trace of when it ran. Nothing says how old a
file is, what made it, or when it should be made again. `type_overrides.json`
is the example: a 2022 snapshot of Wikidata's language items with no
generator anywhere, about 390 of its Wikidata items no longer carrying an
ISO 639 code, and 89 of its 1,478 AAT ids outside AAT's languages hierarchy
(74 culture or people concepts, 12 replaced ids, 3 others, and one
malformed id).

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

Files with no generator are not artifacts. Each one either gets a generator
or, if it is curated by hand, moves into the codebase beside the code that
reads it (see "The other files" below).

## Layout

* `artifacts_dir`: a new optional base key, falling back to
  `<data_dir>/artifacts` as `backup_dir` falls back to `<data_dir>/backups`.
  Relative paths resolve against `base_dir` like the other directories.
* `<artifacts_dir>/manifest.json`: one entry per artifact made at least
  once, kept by `ArtifactCache` (see "The cache and the manifest").
* `<artifacts_dir>/<file>` for each file an artifact lists; subdirectories
  allowed (`sameAs/google.csv`).

## Configuration records

Artifacts are configuration records of a new `type`, `"artifact"`, filed by
`Config.handle_config_record` into `cfgs.artifacts` (name to record). In
pipeline-configs they are a sub-config store like sources and maps:
`configs/subs/artifacts_cache/<name>.json`, registered by one `config`
record, `configs/system/config_cache/artifacts.json`, the same shape as
`maps.json`.

```json
{
  "name": "getty_replacement_uris",
  "type": "artifact",
  "generatorClass": "lux_pipeline.artifacts.getty.ReplacementUris",
  "files": ["getty_replacement_uris.json"],
  "maxAgeDays": 90,
  "maxShrink": 0.5,
  "endpoint": "https://vocab.getty.edu/sparql.json",
  "query": "SELECT ?from ?to WHERE { ?from <http://purl.org/dc/terms/isReplacedBy> ?to }"
}
```

Keys every artifact has:

| Key | Meaning |
|---|---|
| `name` | required; the record's key, as for sources |
| `type` | `"artifact"` |
| `generatorClass` | the generator, resolved with `importObject` like every `*Class`. Optional when the record has a download key (`input_files`, `remoteDumpFile`, `downloaderClass`): it then defaults to `lux_pipeline.artifacts.download.Download` ("Downloaded or generated"); with neither, `lux config check` says nothing makes it |
| `files` | required; the files the artifact is, relative to `artifacts_dir`, unique across artifacts, no `..` |
| `sources` | optional: the sources the artifact is derived from, by name (`["wikidata"]`). Each must be configured and loaded before the artifact is made ("Sources an artifact needs") |
| `maxAgeDays` | optional; older than this is stale, a warning. Absent or `null`: never stale by age |
| `errorAgeDays` | optional; older than this is an error ("Stale: warnings and errors"). Absent or `null`: never an error by age |
| `maxShrink` | optional, default `0.5`: refuse to replace a file whose row count drops by more than this fraction (a SPARQL endpoint that answers with nothing) unless `--force` |

Everything else in the record is the generator's own: an endpoint, a query,
a sheet id, which properties to keep, or a download's URLs. Every setting a
generator reads is written out in the pipeline-configs record, defaults
included, so the record is where to look to see the URL or query in use and
where to change it; the class's `optional_keys` defaults are only a
fallback for a record that leaves one out. Each generator class lists its keys
(`required_keys`, and `optional_keys` as `{key: default}`) and
`lux config check` checks them (`config_store.artifact_problems`): a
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
| `artifacts/sheets.py` | the Google Sheet generator, over `process/sheets.py`'s `SheetImport` |
| `artifacts/differents.py` | `wikidata_differents`, over `lux build-differents` |

An artifact does not need a configured source unless its record names one
in `sources`. A generator without `sources` reads public services (SPARQL
endpoints, downloads) or files, never a source's datacache, so an
installation without Wikidata as a source still gets `type_overrides` for
languages. An artifact that is by nature derived from a source's data
(`wikidata_differents` is the `differentFrom` pairs in the wikidata
datacache) names it ("Sources an artifact needs").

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

Decided 2026-12-01 (item 3). An artifact is made in one of two ways, chosen
by its record:

* **generated**: `generatorClass` names a generator that computes the files
  (a SPARQL query, a sheet, a pass over a datacache);
* **downloaded**: the record has the download keys a source has, and the
  files are fetched as they are.

A downloaded artifact uses a source's download keys and code, not new ones:

| Key | As for a source, except |
|---|---|
| `input_files` | `{type: [{"url", "path", "checksum"}]}`; each `path` is relative to `artifacts_dir` and must be one of `files`; the type (`records`, …) is not used |
| `remoteDumpFile` + `dumpFilePath` | one URL and the file it is saved to, `dumpFilePath` being one of `files` |
| `rsync` | the same entries; see below |
| `download_verify_ssl` | the same, and the base configuration's applies too |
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
gzipped; `json_rows` for JSON; None otherwise), so `maxShrink` checks a
download that comes back nearly empty.

An `rsync` entry brings a directory, not a list of files known in advance,
while an artifact's manifest has an entry per file. It is not supported in
now (`lux config check` says so, and `Download` refuses) until an artifact needs it; then
`files` would name the directory and the manifest list what arrived in it.

`macs.nt` (DNB) and `lcsh/external_links.nt`, downloaded by hand today,
become downloaded artifacts ("The other files").

### Later: generated in one place, downloaded everywhere else

The end state, to come back to once there is somewhere to publish to: one
record says both how to generate an artifact and where its published copy
is downloaded from. The build machine generates it and publishes the files
with their manifest entry; every other installation (a laptop, a test
instance, a new build machine) downloads the published copy instead of
running the generator, so it needs no SPARQL endpoint, Google credentials
or source data. Until then a record is one or the other. Open when we come
back to it:

* where artifacts are published (an S3 bucket, a GitHub release, an HTTP
  directory) and which command publishes (`lux artifact --publish`?);
* how an installation chooses: a base configuration key saying generate or
  download, or download whenever the generator cannot run here (a missing
  source, no credentials);
* the published manifest entry goes with the files, so a downloading
  installation gets the md5s to check against and the publisher's
  `generated_at`: its age is the published copy's, not the download's, and
  `record_sha256` says whether the publisher's record matches this one.

## Sources an artifact needs

Decided 2026-12-01 (item 3). A record names the sources it is derived from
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
of the named sources (and only those) when an artifact has `sources`; an
artifact without them still needs no database. Listing, when a datacache
cannot be reached, reports the source check as unknown rather than failing.

## The cache and the manifest

`ArtifactCache` (`artifacts/cache.py`) is `artifacts_dir`, and the only
thing that writes in it. Every write updates `manifest.json` as part of the
write, so the manifest cannot drift from the files: there is no separate
"now record it" step for a generator or a command to forget. Readers go
through it too.

| Method | Does |
|---|---|
| `path(name, file=None)` | the artifact's file (`file` for one with several); `None` when missing |
| `entry(name)` / `entries()` | manifest entries |
| `stale(name, check_sources=True)` | `None`, or `(level, why)` (see "Stale: warnings and errors"); `check_sources=False` does not read the sources' datacaches |
| `set(name, files, config, generator=None, seconds=None, force=False)` | publish `files` (`{relative path: (temporary path, rows)}`) as artifact `name` |
| `make(name, force=False)` | build the record's generator, run it into a temporary directory, `set` the result |
| `check(name=None)` | recompute sizes and md5s against the manifest |

It is not an `FsCache`: an artifact is a file of any format (CSV, N-Triples,
JSON), not a JSON record, and has several files under one name. It borrows
`FsCache`'s ways: temporary file then `os.replace`, and `manifest.json`
written normalized (2-space, sorted, `/` unescaped) so it diffs well.

`set`:

1. checks each listed file exists, and its row count against the manifest's
   (`maxShrink`; `force` passes);
2. renames each into place (temporary files are made in
   `<artifacts_dir>/.tmp-<name>-<pid>/`, on the same filesystem, so atomic
   per file);
3. updates the artifact's entry in `manifest.json`: under an `fcntl` lock on
   `manifest.json.lock`, read the file, replace the entry, write a temporary
   file and rename it, so two artifacts made at once cannot lose each
   other's entries;
4. removes the temporary directory, on failure too. A failed run leaves the
   previous files and entry as they were.

`make` is what `lux artifact` calls. A command that is a generator in its
own right (`lux build-differents`'s merge, `lux sheets`) calls `set` with
what it wrote, and gets the same checks and manifest entry.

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
               "path": "/…/configs/subs/artifacts_cache/getty_replacement_uris.json",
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

Decided 2026-12-01 (item 3). A stale artifact is a **warning** (it should be made again, and
a build can still use it) or an **error** (a build should not start with
it). `ArtifactCache.stale(name)` returns `(level, why)`, or None when the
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
  --stale` after the harvest clears it.

A new code commit alone does not make an artifact stale (it changes on
nearly every merge); the manifest records it so a file can be traced to the
code that made it. A checksum that no longer matches is reported by
`--check` as damaged, an error.

Where the levels count:

| Where | A warning | An error |
|---|---|---|
| `lux artifact` (`--list`), `lux list --artifacts` | `warning: why` | `error: why` |
| `lux artifact --stale` | made again | made again |
| `lux testinstall`'s artifacts check | listed, the check passes | the check fails |
| `lux build`, before its first phase | logged | the build refuses to start (`--force` starts it); once `lux build` runs `lux artifact --stale` first (see "Not in these PRs"), only an artifact that could not be made again stops it |
| `Config.artifact_path` (mappers, the reference manager, in workers) | logged once per process | logged at error level once per process; the worker carries on, as it does with a missing file today |

A worker never stops for an artifact: by the time it reads one the build is
under way, and the place to refuse is before it starts. Reading one not
made yet but still found in `data_dir` stays the catch-up warning it is now
(`LUX_ARTIFACT_WARNINGS=0` quiets it, and the age and record warnings, but
never an error).

## Reading an artifact

`Config.artifact_path(name, file=None)` is `artifacts_cache.path`. `file`
is the file's name: which one, for an artifact with several, and the name
it had in `data_dir` before artifacts (for an artifact with one file, only
that), so a reader needs no knowledge of the record. With:

* a warning, once per process, when the artifact is stale (several mappers in
  each of many workers read the same files);
* when the configuration has no record for `name`, the old location in
  `data_dir` (`type_overrides.json`, `getty_replacement_uris.json`, …), with
  a warning, so nothing breaks before pipeline-configs is updated;
* `None` when the file exists in neither place; readers keep their current
  behaviour for a missing file (skip, or warn as `load_redirects` does).

While artifacts are still being brought in, `LUX_ARTIFACT_WARNINGS=0` (or
`false` / `no` / `off`, in the environment or `.env`) logs the warnings above
(stale, not made, read from `data_dir`, and `load_redirects`' old file name)
at debug level instead. A record that names no such file, an unreadable
manifest, and a file found in neither place still warn.

The readers changed:

| File | Reader |
|---|---|
| `type_overrides.json` | `process/base/mapper.py` (`Mapper.__init__`) |
| `getty_replacement_uris.json` | `process/reference_manager.load_redirects`, used by the reference manager and the Getty fetcher; the `OLD_REDIRECTS_FILES` names stay as the last fallback |
| `xpath_fixes.json` | `process/base/mapper.py` |
| `sameAs/google.csv`, `differentFrom/google.csv`, `differentFrom/wikidata.csv` | `GlobalIndexLoader` (`sources/lux/final/index_loader.py`) and `SheetImport.load`: read the artifacts' files as well as the CSVs still in `data_dir/sameAs|differentFrom` |

## `lux artifact`

A `BaseHandler` (sequential, one-shot; gets a run record from
`entry.start_record` like the other one-shot commands):

| Option | Does |
|---|---|
| (none), `--list` | every configured artifact: files, rows, age, max age, current, or warning / error and why |
| `--type NAME[,NAME…]` | make these again |
| `--stale` | make every stale one again, warning or error |
| `--all` | make every one again |
| `--check` | recompute sizes and md5s against the manifest; exit 1 on a mismatch |
| `--force` | past the shrink check and the build guard |
| `--json` | `--list` / `--check` as JSON (for the web UI) |

Making an artifact refuses while a build runs (`refuse_while_building`):
mappers read these files as they start, so workers would see different
versions. Listing and checking never refuse.

Also:

* `lux testinstall`: a last check listing missing and stale artifacts (a
  warning-level one is a warning; an error-level one fails the check).
* `lux list --artifacts`: `list.artifact_rows`, as `--maps` uses `map_rows`.
* `lux config check`: the record checks above; `config_store` gets
  `ConfigError`s for an unknown generator key and an overlapping `files`
  entry.
* The web UI's config page shows the records with no change (it lists every
  store). An artifacts page (list, check, "make again" through the runner) is
  a later, separate PR.
* `lux backup`: unchanged for now. Artifacts can be made again, and the
  manifest says how.

## Fixes: record edits and reference changes

Decided 2026-12-02. Many artifacts are not read as data but applied as
changes: the Fixes tab of the Google Sheet edits named records,
`type_overrides` changes the class of a record and of its equivalents,
`getty_replacement_uris` replaces the ids references point at, and the
other files waiting for a generator (cycle breaks, `ils-exhs.csv`, …) do
one or the other. Each has its own reader today,
with its own matching rules. Instead, every such artifact compiles into
one of two stores, each read in one place:

* **`record_fixes`**: edits to one record, in the Fixes tab's syntax,
  applied as the record is mapped (`post_mapping`), so the edited record is
  what the recordcache holds and what reconcile and identify see;
* **`reference_changes`**: changes to every reference to a URI (its id,
  its type), applied by the two walks that read references, reconcile's
  (`ReferenceManager.walk_for_refs`) and merge's
  (`Reidentifier`), never stored in the recordcache.

`sameAs` / `differentFrom` pairs are neither: they are identity
assertions, read by the reconciler and identify from `global_equivs` /
`global_diffs`, and stay as they are.

Both stores are LMDB, in `artifacts_dir`, so a worker reads only the keys
it needs instead of loading every file at start (more of these artifacts
are coming), and the processes on a machine share one copy in the page
cache.

### Compiling

Each member artifact keeps its own file in its own shape:
`type_overrides.json` stays `{uri: class}`, the replaced Getty ids stay a
SPARQL result, the sheet stays a sheet. A member's generator class says how
its files become rows or changes:

```python
class ArtifactGenerator:
    def fix_rows(self, files):
        """Yield record_fixes rows (dicts, the fields below) from this
        artifact's made files ({relative path: absolute path})."""
        return ()

    def reference_changes(self, files):
        """Yield (uri, change) for reference_changes."""
        return ()
```

The stores are artifacts themselves, whose input is other artifacts: a
new record key, `artifacts`, lists the members in order
(`"artifacts": ["type_overrides", "google_sheets"]`), checked like
`sources`: each configured (`lux config check`), made and not an error
before the store is built (`lux artifact`), a warning when one was made
since the store was ("Stale: warnings and errors"). Their generators
(`artifacts/fixes.py`: `RecordFixes`, `ReferenceChanges`) only compile and
check. The manifest entry's `rows` is the count per member.

### `record_fixes` rows

The Fixes tab's columns, `source, identifier, class, equivalent, path,
operation, argument`, plus `origin` (the member artifact and, for the
sheet, the row number). Compiled, not as the sheet has them:

* **`argument`** is JSON, typed: the sheet's strings are converted once,
  by the rules `process_xpath_fixes` uses today (`{…}` parsed, `"…"`
  unquoted, a number on a path ending `/value`).
* **`operation`** is `DELETE`, `UPDATE` or `APPEND` (to implement in
  `process/utils/xpath_ops.py`; today it logs "not yet implemented").
  `APPEND`'s path ends in a property name, and the rest of it selects the
  nodes to append to (the record itself when the property is the only
  step): `/equivalent` appends the argument to the record's
  `equivalent`, created as a list when the record has none.
* **`source`** is the source whose mapper applies the row, `merged` for
  the merged record (`sources/lux/final/mapper.py`), or `*` for every
  mapper (what `type_overrides` needs: a record in any source whose own URI
  or an equivalent is a listed language).

Keys:

| Key | Rows | Looked up by |
|---|---|---|
| `<source>:<identifier>` | rows with an `identifier` | the mapper of that source, once per record |
| `uri:<URI>` | rows with an `equivalent` (one key per URI in it), and `*` rows | every mapper, for the record's own URI and each of its equivalents; a row applies when its `source` is this source or `*`, and its `class`, if any, is the record's class |

The value is the key's rows, zlib JSON, as the distribution stores
(`storage/distribution.py`) write them. The `uri:` keys replace today's
resolution of an `equivalent` through the idmap, which every mapper does
in `__init__` (in every worker, logging an error per row while the idmap is
empty) and which matched only the merged record (a YUID). A record's rows
are applied in member order, then row order; positional paths make the
order matter.

Built once and checked once: every path parses, every operation is
known, every `UPDATE` / `APPEND` has an argument, every row has an
`identifier` or an `equivalent`. A bad row is an error naming its origin
and the store is not built (today each mapper in each worker parses and
logs them all). Two members changing the same path of the same record
is a warning.

Reading: `Mapper.process_xpath_fixes` (renamed `apply_record_fixes`) reads
the store, opened on first use, not in `__init__` (the rule for every
component). `records.journey` / `lux show` list the rows a record got,
with their origins. `xpath_fixes.json` is still made (it is the sheet
artifact's file) but no longer read by mappers.

### `reference_changes`

Keyed by the URI a reference names, exactly; the value
`{"id": new URI, "type": new class, "replaces": class, "origin": …}`,
either of `id` and `type`. `replaces` limits a type change to a reference
of that class (`type_overrides`: `Type` becomes `Language`, nothing
else). Chains are resolved when the store is built (`a` → `b` and `b` →
`c` store `a` → `c`); a cycle is an error.

Applied in both walks, before the idmap key (`make_qua`) is made, so a
change of class across parent classes (`Group` → `Person`) gives both the
same key:

* **reconcile**, `ReferenceManager.walk_for_refs` and
  `walk_top_for_refs`: the replacement is what is fetched, reconciled and
  identified. Replaces `load_redirects` and its dict.
* **merge**, `Reidentifier`: `_node_keys` and `process_entity` (the hook
  `redirects`, filled from `getty_replacement_uris` by PR #430 until this
  store exists), so the stored record's references are written out with
  the replacement's YUID and type.
* **the Getty fetcher**: `id` changes only, as `load_redirects` today.
* **equivalents**, in both walks (neither changes them today): a record's
  equivalent naming a replaced id is the replacement.
* references only: the record being walked is never changed by this
  store; its own type and id are `record_fixes`' business.

Batching: reidentify reads a change per node of every record. `prefetch`
already walks the record for its idmap keys; it collects the URIs too and
reads them from the store in one read transaction (`Cursor.getmulti`),
and `process_entity` reads the answers from that batch, as it does the
idmap's. Reconcile's walk does the same.

### What changes for the members

| Artifact | `record_fixes` | `reference_changes` |
|---|---|---|
| `google_sheets` (Fixes tab) | its rows, compiled | |
| `type_overrides` | per URI, `uri:<URI>`, source `*`: `/type[.='Type']` and `/equivalent/type[.='Type']` `UPDATE` `"Language"` | per URI, `{"type": "Language", "replaces": "Type"}` |
| `getty_replacement_uris` | | per row, `{"id": to}` |
| `<source>_cycle_breaks.json`, once a generator makes them | `DELETE` `/part_of[id='…']` (`member_of`, `broader` by class) | |
| `ils-exhs.csv`, `ils-objs.csv`, once generated | `APPEND` to the activity property | |
| `yuid_personname.lmdb`, if generated | by `equivalent`, not YUID, so an idmap rebuild does not lose it | |

`Mapper.apply_type_overrides` and `read_type_overrides` go once
`type_overrides` is compiled. The type of a reference to a language
becomes `Language`, which nothing does today: only a language record and
its equivalents are retyped.

## The first artifacts

One PR each, in this order. Each adds its record to pipeline-configs in a
companion PR.

1. **Framework and `getty_replacement_uris`.** `artifacts_dir`, the record
   type, catalogue and checks, `artifacts/base.py`, `ArtifactCache`,
   `artifact_path`,
   `lux artifact`, the testinstall check, and the Getty generator: the SPARQL
   query from `load_redirects`' docstring (keys `endpoint`, `query`), the
   SPARQL JSON result written as it is read today. `maxAgeDays: 90`.
2. **`type_overrides`.** `artifacts/languages.py`, `LanguageTypes`, from two
   SPARQL endpoints and no source:
   * Wikidata (`wikidataEndpoint`, default
     `https://query.wikidata.org/sparql`): items with any of
     `codeProperties` (default `P218`, `P219`, `P220`, the ISO 639 codes;
     8,330 items in 2026-11), with their `P1014` (AAT), `P244` (LC) and
     `P4801` (LC vocabularies);
   * LC ids kept only when they are subject headings (`sh…`), LC vocabulary
     ids only under `languages/`;
   * Getty (`gettyEndpoint`, default `https://vocab.getty.edu/sparql.json`):
     every concept under `aatRoot` (default `300389739`, "languages and
     writing systems": 2,327 concepts, the "by specific type" hierarchy and
     the alphabetical list `300411913` that `AatMapper.guess_type` tests).
     An AAT id from Wikidata is kept only when it is in that set. Tried
     against today's file, this drops 74 of its 75 AAT ids outside the
     languages range (all but Ga'anda, a language in the alphabetical list),
     the malformed `aat/6000320089674`, 12 ids Getty has replaced and 3
     non-language concepts. All 12 replaced ids were replaced by concepts in
     the set, so a replaced id is kept along with its replacement;
   * every kept URI to `"Language"`, the file's shape today, written one
     entry per line in key order.

   As built: the codes are asked for as a property path
   (`wdt:P218|wdt:P219|wdt:P220`), one query for the items and one per
   identifier property. A `VALUES` list of them is not narrowed by
   Wikidata's Blazegraph, which answers with 285 MB of every triple and a
   stack trace. `lcVocabularies` (default `["languages"]`) says which LC
   vocabularies count; Wikidata also gives `iso639-1/-2/-3/-5` ids. A SPARQL
   answer that is not a result is asked again (three tries, 10 s then 20 s
   apart), since Wikidata sometimes answers with nothing.

   First run (2026-11-18): 11,318 identifiers, against 11,511 in the 2022
   file: 8,330 Wikidata items, 1,452 AAT, 1,055 LCSH, 481 LC languages.
   10,717 are in both. The old file's 794 not kept are 388 items that no
   longer carry a code, 271 AAT ids (85 outside the hierarchy, and 182
   languages whose Wikidata items lost their codes), 131 LCSH and 4 LC ids.
   The hierarchy holds 2,327 concepts, 2,064 of them labelled
   "(language)"; it also has writing systems, writing styles,
   transliterations and guide terms, so it is not taken whole.

   `maxAgeDays: 180`. The applying code is unchanged here (see "Not in
   these PRs").
3. **Downloads, linked sources, warning and error levels** (decided
   2026-12-01). The framework changes in "Downloaded or generated",
   "Sources an artifact needs" and "Stale: warnings and errors":
   * `artifacts/download.py` `Download` over `BaseDownloader` and the
     source download keys; `generatorClass` optional when a download key is
     there; `rsync` refused by `lux config check` for now;
   * the record's `sources`, checked by `lux config check` (configured) and
     by `lux artifact` before generating (configured, datacache not
     empty), handed to the generator; `needs_sources` becomes the class's
     default for it;
   * `errorAgeDays`; `stale` returns `(level, why)`; the source checks and
     the newer-datacache warning; the levels in `lux artifact`,
     `lux list --artifacts`, `lux testinstall`, `artifact_path`, and
     `lux build` refusing on an error before its first phase;
   * catalogue (`config_schema.ARTIFACT`: `sources`, `errorAgeDays`, the
     download keys) and `config_store.artifact_problems`;
   * pipeline-configs: the two records get every setting written out
     (endpoints, queries, properties) and `errorAgeDays: 365`
     (pipeline-configs #16).

   Tests with a filesystem datacache (`tests/webui_fixtures.py`): an empty
   and a loaded source, a source loaded after the artifact, a download from
   a local HTTP server (checksum, shrink, a missing file).

   As built: a `downloaderClass` alone also makes a record a download (a
   splash-page downloader finds its own URLs); a record with both a
   `generatorClass` and download keys is a `lux config check` warning (the
   generator makes it). `BaseDownloader.get_urls` now carries an
   `input_files` entry's `checksum` to `process`: it dropped it, so a
   checksum configured on a source's `input_files` was never checked (no
   live source sets one). The source checks build only the named sources'
   datacaches (`ArtifactCache.datacache`), not the sources, and
   `ArtifactCache.close` shuts them; `lux build` closes them before its
   first phase. `lux initialize` suggests `lux artifact --stale` when the
   configuration has artifacts.
4. **`google_sheets`.** `SheetImport.fetch` becomes the generator: files
   `sameAs/google.csv`, `differentFrom/google.csv`, `xpath_fixes.json`; the
   sheet id moves from `data_dir/google_sheet_id.txt` into the record
   (`sheet`), the file still read when the record has none. Credentials stay
   in `data_dir` (secrets are not configuration). `lux sheets` keeps its
   options: fetch through the artifact, then load. How `lux sheets --file`
   (a local xlsx or CSV directory instead of the sheet the record names)
   relates to the manifest is decided in this PR.
5. **`wikidata_differents`.** `lux build-differents` writes
   `differentFrom/wikidata.csv` through `ArtifactCache.set` when its
   merge finishes; the record has `"sources": ["wikidata"]` (so it is an
   error to make it before wikidata is loaded, and a warning once wikidata
   is loaded again), and the generator runs the command's manager. The 137 MB
   `differentFrom/wikidata_differents.csv` in today's `data_dir` is the
   older output under another name.
6. **`APPEND`** in `process/utils/xpath_ops.py`, as "`record_fixes`
   rows" defines it, with tests; the sheet's Fixes tab can use it at once.
   Independent of the rest.
7. **`record_fixes`.** The `artifacts` record key and its checks; the
   compile interface (`fix_rows`, `reference_changes`) on
   `ArtifactGenerator`; `artifacts/fixes.py` `RecordFixes` building the
   LMDB; `Mapper.apply_record_fixes` reading it (the `uri:` keys replace
   the idmap lookups in `Mapper.__init__`); the sheet's Fixes tab
   (`google_sheets`, item 4) as the first member; the rows a record got in
   `records.journey` / `lux show`. pipeline-configs: the `record_fixes`
   record.
8. **`reference_changes`.** `ReferenceChanges` building the LMDB,
   `getty_replacement_uris` as the first member; the reference manager,
   `Reidentifier` (batched with its prefetch) and the Getty fetcher reading
   it instead of `load_redirects`; equivalents changed in both walks.
   pipeline-configs: the `reference_changes` record.
9. **`type_overrides` compiled** into both stores;
   `Mapper.apply_type_overrides` and `read_type_overrides` removed. Needs
   a re-mapping build to compare (`lux build --clear`), as the move to
   `post_mapping` did.

## The other files

The audit of `data_dir` ([data-files.md](data-files.md), 2026-11-18) found these made outside the pipeline.
Each is to get a generator or move into the codebase; nothing is an artifact
without a generator.

| File | Looks like | Proposed |
|---|---|---|
| `parenthetical_places.json` (9 KB) | label to TGN URI, curated | codebase, beside `sources/lc/mapper.py` |
| `stupid_table.json` (22 KB) | YUL node to replacement URI and class, curated | codebase, beside `sources/yale/library/mapper.py` |
| `lib_okay_parts.json` (57 KB) | YUL node to count | unknown origin: Rob |
| `periods_by_name.json` (700 KB) | period label to YUL node | generator from the ils datacache (`needs_sources`), if that is where it came from: Rob |
| `ils-exhs.csv`, `ils-objs.csv` | ILS id to YCBA activity URIs | generator from the ycba / ils datacaches (`needs_sources`), if derivable: Rob; then compiled into `record_fixes` (`APPEND`) |
| `yul-wiki-recon.csv` (1.4 MB) | YUL node to Wikidata entity | same-as pairs: moved into `data_dir/sameAs/` (2026-12-02) and loaded by `lux sheets` with every other CSV there; the library mapper no longer reads it. Its origin, a reconciliation run, has no generator yet |
| `unidentified_people_ulan.csv` (1.3 MB) | ULAN ids of unidentified people | generator over Getty's SPARQL endpoint (by label or hierarchy) |
| `lib_enhance_places.json` (14 MB) | LLM run: library place to Wikidata item, Wikipedia page, description | no longer read (2026-12-02): the library mapper's code for it is removed, to be done again as an artifact (the Wikidata item as same-as pairs, the page and description as `record_fixes` rows) |
| `sameAs/matches-llm.csv` (15 MB) | LLM run | generator wrapping the run, `maxAgeDays: null`; or kept as data with a recorded origin: Rob |
| `macs.nt` (DNB), `lcsh/external_links.nt` | downloaded by hand | downloaded artifacts (`input_files` with the URL), unless the DNB / LC source's own `lux download` already fetches them |
| `differentFrom/aat_different_from.csv`, `tgn_…`, `ulan_…`, `quick_differents.csv` | different-from pairs | Getty ones: generator, if they come from Getty data; `quick_differents.csv` (3 pairs): codebase or the sheet |
| `<source>_cycle_breaks.json` (`cycleBreakPath` on bnf, lcsh, wikidata) | | not in the download: the mappers skip them silently. Generator from cycle detection over the source's datacache (`needs_sources`), compiled into `record_fixes` (`DELETE`), or drop the key |
| `all_aats.csv`, `all_ulans.csv`, `works-wiki-recon-old.csv`, `place-cycle-fixes.jsonl`, `results.jsonl.copy`, `populate-timestamps.txt` | | read by no pipeline code (`place-cycle-fixes.jsonl` by the untracked `merge_place_equivs.py`, `populate-timestamps.txt` by the root `populate-timestamps.py`): delete, or archive outside `data_dir` |

Codebase files go in a `data/` directory beside their reader, added to
`[tool.setuptools.package-data]` in `pyproject.toml`, and read relative to
the module.

Not artifacts at all: `idmap_update_token.txt`, `pending_deletes.jsonl`,
`metatypes.json` (each build's own state), `schema/*.json` (fetched by
`lux initialize`), credentials.

## Not in these PRs

* Where `type_overrides` is applied: done separately, after item 2.
  `Mapper.post_reconcile` used to change the type of the reconciled copy of
  a record, which nothing stores: the assertions it fed have the same key
  either way (Language's parent class is Type, so `make_qua` writes
  `##quaType` for both) and merge reads the recordcache, so the overrides
  changed nothing. (An earlier version of this note said the assertions
  were written under `##quaLanguage`; `parent_record_types` rules that
  out.) `Mapper.apply_type_overrides` now applies them in `post_mapping`,
  before the recordcache write, by the record's own URI or an equivalent,
  and `post_reconcile` does nothing. That also types LCSH's language
  headings (madsrdf:Topic, mapped as Type) as languages, by their own id
  or the Wikidata item LC links them to; AAT and Wikidata records were
  already typed by their own mappers, and merge prefers Language over Type
  when a cluster mixes them.
* The web UI artifacts page.
* `lux build` running `lux artifact --stale` as a first step.
* **To come back to:** one record both generated and downloaded, so an
  artifact is generated on the build machine, published, and downloaded by
  every other installation ("Later: generated in one place, downloaded
  everywhere else"). Needs a place to publish to first; until then a record
  is one or the other.
* `rsync` downloads for an artifact that is a directory.
