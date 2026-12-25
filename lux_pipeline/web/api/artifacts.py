"""The artifacts (docs/artifacts.md), as `lux artifact` lists them: every
configured artifact with its age, rows and level (current, a warning, an
error) and why, and for one artifact its record, manifest entry, files,
sources, the members a store is compiled from and the stores compiled
from it, and what its generator left out.

Read only, except `check` (the files' md5s against the manifest: reads
every file, so on request and one at a time). Making an artifact is a
``lux artifact`` run (`web.runner`), started by the page's buttons
(`web/routers/artifacts.py`), never in the server: generators run for
minutes and read the datacaches.

Each call builds its own `ArtifactCache` and closes it, so the datacaches
opened to check an artifact's sources are shut again and two requests
never share one.
"""

from fastapi import APIRouter, HTTPException, Request

from lux_pipeline.artifacts.base import ArtifactError, said
from lux_pipeline.artifacts.cache import ERROR, WARNING, ArtifactCache
from lux_pipeline.artifacts.record import ArtifactRecord
from lux_pipeline.web.actions import record

router = APIRouter(prefix="/api/artifacts", tags=["artifacts"])
LEVELS = (ERROR, WARNING)


def artifact_cache(state):
    return ArtifactCache(state.configs())


def stores_of(cache, name):
    """The configured stores compiled from artifact `name`."""
    return sorted(s for s, rec in cache.records.items() if name in ArtifactRecord(rec).members)


def readers_of(cache, name):
    """The configured artifacts whose generators read artifact `name` (it
    is one of their ``inputs``)."""
    return sorted(s for s, rec in cache.records.items() if name in ArtifactRecord(rec).inputs)


def needed_rows(cache, names, kept, changed):
    """A row per member or input `names` of an artifact: ``{"name",
    "configured", "state", "why", "compiled_from", "changed"}``, its version
    when the artifact was made from `kept` (the entry's ``artifacts`` or
    ``inputs``)."""
    kept = kept if isinstance(kept, dict) else {}
    rows = []
    for m in names:
        if m not in cache.records:
            rows.append({"name": m, "configured": False, "state": ERROR,
                         "why": "not configured", "compiled_from": None, "changed": False})
            continue
        got = cache.artifact(m, check_sources=False).stale()
        rows.append({"name": m, "configured": True,
                     "state": state_of(got[0] if got else None),
                     "why": got[1] if got else None,
                     "compiled_from": (kept.get(m) or {}).get("generated_at"),
                     "changed": m in changed})
    return rows


def state_of(level):
    """The word a page shows for a level: ``current``, ``warning``, ``error``."""
    return level or "current"


def artifacts_data(state):
    """``{"rows", "counts", "directory", "lmdb_directory", "manifest"}``: a
    row per artifact (`ArtifactCache.status`, plus ``state``, the
    ``stores`` compiled from it and, for one not current, why making it
    again would not mend it, ``cannot_make``); ``counts`` of each state."""
    cache = artifact_cache(state)
    try:
        rows = cache.status()
        for r in rows:
            r["state"] = state_of(r["level"])
            r["stores"] = stores_of(cache, r["name"]) if r["configured"] else []
            r["cannot_make"] = cache.artifact(r["name"]).cannot_make() \
                if r["configured"] and r["level"] else []
    finally:
        cache.close()
    counts = {s: sum(1 for r in rows if r["state"] == s) for s in ("current", WARNING, ERROR)}
    return {"rows": rows, "counts": counts, "directory": cache.directory,
            "lmdb_directory": cache.lmdb_directory, "manifest": cache.manifest_path}


def artifact_data(state, name):
    """Everything about artifact `name`; KeyError when it is neither
    configured nor in the manifest."""
    cfgs = state.configs()
    cache = artifact_cache(state)
    try:
        entries = cache.entries()
        rec = cache.records.get(name)
        entry = entries.get(name)
        if rec is None and entry is None:
            raise KeyError(name)
        artifact = cache.artifact(name, entry=entry or {}) if rec is not None else None
        if rec is None:
            level, why = WARNING, "no configuration record"
        else:
            try:
                got = artifact.stale()
            except ArtifactError as e:
                got = (ERROR, str(e))
            level, why = got if got else (None, None)
        made = {f.get("path"): f for f in (entry or {}).get("files", [])}
        rels = artifact.files if rec is not None else list(made)
        files = []
        for rel in rels:
            f = made.get(rel, {})
            path = cache.file_path(rel)
            files.append({"path": rel, "full_path": path, "rows": f.get("rows"),
                          "size": f.get("size"), "md5": f.get("md5"),
                          "exists": artifact.path(rel) is not None if rec is not None
                          else None})
        sources = []
        for s in (artifact.sources if rec is not None else []):
            latest, s_level, s_why = cache.source_state(s)
            sources.append({"name": s, "latest": latest.isoformat(timespec="seconds")
                            if latest else None, "level": s_level,
                            "why": said(s_why, cache.source_step(s, name)) if s_why else None})
        made = rec is not None and entry
        members = needed_rows(cache, artifact.members if rec is not None else [],
                              (entry or {}).get("artifacts"),
                              set(artifact.members_changed()) if made else set())
        inputs = needed_rows(cache, artifact.inputs if rec is not None else [],
                             (entry or {}).get("inputs"),
                             set(artifact.inputs_made_since()) if made else set())
        origin = (getattr(cfgs, "record_origins", {}) or {}).get(name) or {}
        return {
            "name": name, "configured": rec is not None, "record": rec,
            "record_path": origin.get("path"),
            "generator": ArtifactRecord(rec).generator if rec is not None else (entry or {}).get("generator"),
            "level": level, "state": state_of(level), "why": why,
            "entry": entry, "made": entry is not None,
            "generated_at": (entry or {}).get("generated_at"),
            "seconds": (entry or {}).get("seconds"),
            "stand_in": bool((entry or {}).get("stand_in")), "from": (entry or {}).get("from"),
            "code": (entry or {}).get("code"), "config": (entry or {}).get("config"),
            "left_out": (entry or {}).get("left_out") or [],
            "left_out_count": (entry or {}).get("left_out_count")
            or len((entry or {}).get("left_out") or []),
            "files": files, "sources": sources, "members": members, "inputs": inputs,
            "stores": stores_of(cache, name), "readers": readers_of(cache, name),
            "max_age_days": (rec or {}).get("maxAgeDays"),
            "error_age_days": (rec or {}).get("errorAgeDays"),
            "max_shrink": (rec or {}).get("maxShrink"),
            "cannot_make": artifact.cannot_make() if rec is not None else [],
        }
    finally:
        cache.close()


def check_files(state, name):
    """`ArtifactCache.check` for artifact `name`: ``[{"path", "problem"}]``,
    empty when every file matches the manifest. Reads every file (md5),
    so one check at a time (RuntimeError, 409, while one runs)."""
    with state.only_one("artifact check"):
        cache = artifact_cache(state)
        return [{"path": p["path"], "problem": p["problem"]} for p in cache.check(name)]


def known(state, name):
    """404 unless artifact `name` is configured or in the manifest."""
    cache = artifact_cache(state)
    if name not in cache.records and name not in cache.entries():
        raise HTTPException(404, f"no artifact {name}")


@router.get("")
def get_artifacts(request: Request):
    return artifacts_data(request.app.state.lux)


@router.get("/{name}")
def get_artifact(request: Request, name: str):
    try:
        return artifact_data(request.app.state.lux, name)
    except KeyError:
        raise HTTPException(404, f"no artifact {name}") from None


@router.post("/{name}/check")
def post_check(request: Request, name: str):
    state = request.app.state.lux
    known(state, name)
    record(request, "artifact.check", artifact=name)
    problems = check_files(state, name)
    return {"name": name, "problems": problems}
