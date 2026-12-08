"""The artifacts pages: every artifact and its state, one artifact in full,
and the buttons that make them again, which start ``lux artifact`` runs
(`web.runner`, refused while a build runs as the command refuses) and go
to the run's page."""

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import RedirectResponse

from lux_pipeline.web.actions import record
from lux_pipeline.web.api.artifacts import (artifact_cache, artifact_data, artifacts_data,
                                            check_files, known)
from lux_pipeline.web.api.runs import rel_prefix
from lux_pipeline.web.app import page

router = APIRouter(include_in_schema=False)
NAV = ("Artifacts", "/artifacts")


def start_make(request, tail, force, **fields):
    """Start ``lux artifact <tail>`` and go to its run page."""
    state = request.app.state.lux
    if force:
        tail = [*tail, "--force"]
    handle = request.app.state.runner.start("artifact", tail, force=force, guarded=True)
    record(request, "artifact.make", argv=handle.argv, prefix=handle.prefix, pid=handle.pid,
           forced=bool(force), **fields)
    rel = rel_prefix(state, handle.prefix)
    return RedirectResponse(f"/runs/{rel}" if rel else "/runs", status_code=303)


@router.get("/artifacts")
def artifacts(request: Request):
    return page(request, "artifacts/index.html", data=artifacts_data(request.app.state.lux))


@router.post("/artifacts/stale")
async def make_stale(request: Request):
    form = await request.form()
    return start_make(request, ["--stale"], bool(form.get("force")), artifact="--stale")


@router.get("/artifacts/{name}")
def artifact(request: Request, name: str):
    try:
        data = artifact_data(request.app.state.lux, name)
    except KeyError:
        raise HTTPException(404, f"no artifact {name}") from None
    return page(request, "artifacts/artifact.html", a=data, problems=None)


@router.post("/artifacts/{name}/check")
def check(request: Request, name: str):
    state = request.app.state.lux
    known(state, name)
    record(request, "artifact.check", artifact=name)
    problems = check_files(state, name)
    return page(request, "artifacts/artifact.html", a=artifact_data(state, name),
                problems=problems)


@router.post("/artifacts/{name}/make")
async def make(request: Request, name: str):
    form = await request.form()
    if name not in artifact_cache(request.app.state.lux).records:
        raise HTTPException(404, f"no artifact record {name}")
    return start_make(request, ["--type", name], bool(form.get("force")), artifact=name)
