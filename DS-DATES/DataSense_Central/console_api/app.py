"""The DataSense Central console: a FastAPI app (on Starlette, pydantic models, served by uvicorn) and the React
app in console_web/dist/.

    python -m console_api serve           http://127.0.0.1:8504/   (settings: console.yaml)

  /api/v1/login | logout | password | me | activity
  /api/v1/ds/<dataset>/info              dates, rules, entity types, periods for the controls
  /api/v1/ds/<dataset>/runs              summary, history, the console's job      POST: start a run (editor)
  /api/v1/ds/<dataset>/backfill          POST: start a backfill (editor)
  /api/v1/ds/<dataset>/job               the job's state and log (the Runs page asks every 2 s while it runs)
  /api/v1/ds/<dataset>/insights          filtered, sorted, a page at a time; insights.csv: all of them
  /api/v1/ds/<dataset>/insights/<uid>    drivers, evidence, rule and facts
  /api/v1/ds/<dataset>/datamodel         how the tables link, and why not; relationships.yaml (DS-LINKS)
  /docs                                  every route and model (Swagger UI, from console_web/dist/swagger/)

Routes are plain `def`: FastAPI runs them in its thread pool, so the Console's reads (pandas, the insight store)
never hold up other requests. The console reads the store with short read-only connections and starts runs as a
separate process (ui/console.py): it never writes to the insight store and never blocks the daily run.
Every change (POST) needs the header X-DataSense-Console: 1, which a page on another site cannot send.
"""
import io
import json
import math
import os
import threading
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Optional

import pandas as pd
import yaml
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.staticfiles import StaticFiles

from . import models as M
from .users import Sessions, Users

ROOT = Path(__file__).resolve().parents[1]                      # DataSense_Central
WEB = ROOT / "console_web" / "dist"
COOKIE = "dsc_console"
HEADER = "x-datasense-console"
DEFAULTS = {"host": "127.0.0.1", "port": 8504, "users_file": "console_users.yaml", "session_minutes": 480,
            "idle_minutes": 60, "secure_cookie": False, "max_failed_attempts": 5, "lockout_minutes": 15,
            "min_password_length": 8, "threads": 40, "default_dataset": None, "page_size_max": 500,
            "activity_file": "logs/console_activity.jsonl", "rule_flood_share": 0.3}


def load_settings(path: Path | None = None) -> dict:
    f = Path(path) if path else ROOT / "console.yaml"
    raw = (yaml.safe_load(f.read_text(encoding="utf-8")) or {}) if f.exists() else {}
    s = {**DEFAULTS, **raw}
    for key in ("users_file", "activity_file"):
        p = Path(s[key])
        s[key] = str(p if p.is_absolute() else ROOT / p)
    return s


def workspaces(root: Path = ROOT) -> dict[str, Path]:
    """The datasets the console can open: every workspaces/<name>/config with a source.yaml, and DSC_CONFIG."""
    out = {d.parent.name: d for d in sorted((root / "workspaces").glob("*/config")) if (d / "source.yaml").exists()}
    env = os.environ.get("DSC_CONFIG")
    if env:
        p = Path(env)
        p = (p if p.is_absolute() else Path.cwd() / p).resolve()
        if p not in [v.resolve() for v in out.values()] and (p / "source.yaml").exists():
            out[p.parent.name if p.parent.name not in out else f"{p.parent.name}-2"] = p
    return out


# --------------------------------------------------------------------------- tables as JSON
def plain(v):
    """A value JSON can carry: NaN and NaT become empty, dates text, numpy numbers Python numbers."""
    if v is None:
        return None
    if isinstance(v, (pd.Timestamp, datetime, date)):
        return None if pd.isna(v) else v.isoformat()
    if hasattr(v, "item"):                                       # numpy scalar
        v = v.item()
    if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
        return None
    if isinstance(v, (dict, list)):
        return json.loads(json.dumps(v, default=str))
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    return v


def table(df: pd.DataFrame | None) -> dict:
    if df is None:
        return {"columns": [], "rows": []}
    return {"columns": [str(c) for c in df.columns],
            "rows": [[plain(v) for v in row] for row in df.itertuples(index=False, name=None)]}


def records(df: pd.DataFrame) -> list[dict]:
    return [{str(k): plain(v) for k, v in zip(df.columns, row)} for row in df.itertuples(index=False, name=None)]


def error(status: int, code: str, message: str) -> HTTPException:
    return HTTPException(status_code=status, detail={"code": code, "message": message})


class Guard:
    """Security headers on every answer, and changes only from this app's own pages (the header)."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers") or []}
        if scope["method"] not in ("GET", "HEAD", "OPTIONS") and headers.get(HEADER) != "1":
            body = json.dumps({"error": {"code": "forbidden", "message": "Changes come from the console's own "
                                                                       "pages only."}}).encode()
            await send({"type": "http.response.start", "status": 403,
                        "headers": [(b"content-type", b"application/json")]})
            return await send({"type": "http.response.body", "body": body})
        docs = scope["path"] in ("/docs", "/openapi.json")

        async def send2(msg):
            if msg["type"] == "http.response.start":
                h = list(msg.get("headers") or [])
                h += [(b"x-content-type-options", b"nosniff"), (b"referrer-policy", b"no-referrer"),
                      (b"x-frame-options", b"DENY")]
                if scope["path"].startswith("/api/"):
                    h.append((b"cache-control", b"no-store"))
                if not docs:                                     # Swagger UI's page has a script of its own
                    h.append((b"content-security-policy",
                              b"default-src 'self'; img-src 'self' data:; style-src 'self' 'unsafe-inline'; "
                              b"connect-src 'self'; frame-ancestors 'none'"))
                msg = {**msg, "headers": h}
            await send(msg)
        await self.app(scope, receive, send2)


# --------------------------------------------------------------------------- the app
def create_app(settings: dict | None = None, spaces: dict[str, Path] | None = None, web_dir: Path | None = None):
    s = {**DEFAULTS, **(settings or load_settings())}
    spaces = dict(spaces if spaces is not None else workspaces())
    web_dir = Path(web_dir or WEB)
    users = Users(s["users_file"], s["max_failed_attempts"], s["lockout_minutes"], s["min_password_length"])
    sessions = Sessions(int(s["session_minutes"]), int(s["idle_minutes"]))
    consoles: dict = {}
    lock = threading.Lock()
    activity_lock = threading.Lock()
    default = s.get("default_dataset") or os.environ.get("DSC_DATASET")
    default = default if default in spaces else next(iter(spaces), None)

    @asynccontextmanager
    async def lifespan(_app):
        from anyio import to_thread                          # the thread pool the `def` routes run in
        to_thread.current_default_thread_limiter().total_tokens = int(s["threads"])
        yield

    app = FastAPI(title="DataSense Central console", version="1.0", lifespan=lifespan,
                  description="The insight engine's console: runs, insights, entities, scorecards, rules, queries.",
                  docs_url=None, redoc_url=None, openapi_url="/openapi.json")
    app.add_middleware(Guard)
    app.state.users, app.state.sessions = users, sessions

    # ------------------------------------------------------------------ errors in one shape
    def problem(status, code, message):
        return JSONResponse({"error": {"code": code, "message": message}}, status_code=status)

    @app.exception_handler(StarletteHTTPException)
    def http_error(request: Request, exc: StarletteHTTPException):
        d = exc.detail if isinstance(exc.detail, dict) else {"code": "not_found" if exc.status_code == 404 else
                                                             "error", "message": str(exc.detail)}
        return problem(exc.status_code, d.get("code", "error"), d.get("message", ""))

    @app.exception_handler(RequestValidationError)
    def invalid(request: Request, exc: RequestValidationError):
        first = (exc.errors() or [{}])[0]
        where = ".".join(str(x) for x in first.get("loc", []) if x not in ("body", "query", "path"))
        return problem(422, "invalid", f"{where}: {first.get('msg', 'not valid')}" if where else
                       first.get("msg", "Not valid."))

    # ------------------------------------------------------------------ who is asking
    def note(user: str | None, action: str, dataset: str | None = None, detail: str = ""):
        f = Path(s["activity_file"])
        f.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps({"at": datetime.now().isoformat(timespec="seconds"), "user": user, "action": action,
                           "dataset": dataset, "detail": detail})
        with activity_lock, f.open("a", encoding="utf-8") as out:
            out.write(line + "\n")

    def address(request: Request) -> str:
        return request.client.host if request.client else "?"

    def account(request: Request) -> dict:
        """Signed in (a new password may still be due)."""
        name = sessions.user(request.cookies.get(COOKIE))
        u = users.get(name) if name else None
        if not u or not u.get("active", True):
            raise error(401, "signed_out", "Please sign in.")
        return u

    def signed_in(u: dict = Depends(account)) -> dict:
        if u.get("must_change"):
            raise error(403, "must_change", "Choose a new password first.")
        return u

    def editor(u: dict = Depends(signed_in)) -> dict:
        """Changing anything: owners (the editor role was merged into owner)."""
        if u.get("role") != "owner":
            raise error(403, "owners_only", "Only an owner can do this. Your account can look and preview.")
        return u

    def owner(u: dict = Depends(signed_in)) -> dict:
        if u.get("role") != "owner":
            raise error(403, "owners_only", "Only an owner can do this.")
        return u

    def console(ds: str):
        if ds not in spaces:
            raise error(404, "no_dataset", "No such dataset.")
        with lock:
            if ds not in consoles:
                from ui.console import Console
                try:
                    consoles[ds] = Console(spaces[ds])
                except Exception as e:                           # noqa: BLE001 - a broken workspace config
                    raise error(500, "config", f"The dataset's config does not load: {e}") from e
            return consoles[ds]

    def read(fn):
        """A store read: 'a run is writing / no store yet' becomes a 503 the page can show."""
        from ui.console import StoreBusy
        try:
            return fn()
        except StoreBusy as e:
            raise error(503, "store_busy", str(e)) from e

    # ------------------------------------------------------------------ signing in
    @app.get("/api/v1/brand", tags=["Sign-in"], summary="The name on the sign-in page")
    def brand():
        return {"app": "DataSense Central", "subtitle": "Insight engine console"}

    @app.post("/api/v1/login", tags=["Sign-in"], summary="Sign in; sets the session cookie")
    def login(body: M.SignInIn, request: Request):
        ip = address(request)
        if sessions.blocked(ip):
            raise error(429, "too_many", "Too many attempts from this computer. Wait 15 minutes.")
        r = users.sign_in(body.username, body.password)
        if not r.ok:
            sessions.failed(ip)
            note(body.username[:40], "sign-in refused", detail=r.message)
            raise error(401, "sign_in_failed", r.message)
        note(r.user["username"], "signed in")
        resp = JSONResponse({"username": r.user["username"], "must_change": bool(r.user.get("must_change"))})
        resp.set_cookie(COOKIE, sessions.start(r.user["username"]), httponly=True, samesite="strict",
                        secure=bool(s["secure_cookie"]), path="/", max_age=int(s["session_minutes"]) * 60)
        return resp

    @app.post("/api/v1/logout", tags=["Sign-in"], summary="Sign out")
    def logout(request: Request):
        token = request.cookies.get(COOKIE)
        name = sessions.user(token)
        sessions.end(token)
        if name:
            note(name, "signed out")
        resp = JSONResponse({"signed_out": True})
        resp.delete_cookie(COOKIE, path="/")
        return resp

    @app.post("/api/v1/password", tags=["Sign-in"], summary="Change your password")
    def password(body: M.PasswordIn, u: dict = Depends(account)):
        try:
            users.change_password(u["username"], body.old, body.new)
        except ValueError as e:
            raise error(400, "password", str(e)) from e
        note(u["username"], "changed password")
        return {"changed": True}

    @app.get("/api/v1/me", response_model=M.Me, tags=["Sign-in"], summary="Who is signed in, and the datasets")
    def me(u: dict = Depends(account)):
        return {"username": u["username"], "name": u.get("name") or u["username"], "role": u.get("role", "viewer"),
                "must_change": bool(u.get("must_change")), "can_edit": u.get("role") == "owner",
                "can_approve": u.get("role") == "owner",
                "datasets": [{"id": k, "title": k.replace("_", " ").replace("-", " ").title()} for k in spaces],
                "default": default}

    @app.get("/api/v1/activity", response_model=M.Activity, tags=["Runs"],
             summary="Who signed in, started runs or saved rules (newest first)")
    def activity(limit: int = Query(200, ge=1, le=2000), u: dict = Depends(signed_in)):
        f = Path(s["activity_file"])
        lines = f.read_text(encoding="utf-8").splitlines()[-limit:] if f.exists() else []
        return {"rows": [json.loads(x) for x in reversed(lines) if x.strip()]}

    # ------------------------------------------------------------------ a dataset
    @app.get("/api/v1/ds/{ds}/info", response_model=M.Info, tags=["Dataset"], summary="Controls for the pages")
    def info(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        from ui.console import StoreBusy
        try:
            dates, msg = c.dates(), None
        except StoreBusy as e:
            dates, msg = [], str(e)
        return {"dataset": ds, "config_hash": str(c.cfg.hash), "engine": str(c.engine), "dates": dates,
                "latest": dates[0] if dates else None,
                "insights": [{"id": i["id"], "title": i.get("title", i["id"])} for i in c.cfg.insights],
                "entity_types": list(c.cfg.entity_types), "periods": list(c.cfg.periods),
                "store_ready": bool(dates), "store_message": msg}

    def job_of(c) -> dict:
        info = c.last_job()
        if not info:
            return {"state": "none"}
        running = c.running_job()
        state = ("running" if running else "finished" if info.get("exit") == 0 else
                 "failed" if "exit" in info else "stopped")
        return {"kind": info.get("kind"), "label": info.get("label"), "started": info.get("started"),
                "finished": info.get("finished"), "by": info.get("by"), "state": state, "log": c.job_log(120)}

    @app.get("/api/v1/ds/{ds}/runs", response_model=M.RunsPage, tags=["Runs"],
             summary="Summary of a date (default: the latest), run history and the console's job")
    def runs(ds: str, as_of: Optional[str] = None, u: dict = Depends(signed_in)):
        c = console(ds)
        from ui.console import StoreBusy
        try:
            day = as_of or c.latest_date()
            sm = c.run_summary(day) if day else None
            history = c.runs()
        except StoreBusy:
            day, sm, history = None, None, None
        summary = {"as_of": day}
        if sm:
            summary.update(total=sm["total"], bad=sm["bad"], good=sm["good"], new=sm["new"],
                           by_insight=table(sm["by_insight"]), by_entity_type=table(sm["by_entity_type"]))
        return {"summary": summary, "history": table(history), "job": job_of(c),
                "data_last_date": c.data_last_date()}                   # DS-DATES

    @app.get("/api/v1/ds/{ds}/job", response_model=M.Job, tags=["Runs"], summary="The console's run or backfill")
    def job(ds: str, u: dict = Depends(signed_in)):
        return job_of(console(ds))

    def launch(ds, u, what, fn):
        c = console(ds)
        try:
            fn(c)
        except (RuntimeError, ValueError) as e:
            raise error(409 if isinstance(e, RuntimeError) else 400, "not_started", str(e)) from e
        note(u["username"], what, ds)
        return job_of(c)

    @app.post("/api/v1/ds/{ds}/runs", response_model=M.Job, tags=["Runs"], summary="Start a run (editors)")
    def start_run(ds: str, body: M.RunIn, u: dict = Depends(editor)):
        return launch(ds, u, f"started run {body.as_of or 'latest date'}",
                      lambda c: c.start_run(body.as_of, by=u["username"], allow_after_data=body.allow_after_data))

    @app.post("/api/v1/ds/{ds}/backfill", response_model=M.Job, tags=["Runs"], summary="Start a backfill (editors)")
    def start_backfill(ds: str, body: M.BackfillIn, u: dict = Depends(editor)):
        return launch(ds, u, f"started backfill {body.date_from} to {body.date_to}",
                      lambda c: c.start_backfill(body.date_from, body.date_to, by=u["username"],
                                                 allow_after_data=body.allow_after_data))

    # ------------------------------------------------------------------ insights
    COLUMNS = ["score", "direction", "title", "period", "entity_type", "entity_name", "entity_id", "label",
               "metric", "actual", "expected", "change_pct", "is_new", "first_seen", "message", "insight_id",
               "insight_uid"]

    def filtered(c, as_of, insight, entity_type, direction, period, min_score, only_new, search):
        day = as_of or c.latest_date()
        if not day:
            return None, pd.DataFrame(columns=COLUMNS)
        df = c.insights(day, insight or None, entity_type or None, direction, period or None, int(min_score or 0),
                        bool(only_new), search or "")
        return day, df

    @app.get("/api/v1/ds/{ds}/insights", response_model=M.InsightsPage, tags=["Insights"],
             summary="Insights of a date, filtered and sorted, a page at a time")
    def insights(ds: str, as_of: Optional[str] = None, insight: Optional[list[str]] = Query(None),
                 entity_type: Optional[list[str]] = Query(None), direction: Optional[str] = None,
                 period: Optional[list[str]] = Query(None), min_score: int = Query(0, ge=0, le=100),
                 only_new: bool = False, search: str = Query("", max_length=100), sort: str = "score",
                 desc: bool = True, page: int = Query(1, ge=1), size: int = Query(50, ge=1, le=500),
                 u: dict = Depends(signed_in)):
        c = console(ds)
        day, df = read(lambda: filtered(c, as_of, insight, entity_type, direction, period, min_score, only_new,
                                        search))
        cols = [x for x in COLUMNS if x in df.columns]
        if sort in cols:
            df = df.sort_values(sort, ascending=not desc, kind="stable", na_position="last")
        size = min(size, int(s["page_size_max"]))
        part = df.iloc[(page - 1) * size: page * size]
        return {"as_of": day, "total": len(df), "page": page, "size": size, "columns": cols,
                "rows": records(part[cols])}

    @app.get("/api/v1/ds/{ds}/insights.csv", tags=["Insights"], summary="The same insights as a CSV file")
    def insights_csv(ds: str, as_of: Optional[str] = None, insight: Optional[list[str]] = Query(None),
                     entity_type: Optional[list[str]] = Query(None), direction: Optional[str] = None,
                     period: Optional[list[str]] = Query(None), min_score: int = Query(0, ge=0, le=100),
                     only_new: bool = False, search: str = Query("", max_length=100), u: dict = Depends(signed_in)):
        c = console(ds)
        day, df = read(lambda: filtered(c, as_of, insight, entity_type, direction, period, min_score, only_new,
                                        search))
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        return Response(buf.getvalue().encode("utf-8-sig"), media_type="text/csv",
                        headers={"content-disposition": f'attachment; filename="insights_{ds}_{day}.csv"'})

    @app.get("/api/v1/ds/{ds}/insights/{uid}", response_model=M.InsightDetail, tags=["Insights"],
             summary="One insight: drivers, evidence, its rule and facts")
    def insight(ds: str, uid: str, u: dict = Depends(signed_in)):
        c = console(ds)
        try:
            d = read(lambda: c.insight(uid))
        except KeyError as e:
            raise error(404, "not_found", "No such insight.") from e
        return {"row": {str(k): plain(v) for k, v in d["row"].items() if k != "facts_json"},
                "drivers": table(d["drivers"]), "evidence": table(d["evidence"]),
                "facts": plain(d["facts"]) or {}, "definition": plain(d["definition"]),
                "metric_definition": plain(d["metric_definition"])}

    # ------------------------------------------------------------------ what a dataset can be asked about
    def latest_or_none(c):
        from ui.console import StoreBusy
        try:
            return c.latest_date()
        except StoreBusy:
            return None

    def entity_type_of(c, et: str) -> dict:
        if et not in c.cfg.entity_types:
            raise error(404, "no_entity_type", "No such entity type.")
        return c.cfg.entity_types[et]

    def period_of(c, period: str) -> str:
        if period not in c.cfg.periods:
            raise error(422, "invalid", f"period: one of {', '.join(c.cfg.periods)}")
        return period

    @app.get("/api/v1/ds/{ds}/catalog", response_model=M.Catalog, tags=["Dataset"],
             summary="Metrics, entity types and dimensions, as configured")
    def catalog(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        return {"metrics": [{"id": m, "title": d.get("label", m), "unit": str(d.get("unit", "number")),
                             "ratio": "ratio" in d} for m, d in c.cfg.metrics.items()],
                "entity_types": [{"id": t, "kind": str(x.get("kind")), "within": x.get("within")}
                                 for t, x in c.cfg.entity_types.items()],
                "dimensions": [{"id": d, "title": t} for d, t in c.filterable().items()],
                "children": [{"id": d, "title": s.get("label", d), "of": s.get("of")}
                             for d, s in c.cfg.dimensions.items() if s.get("kind") == "children"],
                "periods": list(c.cfg.periods), "latest": latest_or_none(c)}

    # ------------------------------------------------------------------ entities
    @app.get("/api/v1/ds/{ds}/entities", response_model=M.EntityOptions, tags=["Entities"],
             summary="Every entity of a type on a date (a reporting line in its tree order)")
    def entities(ds: str, entity_type: str, as_of: Optional[str] = None, u: dict = Depends(signed_in)):
        c = console(ds)
        kind = str(entity_type_of(c, entity_type).get("kind"))
        day = as_of or read(c.latest_date)
        if not day:
            raise error(503, "store_busy", "No insights stored yet. Start a run on the Runs page.")
        e = read(lambda: c.entity_options(day, entity_type))
        rows = [{"id": str(r.entity_id), "name": str(plain(r.entity_name) or r.entity_id),
                 "label": plain(r.label), "depth": int(plain(r.depth) or 0)} for r in e.itertuples()]
        labels = sorted({str(r["label"]) for r in rows if r["label"]}) if kind == "tree" else []
        return {"as_of": day, "entity_type": entity_type, "kind": kind, "rows": rows, "labels": labels}

    @app.get("/api/v1/ds/{ds}/entities/{entity_type}/{entity_id:path}", response_model=M.EntityView, tags=["Entities"],
             summary="One entity: where it sits, its scorecard, what is directly under it, its insights")
    def entity(ds: str, entity_type: str, entity_id: str, as_of: Optional[str] = None, period: str = "mtd",
               u: dict = Depends(signed_in)):
        c = console(ds)
        entity_type_of(c, entity_type)
        period_of(c, period)
        day = as_of or read(c.latest_date)
        if not day:
            raise error(503, "store_busy", "No insights stored yet. Start a run on the Runs page.")
        v = read(lambda: c.entity_view(day, entity_type, entity_id, period))
        if v["card"].empty and v["name"] == entity_id:
            raise error(404, "not_found", "No such entity on that date.")
        ins = v["insights"]
        keep = [x for x in ("score", "direction", "title", "period", "is_new", "message", "insight_uid") if x in ins]
        return {"as_of": day, "entity_type": entity_type, "entity_id": entity_id, "name": str(v["name"]),
                "label": plain(v["label"]), "breadcrumb": [str(x) for x in v["breadcrumb"]],
                "card": table(v["card"]), "child_type": v["child_type"], "children": table(v["children"]),
                "insights": records(ins[keep])}

    # ------------------------------------------------------------------ scorecards
    def scorecard_frame(c, entity_type, period, metric, label, sort, ascending, prior, as_of):
        entity_type_of(c, entity_type)
        period_of(c, period)
        chosen = [m for m in (metric or []) if m in c.cfg.metrics]
        if not chosen:
            chosen = [m for m in c.cfg.metrics if "ratio" in c.cfg.metrics[m]][:4] or list(c.cfg.metrics)[:4]
        day = as_of or read(c.latest_date)
        if not day:
            raise error(503, "store_busy", "No insights stored yet. Start a run on the Runs page.")
        df = read(lambda: c.snapshot_table(day, period, entity_type, chosen, label or None,
                                           sort if sort in chosen else chosen[0], ascending, prior))
        return day, chosen, df

    def readable(c, df: pd.DataFrame, chosen: list) -> pd.DataFrame:
        """The stored numbers in each metric's own unit (Rs Cr, %, counts), changes as +x.x%."""
        from dsc.fmt import fmt_change
        out = df.copy()
        by_label = {c.label(m): m for m in chosen}
        for col in out.columns:
            base, _, part = str(col).partition(" · ")
            if base in by_label:
                m = by_label[base]
                out[col] = [fmt_change(v) if part == "change %" else c.f(v, m) for v in out[col]]
        return out

    @app.get("/api/v1/ds/{ds}/scorecard", response_model=M.Scorecard, tags=["Scorecards"],
             summary="Chosen metrics for every entity of a type, with the previous period and the change")
    def scorecard(ds: str, entity_type: str, period: str = "mtd", metric: Optional[list[str]] = Query(None),
                  label: Optional[list[str]] = Query(None), sort: Optional[str] = None, ascending: bool = False,
                  prior: bool = True, as_of: Optional[str] = None, u: dict = Depends(signed_in)):
        c = console(ds)
        day, chosen, df = scorecard_frame(c, entity_type, period, metric, label, sort, ascending, prior, as_of)
        return {"as_of": day, "entity_type": entity_type, "period": period, "total": len(df),
                "table": table(readable(c, df, chosen))}

    @app.get("/api/v1/ds/{ds}/scorecard.csv", tags=["Scorecards"], summary="The same scorecard as a CSV file")
    def scorecard_csv(ds: str, entity_type: str, period: str = "mtd", metric: Optional[list[str]] = Query(None),
                      label: Optional[list[str]] = Query(None), sort: Optional[str] = None, ascending: bool = False,
                      prior: bool = True, as_of: Optional[str] = None, u: dict = Depends(signed_in)):
        c = console(ds)
        day, _, df = scorecard_frame(c, entity_type, period, metric, label, sort, ascending, prior, as_of)
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        return Response(buf.getvalue().encode("utf-8-sig"), media_type="text/csv",
                        headers={"content-disposition":
                                 f'attachment; filename="scorecard_{ds}_{entity_type}_{period}_{day}.csv"'})

    # ------------------------------------------------------------------ query
    @app.get("/api/v1/ds/{ds}/dimension-values", tags=["Query"], summary="The values of one dimension (filters)")
    def dimension_values(ds: str, dimension: str, u: dict = Depends(signed_in)):
        c = console(ds)
        if dimension not in c.filterable():
            raise error(404, "no_dimension", "No such dimension.")
        vals = read(lambda: c.dimension_values(dimension))
        return {"dimension": dimension, "values": [str(plain(v)) for v in list(vals)[:5000] if plain(v) is not None]}

    def chart_of(c, data: pd.DataFrame, metrics: list, by: list) -> dict | None:
        """Over time: one line per metric (or per member when one metric is broken down), in readable units."""
        if "period_start" not in data or data.empty:
            return None
        m0 = metrics[0]
        unit = c.cfg.metrics[m0].get("unit", "number")
        if by and len(metrics) == 1 and by[0] in data:
            top = data.groupby(by[0])[m0].sum().sort_values(ascending=False).index[:4]
            wide = data[data[by[0]].isin(top)].pivot_table(index="period_start", columns=by[0], values=m0,
                                                           aggfunc="sum")
            series = {str(k): wide[k] for k in wide.columns}
        else:
            if by:
                return None
            wide = data.set_index("period_start")
            series = {c.label(m): wide[m] for m in metrics if m in wide}
            if len({c.cfg.metrics[m].get("unit") for m in metrics}) > 1:
                series = {c.label(m0): wide[m0]}
        x = [str(pd.Timestamp(v).date()) for v in wide.index]                  # dates: no time zone to shift
        peak = max([abs(float(v)) for s in series.values() for v in s if plain(v) is not None] or [0])
        scale, axis = 1, {"pct": "%", "count": "", "days": "days"}.get(unit, "")
        if unit == "inr":
            scale, axis = (1e7, "Cr") if peak >= 1e7 else (1e5, "L") if peak >= 1e5 else (1, "")
            axis = f"{c.cfg.currency().strip()} {axis}".strip()
        return {"type": "line", "x_kind": "time", "x": x, "axis": axis,
                "series": [{"name": k, "values": [None if plain(v) is None else round(float(v) / scale, 3)
                                                  for v in s]} for k, s in series.items()]}

    @app.post("/api/v1/ds/{ds}/query", response_model=M.QueryOut, tags=["Query"],
              summary="Any metrics, breakdowns, filters and period: the calculation the Viewer's chat uses, "
                      "without access limits")
    def query(ds: str, body: M.QueryIn, u: dict = Depends(signed_in)):
        c = console(ds)
        bad = [m for m in body.metrics if m not in c.cfg.metrics]
        if bad:
            raise error(422, "invalid", f"Unknown metric: {', '.join(bad)}")
        bad = [d for d in body.by + list(body.filters) if d not in c.cfg.dimensions]
        if bad:
            raise error(422, "invalid", f"Unknown dimension: {', '.join(bad)}")
        entity = None
        if body.entity:
            entity_type_of(c, body.entity.type)
            entity = (body.entity.type, body.entity.id)
        custom = bool(body.start or body.end)
        if custom and not (body.start and body.end):
            raise error(422, "invalid", "A custom period needs both a start and an end date.")
        try:
            r, shown = read(lambda: c.run_query(body.metrics, body.by, {k: v for k, v in body.filters.items() if v},
                                                entity, None if custom else body.period, body.start, body.end,
                                                body.time_grain, body.top))
        except HTTPException:                                      # already the API's answer (store busy)
            raise
        except Exception as e:                                     # noqa: BLE001 - the engine says what was wrong
            raise error(400, "query", str(e)) from e
        win = lambda w: {"start": str(w.start), "end": str(w.end)} if w is not None else None   # noqa: E731
        return {"window": win(r.window), "prior": win(r.prior), "notes": [str(n) for n in r.notes],
                "table": table(shown), "data": table(r.data),
                "chart": chart_of(c, r.data, body.metrics, body.by) if body.time_grain else None,
                "evidence": plain(r.evidence) or {}}

    # ------------------------------------------------------------------ configuration
    @app.get("/api/v1/ds/{ds}/config", response_model=M.ConfigPage, tags=["Configuration"],
             summary="Validation, coverage, metrics, entity types, data files, every approved version and the rule "
                     "change history")
    def config_page(ds: str, u: dict = Depends(signed_in)):
        from dsc.config import FILES
        c = console(ds)
        errors, warnings = c.validation()
        return {"config_hash": str(c.cfg.hash), "validation": {"errors": [str(x) for x in errors],
                                                                "warnings": [str(x) for x in warnings]},
                "coverage": table(c.coverage()), "metrics": table(c.metrics_table()),
                "entity_types": table(c.entities_table()), "data_files": table(c.data_files()),
                "files": list(FILES), "history": table(history_of(c)), "versions": table(c.version_history()),
                "state": c.config_state()}

    def history_of(c) -> pd.DataFrame:
        h = c.change_history()
        keep = [x for x in ("time", "author", "insight", "from_version", "to_version", "reason", "backup") if x in h]
        return h[keep].iloc[::-1] if len(h) else h

    @app.get("/api/v1/ds/{ds}/config/files/{name}", response_model=M.ConfigFile, tags=["Configuration"],
             summary="One of the dataset's configuration files, as text")
    def config_file(ds: str, name: str, u: dict = Depends(signed_in)):
        from dsc.config import FILES
        if name not in FILES:                                # only these five: never any other path
            raise error(404, "not_found", "No such configuration file.")
        return {"name": name, "text": console(ds).config_files()[name]}     # the version in use

    @app.post("/api/v1/ds/{ds}/config/reload", tags=["Configuration"],
              summary="Read the configuration again (the active approved version once the folder is adopted)")
    def config_reload(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        with lock:
            try:
                c.reload()
            except Exception as e:                           # noqa: BLE001 - a broken file: say which
                raise error(400, "config", f"The configuration does not load: {e}") from e
        note(u["username"], "reloaded configuration", ds)
        return {"config_hash": str(c.cfg.hash)}

    # ------------------------------------------------------------------ data model (DS-LINKS)
    def data_model(ds: str):
        from ui.datamodel import DataModel
        return DataModel(console(ds))

    def modelled(fn):
        try:
            return fn()
        except ValueError as e:                                      # a bad file, a missing folder: say why
            raise error(400, "data_model", str(e)) from e

    @app.get("/api/v1/ds/{ds}/datamodel", tags=["Data model"],
             summary="How the tables link: links made, links not made with the reasons, keys, the main fact, the "
                     "saved relationships.yaml (the first visit reads the gold folder, which can take a minute)")
    def datamodel(ds: str, refresh: bool = False, u: dict = Depends(signed_in)):
        return modelled(lambda: data_model(ds).model(refresh=refresh))

    @app.post("/api/v1/ds/{ds}/datamodel/try", tags=["Data model"],
              summary="The same page for a relationships.yaml that is not saved (nothing is written)")
    def datamodel_try(ds: str, body: M.RelationshipsIn, u: dict = Depends(signed_in)):
        return modelled(lambda: data_model(ds).model(text=body.text))

    @app.post("/api/v1/ds/{ds}/datamodel/check", tags=["Data model"],
              summary="Measure one proposed link: codes found, rows found, after clean-up, what stops it")
    def datamodel_check(ds: str, body: M.LinkCheckIn, u: dict = Depends(signed_in)):
        return modelled(lambda: data_model(ds).check(body.child.strip(), body.master.strip()))

    @app.post("/api/v1/ds/{ds}/datamodel/save", tags=["Data model"],
              summary="Save relationships.yaml (owners; checked first; the old file is kept)")
    def datamodel_save(ds: str, body: M.RelationshipsIn, u: dict = Depends(editor)):
        out = modelled(lambda: data_model(ds).save(body.text, u["username"]))
        note(u["username"], "saved relationships.yaml", ds)
        return out

    @app.post("/api/v1/ds/{ds}/datamodel/draft", tags=["Data model"],
              summary="Draft a configuration with the saved links in <workspace>_draft, with a preview (owners); "
                      "the configuration in use is not changed")
    def datamodel_draft(ds: str, u: dict = Depends(editor)):
        out = modelled(lambda: data_model(ds).start_draft(u["username"]))
        note(u["username"], "started a draft with the saved links", ds)
        return out

    @app.get("/api/v1/ds/{ds}/datamodel/draft", tags=["Data model"], summary="The draft's state, log and REVIEW.md")
    def datamodel_draft_state(ds: str, u: dict = Depends(signed_in)):
        return data_model(ds).draft_state()

    # ------------------------------------------------------------------ rule lab
    def rule_of(c, rid: str) -> dict:
        r = next((i for i in c.cfg.insights if i.get("id") == rid), None)
        if r is None:
            raise error(404, "not_found", "No such insight rule.")
        return r

    def parse(c, rid: str, text: str) -> tuple[dict | None, list, int | None]:
        """The proposed definition, or why it does not read (with the line, from 1, for the editor)."""
        try:
            yaml.safe_load(text)
        except yaml.YAMLError as e:
            mark = getattr(e, "problem_mark", None)
            return None, [f"Not valid YAML: {getattr(e, 'problem', None) or e}"], (mark.line + 1) if mark else None
        try:
            return c.parse_definition(rid, text), [], None
        except ValueError as e:
            return None, [str(e)], None

    @app.get("/api/v1/ds/{ds}/rules", response_model=list[M.Rule], tags=["Rule lab"], summary="Every insight rule")
    def rules(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        counts = c.shadow_counts()
        return [{"id": i["id"], "title": i.get("title", i["id"]), "version": int(i.get("version", 1)),
                 "metric": str(i.get("metric", "")), "detector": str(i.get("detector", "")),
                 "status": i.get("status") or "live",
                 "shadow_counted": counts.get(i["id"]) if i.get("status") == "shadow" else None,
                 "shadow_needed": c.shadow_needed(i) if i.get("status") == "shadow" else None}
                for i in c.cfg.insights]

    @app.get("/api/v1/ds/{ds}/rules/{rid}", response_model=M.RuleText, tags=["Rule lab"],
             summary="One rule's definition, as YAML")
    def rule(ds: str, rid: str, u: dict = Depends(signed_in)):
        c = console(ds)
        r = rule_of(c, rid)
        return {"id": rid, "version": int(r.get("version", 1)), "yaml": c.insight_yaml(rid),
                "status": r.get("status") or "live", "base": str(c.cfg.hash)}

    @app.post("/api/v1/ds/{ds}/rules/{rid}/check", response_model=M.RuleCheck, tags=["Rule lab"],
              summary="Would this definition be accepted? (nothing is saved)")
    def rule_check(ds: str, rid: str, body: M.RuleIn, u: dict = Depends(signed_in)):
        c = console(ds)
        rule_of(c, rid)
        d, errs, line = parse(c, rid, body.yaml)
        if d is None:
            return {"errors": errs, "line": line}
        return {"errors": [str(x) for x in c.check_definition(rid, d)], "line": None}

    def few(df: pd.DataFrame, n: int = 500) -> dict:
        cols = [x for x in ("period", "entity_type", "entity_name", "label", "direction", "actual", "expected",
                            "score", "message") if x in df]
        return table(df[cols].head(n))

    @app.post("/api/v1/ds/{ds}/rules/{rid}/preview", response_model=M.Preview, tags=["Rule lab"],
              summary="Run the saved and the proposed rule on the same latest data, in memory (nothing is saved)")
    def rule_preview(ds: str, rid: str, body: M.RuleIn, u: dict = Depends(signed_in)):
        c = console(ds)
        rule_of(c, rid)
        d, errs, line = parse(c, rid, body.yaml)
        if d is None:
            return {"errors": errs, "line": line}
        try:
            p = read(lambda: c.preview(rid, d, body.as_of))
        except HTTPException:
            raise
        except Exception as e:                                       # noqa: BLE001 - the engine says what failed
            return {"errors": [f"The preview could not run: {e}"]}
        if p.get("errors"):
            return {"errors": [str(x) for x in p["errors"]]}
        return preview_out(p)

    def preview_out(p: dict) -> dict:
        return {"errors": [], "as_of": str(p["as_of"]), "now": len(p["current"]), "proposed": len(p["proposed"]),
                "summary": table(p["summary"]), "appear": few(p["appear"]), "disappear": few(p["disappear"]),
                "unchanged": few(p["unchanged"]), "judged": int(p.get("judged", 0)),
                "share": float(p.get("share", 0.0)),
                "flood": bool(p.get("judged")) and float(p.get("share", 0.0)) > float(s["rule_flood_share"])}

    save_lock = threading.Lock()

    @app.post("/api/v1/ds/{ds}/rules/{rid}/save", response_model=M.Saved, tags=["Rule lab"],
              summary="Save a new version of the rule (editors). Checked first; the old file is kept in _history/")
    def rule_save(ds: str, rid: str, body: M.SaveIn, u: dict = Depends(editor)):
        c = console(ds)
        rule_of(c, rid)
        d, errs, _ = parse(c, rid, body.yaml)
        if d is None:
            raise error(400, "not_saved", "; ".join(errs))
        with save_lock:
            out = changing(lambda: c.save_definition(rid, d, u["username"], body.reason.strip(), body.base))
        note(u["username"], f"saved rule {rid} v{out['version']}", ds, body.reason.strip()[:200])
        return {"id": rid, "version": int(out["version"]), "backup": Path(out["backup"]).name,
                "config_version": out.get("config_version")}

    def changing(fn):
        """A rule change: someone else's change in between is a 409, a refusal a 400 / 403, both with the reason."""
        from ui.console import Conflict
        try:
            return fn()
        except Conflict as e:
            raise error(409, "changed_meanwhile", str(e)) from e
        except PermissionError as e:
            raise error(403, "not_allowed", str(e)) from e
        except Exception as e:                                       # noqa: BLE001 - invalid, or nothing changed
            raise error(400, "not_saved", str(e)) from e

    # ------------------------------------------------------------------ new rules, copies, status, shadow mode
    @app.get("/api/v1/ds/{ds}/new-rule/template", response_model=M.RuleText, tags=["Rule lab"],
             summary="A starting definition for a new rule (from an existing rule with the same detector)")
    def new_rule_template(ds: str, metric: str = Query("", max_length=80), detector: str = Query("", max_length=80),
                          u: dict = Depends(signed_in)):
        c = console(ds)
        return {"id": "", "version": 1, "yaml": c.new_rule_template(metric or None, detector or None),
                "status": "shadow", "base": str(c.cfg.hash)}

    @app.get("/api/v1/ds/{ds}/new-rule/choices", response_model=M.NewRuleChoices, tags=["Rule lab"],
             summary="The metrics and detectors a new rule can use")
    def new_rule_choices(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        return {"metrics": [{"id": k, "title": str(m.get("label", k))} for k, m in c.cfg.metrics.items()
                            if m.get("polarity", "neutral") != "neutral"],
                "detectors": [{"id": k, "title": k.replace("_", " ")} for k in c.cfg.detectors]}

    def parse_new(c, body) -> tuple[dict | None, list, int | None]:
        d, errs, line = parse(c, body.id, body.yaml)
        if d is not None:
            try:
                c.check_new_id(body.id, {i["id"] for i in c.cfg.insights})
            except ValueError as e:
                return None, [str(e)], None
            d.update(status="shadow", version=1)
        return d, errs, line

    @app.post("/api/v1/ds/{ds}/new-rule/check", response_model=M.RuleCheck, tags=["Rule lab"],
              summary="Would this new rule be accepted? (nothing is saved)")
    def new_rule_check(ds: str, body: M.NewRuleIn, u: dict = Depends(signed_in)):
        c = console(ds)
        d, errs, line = parse_new(c, body)
        if d is None:
            return {"errors": errs, "line": line}
        missing = [k for k in c.NEW_RULE_NEEDS if d.get(k) in (None, "")]
        return {"errors": [f"a new rule needs {k}" for k in missing] + [str(x) for x in c.check_definition(body.id, d)],
                "line": None}

    @app.post("/api/v1/ds/{ds}/new-rule/preview", response_model=M.Preview, tags=["Rule lab"],
              summary="What a new rule would find on the latest data, in memory (nothing is saved)")
    def new_rule_preview(ds: str, body: M.NewRuleIn, u: dict = Depends(signed_in)):
        c = console(ds)
        d, errs, line = parse_new(c, body)
        if d is None:
            return {"errors": errs, "line": line}
        try:
            p = read(lambda: c.preview(body.id, d, body.as_of))
        except HTTPException:
            raise
        except Exception as e:                                       # noqa: BLE001
            return {"errors": [f"The preview could not run: {e}"]}
        if p.get("errors"):
            return {"errors": [str(x) for x in p["errors"]]}
        return preview_out(p)

    @app.post("/api/v1/ds/{ds}/new-rule", response_model=M.RuleChanged, tags=["Rule lab"],
              summary="Create a rule (editors). It starts in shadow mode: seen only here until an owner approves it")
    def new_rule_save(ds: str, body: M.NewRuleSave, u: dict = Depends(editor)):
        c = console(ds)
        d, errs, _ = parse(c, body.id, body.yaml)
        if d is None:
            raise error(400, "not_saved", "; ".join(errs))
        with save_lock:
            out = changing(lambda: c.create_rule(body.id, d, u["username"], body.reason.strip(), body.base))
        note(u["username"], f"created rule {body.id} (shadow mode)", ds, body.reason.strip()[:200])
        return out

    @app.post("/api/v1/ds/{ds}/rules/{rid}/duplicate", response_model=M.RuleChanged, tags=["Rule lab"],
              summary="Copy a rule under a new id (editors). The copy starts switched off")
    def rule_duplicate(ds: str, rid: str, body: M.DuplicateIn, u: dict = Depends(editor)):
        c = console(ds)
        rule_of(c, rid)
        with save_lock:
            out = changing(lambda: c.duplicate_rule(rid, body.new_id, body.title, u["username"],
                                                    body.reason.strip(), body.base))
        note(u["username"], f"copied rule {rid} to {body.new_id} (off)", ds, body.reason.strip()[:200])
        return out

    @app.post("/api/v1/ds/{ds}/rules/{rid}/status", response_model=M.RuleChanged, tags=["Rule lab"],
              summary="Switch a rule off, or start shadow mode for a rule that is off (editors)")
    def rule_status(ds: str, rid: str, body: M.StatusIn, u: dict = Depends(editor)):
        c = console(ds)
        rule_of(c, rid)
        with save_lock:
            out = changing(lambda: c.set_status(rid, body.status, u["username"], body.reason.strip(), body.base))
        note(u["username"], f"rule {rid}: {body.status}", ds, body.reason.strip()[:200])
        return out

    @app.get("/api/v1/ds/{ds}/rules/{rid}/shadow", response_model=M.ShadowReview, tags=["Rule lab"],
             summary="A rule's shadow mode: daily runs counted (and why others were not), what it would say")
    def rule_shadow(ds: str, rid: str, u: dict = Depends(signed_in)):
        c = console(ds)
        rule_of(c, rid)
        rv = c.shadow_review(rid)
        return {**{k: rv[k] for k in ("id", "version", "status", "counted", "needed", "ready", "fired_per_run")},
                "runs": table(rv["runs"]), "sample": table(rv["sample"])}

    @app.post("/api/v1/ds/{ds}/rules/{rid}/go-live", response_model=M.Request, tags=["Rule lab"],
              summary="Ask an owner to take a rule from shadow mode to live (editors; when shadow mode is done)")
    def rule_go_live(ds: str, rid: str, body: M.ReasonIn, u: dict = Depends(editor)):
        c = console(ds)
        rule_of(c, rid)
        r = changing(lambda: c.request_go_live(rid, u["username"], body.reason.strip()))
        note(u["username"], f"asked for rule {rid} to go live", ds, body.reason.strip()[:200])
        return request_out(r, u)

    @app.post("/api/v1/ds/{ds}/rules/{rid}/extend", response_model=M.RuleChanged, tags=["Rule lab"],
              summary="Keep a rule in shadow mode for more daily runs (owners)")
    def rule_extend(ds: str, rid: str, body: M.ExtendIn, u: dict = Depends(owner)):
        c = console(ds)
        rule_of(c, rid)
        with save_lock:
            out = changing(lambda: c.extend_shadow(rid, body.runs, u["username"], body.reason.strip()))
        note(u["username"], f"rule {rid}: shadow mode extended to {out['shadow_runs']} runs", ds,
             body.reason.strip()[:200])
        return out

    # ------------------------------------------------------------------ approvals
    def request_out(r: dict, u: dict) -> dict:
        owners = users.owners()
        mine = r.get("author") == u["username"]
        can = (u.get("role") == "owner" and r.get("state") == "pending"
               and (not mine or owners == [u["username"]]))
        return {"id": r["id"], "state": r.get("state", ""), "summary": r.get("summary", ""),
                "author": r.get("author", ""), "reason": r.get("reason", ""), "created": str(r.get("created", "")),
                "closed_by": r.get("closed_by"), "closed_at": str(r["closed_at"]) if r.get("closed_at") else None,
                "note": r.get("note"), "approval_mode": r.get("approval_mode"),
                "rule": (r.get("action") or {}).get("rule"), "op": (r.get("action") or {}).get("op"),
                "subject": subject_of(r.get("action") or {}), "you_can_approve": can, "self_approval": can and mine}

    def subject_of(action: dict) -> str:
        from ui.definitions import Definitions
        return Definitions.subject(action)

    @app.get("/api/v1/ds/{ds}/requests", response_model=list[M.Request], tags=["Approvals"],
             summary="Changes waiting for an owner, then the recent decisions")
    def approvals(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        rows = c.requests()
        rows = [r for r in rows if r.get("state") == "pending"] + [r for r in rows if r.get("state") != "pending"][:30]
        return [request_out(r, u) for r in rows]

    @app.get("/api/v1/ds/{ds}/requests/{req}/preview", response_model=M.RequestPreview, tags=["Approvals"],
             summary="What a waiting change would do: a new metric's values on the latest data, the file differences")
    def request_preview(ds: str, req: str, u: dict = Depends(signed_in)):
        c = console(ds)
        out = changing(lambda: read(lambda: c.request_preview(req)))
        v = out.get("values")
        if v is not None:
            out["values"] = values_out(v)
        return out

    def values_out(v: dict) -> dict:
        return {"errors": [], "as_of": v["as_of"], "unit": v.get("unit"), "empty": bool(v["empty"]),
                "entity_type": v.get("entity_type"), "periods": table(v["periods"]), "entities": table(v["entities"])}

    # ------------------------------------------------------------------ definitions: metrics, dimensions, ...
    def change_of(c, body: M.ChangeIn) -> dict:
        """The form's change as an action for ui/definitions.py."""
        op = body.op
        if op == "add_metric":
            if body.metric is None:
                raise error(400, "not_sent", "the metric's form is missing")
            mid, d = c.definitions.metric_from_form(body.metric.model_dump())
            return {"op": op, "id": mid, "definition": d}
        if op == "add_dimension":
            return {"op": op, "id": (body.id or "").strip(),
                    "definition": {"column": body.column, "label": (body.label or "").strip()}}
        if op == "add_entity_type":
            d = {"kind": "attribute", "columns": [body.column] if body.column else [],
                 "label": (body.label or "").strip()}
            if body.within:
                d["within"] = body.within
            if body.dimensions:
                d["dimensions"] = list(body.dimensions)
            return {"op": op, "id": (body.id or "").strip(), "definition": d}
        if op in ("relabel", "retire"):
            a = {"op": op, "section": body.section, "id": body.id}
            if op == "relabel":
                a["label"] = (body.label or "").strip()
            return a
        return {"op": op, "file": body.file, "text": body.text or ""}

    @app.get("/api/v1/ds/{ds}/definitions/choices", response_model=M.DefChoices, tags=["Definitions"],
             summary="What the forms can offer: fact tables and columns (no people columns), metrics, units, ...")
    def def_choices(ds: str, u: dict = Depends(signed_in)):
        c = console(ds)
        return {**c.definitions.choices(), "version": c.cfg.version}

    @app.post("/api/v1/ds/{ds}/definitions/check", response_model=M.ChangeCheck, tags=["Definitions"],
              summary="Would this change be accepted? What still uses the item? (nothing is saved)")
    def def_check(ds: str, body: M.ChangeIn, u: dict = Depends(signed_in)):
        c = console(ds)
        a = change_of(c, body)
        d = c.definitions
        used = d.used_by(a["section"], a["id"]) if a["op"] == "retire" and a.get("section") and a.get("id") else []
        return {"errors": [str(x) for x in d.problems(a)], "summary": d.summary(a), "used_by": used}

    @app.post("/api/v1/ds/{ds}/definitions/metric-values", response_model=M.MetricValues, tags=["Definitions"],
              summary="A proposed metric's values on the latest data, before it is sent (nothing is saved)")
    def def_values(ds: str, body: M.MetricForm, u: dict = Depends(signed_in)):
        c = console(ds)
        mid, d = c.definitions.metric_from_form(body.model_dump())
        errors = c.definitions.metric_problems(mid, d)
        if errors:
            return {"errors": errors}
        try:
            v = read(lambda: c.definitions.metric_values(mid, d))
        except HTTPException:
            raise
        except Exception as e:                                       # noqa: BLE001
            return {"errors": [f"It could not be measured: {e}"]}
        return values_out(v)

    @app.post("/api/v1/ds/{ds}/definitions/propose", response_model=M.Request, tags=["Definitions"],
              summary="Send a change for an owner's approval (editors: new metrics; owners: any change)")
    def def_propose(ds: str, body: M.ProposeIn, u: dict = Depends(editor)):
        c = console(ds)
        a = change_of(c, body.change)
        r = changing(lambda: c.propose(a, u["username"], body.reason.strip(), u.get("role", "")))
        note(u["username"], f"proposed: {r.get('summary', '')}", ds, body.reason.strip()[:200])
        return request_out(r, u)

    @app.get("/api/v1/ds/{ds}/definitions/file/{name}", response_model=M.FileText, tags=["Definitions"],
             summary="A file of the approved version in use, to edit (owners send the new text for approval)")
    def def_file(ds: str, name: str, u: dict = Depends(signed_in)):
        from ui.definitions import EDITABLE_FILES, ELSEWHERE
        if name in ELSEWHERE:
            raise error(400, "not_editable", f"{name} can't be edited here: {ELSEWHERE[name]}.")
        if name not in EDITABLE_FILES:
            raise error(404, "not_found", "No such configuration file.")
        c = console(ds)
        return {"name": name, "text": c.config_files()[name], "version": c.cfg.version}

    @app.post("/api/v1/ds/{ds}/requests/{req}/approve", response_model=M.RuleChanged, tags=["Approvals"],
              summary="Approve a waiting change (owners; a different owner unless you are the only one)")
    def approve(ds: str, req: str, body: M.ApproveIn, u: dict = Depends(owner)):
        c = console(ds)
        with save_lock:
            out = changing(lambda: c.approve(req, u["username"], users.owners(), body.confirm))
        note(u["username"], f"approved {out['id']} ({out['approval_mode']})", ds)
        return out

    @app.post("/api/v1/ds/{ds}/requests/{req}/reject", response_model=M.Request, tags=["Approvals"],
              summary="Reject a waiting change (owners), or withdraw your own")
    def reject(ds: str, req: str, body: M.RejectIn, u: dict = Depends(editor)):
        c = console(ds)
        r = changing(lambda: c.reject(req, u["username"], body.note.strip(), u.get("role") == "owner"))
        note(u["username"], f"{r['state']} request {req}", ds, body.note.strip()[:200])
        return request_out(r, u)

    # ------------------------------------------------------------------ the API page and the React app
    @app.get("/docs", include_in_schema=False)
    def docs():
        from fastapi.openapi.docs import get_swagger_ui_html
        local = (web_dir / "swagger" / "swagger-ui-bundle.js").is_file()
        base = "swagger/" if local else "https://cdn.jsdelivr.net/npm/swagger-ui-dist@5.17.14/"
        return get_swagger_ui_html(openapi_url="openapi.json", title=app.title,
                                   swagger_js_url=base + "swagger-ui-bundle.js", swagger_css_url=base + "swagger-ui.css")

    if (web_dir / "index.html").is_file():
        app.mount("/", StaticFiles(directory=str(web_dir), html=True), name="web")
    else:
        @app.get("/", include_in_schema=False)
        def not_built():
            return HTMLResponse("<p>The console's pages are not built yet: cd console_web, npm install, "
                                "npm run build.</p>")
    return app
