"""
Ascent — WHOOP snapshot API.

A tiny read-only service that holds Omar's WHOOP connection and returns a
compact snapshot of his latest data to the Ascent app. No secrets live in
this code — they come from environment variables on the host.

Endpoints:
  GET /healthz            -> {"ok": true}
  GET /api/snapshot       -> latest WHOOP snapshot (requires ?key=API_KEY)
"""
import os
import time
import asyncio
import logging
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, HTMLResponse

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("ascent")

WHOOP_API = "https://api.prod.whoop.com/developer/v2"
TOKEN_URL = "https://api.prod.whoop.com/oauth/oauth2/token"

CLIENT_ID = os.environ.get("WHOOP_CLIENT_ID", "")
CLIENT_SECRET = os.environ.get("WHOOP_CLIENT_SECRET", "")
SEED_REFRESH = os.environ.get("WHOOP_REFRESH_TOKEN", "")
API_KEY = os.environ.get("API_KEY", "")
REDIS_URL = os.environ.get("REDIS_URL", "")
SCOPES = "read:profile read:body_measurement read:cycles read:recovery read:sleep read:workout offline"

# ---- rotating refresh-token storage ----------------------------------------
# WHOOP rotates the refresh token on every use, so we must persist the newest
# one. Use Redis (Render Key Value) when available; fall back to memory + seed.
_mem = {"refresh": SEED_REFRESH, "access": "", "access_exp": 0.0}
_redis = None
if REDIS_URL:
    try:
        import redis  # type: ignore
        _redis = redis.Redis.from_url(REDIS_URL, decode_responses=True)
        _redis.ping()
        log.info("Connected to Redis for token persistence.")
    except Exception as e:  # pragma: no cover
        log.warning("Redis unavailable (%s); using in-memory token store.", e)
        _redis = None


def _get_refresh() -> str:
    if _redis is not None:
        try:
            v = _redis.get("whoop_refresh")
            if v:
                return v
        except Exception as e:
            log.warning("Redis get failed: %s", e)
    return _mem["refresh"] or SEED_REFRESH


def _set_refresh(token: str) -> None:
    _mem["refresh"] = token
    if _redis is not None:
        try:
            _redis.set("whoop_refresh", token)
        except Exception as e:
            log.warning("Redis set failed: %s", e)


async def get_access_token(force: bool = False) -> str:
    now = time.time()
    if not force and _mem["access"] and now < _mem["access_exp"] - 60:
        return _mem["access"]
    refresh = _get_refresh()
    if not refresh:
        raise HTTPException(500, "No WHOOP refresh token configured.")
    data = {
        "grant_type": "refresh_token",
        "refresh_token": refresh,
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "scope": SCOPES,
    }
    async with httpx.AsyncClient(timeout=20) as c:
        r = await c.post(TOKEN_URL, data=data,
                         headers={"Content-Type": "application/x-www-form-urlencoded"})
    if r.status_code != 200:
        log.error("Token refresh failed %s: %s", r.status_code, r.text[:300])
        raise HTTPException(502, "WHOOP token refresh failed.")
    j = r.json()
    _mem["access"] = j["access_token"]
    _mem["access_exp"] = now + int(j.get("expires_in", 3600))
    if j.get("refresh_token"):
        _set_refresh(j["refresh_token"])  # store the rotated token
    return _mem["access"]


async def wget(client: httpx.AsyncClient, path: str, token: str, params=None):
    r = await client.get(f"{WHOOP_API}{path}", params=params,
                         headers={"Authorization": f"Bearer {token}"})
    if r.status_code == 401:
        token = await get_access_token(force=True)
        r = await client.get(f"{WHOOP_API}{path}", params=params,
                             headers={"Authorization": f"Bearer {token}"})
    if r.status_code != 200:
        log.warning("GET %s -> %s", path, r.status_code)
        return None
    return r.json()


def _latest(records, key="updated_at"):
    recs = [x for x in (records or []) if x]
    if not recs:
        return None
    try:
        return sorted(recs, key=lambda x: x.get(key) or x.get("start") or "", reverse=True)[0]
    except Exception:
        return recs[0]


def _mins(ms):
    try:
        return round(float(ms) / 60000.0)
    except Exception:
        return None


def _num(x, nd=None):
    if x is None:
        return None
    try:
        v = float(x)
        return round(v, nd) if nd is not None else v
    except Exception:
        return None


async def build_snapshot():
    token = await get_access_token()
    out = {"ok": True, "ts": datetime.now(timezone.utc).isoformat()}
    async with httpx.AsyncClient(timeout=25) as c:
        prof = await wget(c, "/user/profile/basic", token)
        if prof:
            out["name"] = prof.get("first_name")

        body = await wget(c, "/user/measurement/body", token)
        if body:
            out["body"] = {
                "height_m": _num(body.get("height_meter"), 2),
                "weight_kg": _num(body.get("weight_kilogram"), 1),
                "max_hr": _num(body.get("max_heart_rate")),
            }

        rec = await wget(c, "/recovery", token, {"limit": 6})
        # Recovery is generated the morning after each sleep; order by created_at
        # (newest first) so the latest recovery is today's, not an older one that
        # was merely recomputed (updated) more recently.
        recs = sorted((rec or {}).get("records", []),
                      key=lambda x: x.get("created_at") or "", reverse=True)
        latest_rec = recs[0] if recs else None
        skins = []
        for x in recs:
            s = (x or {}).get("score") or {}
            if s.get("skin_temp_celsius") is not None:
                skins.append(float(s["skin_temp_celsius"]))
        if latest_rec:
            s = latest_rec.get("score") or {}
            skin_c = _num(s.get("skin_temp_celsius"), 2)
            skin_dev = None
            if skin_c is not None and len(skins) >= 2:
                base = sum(skins[1:]) / len(skins[1:])
                skin_dev = round(skin_c - base, 1)
            out["recovery"] = {
                "score": _num(s.get("recovery_score")),
                "hrv": _num(s.get("hrv_rmssd_milli"), 1),
                "rhr": _num(s.get("resting_heart_rate")),
                "spo2": _num(s.get("spo2_percentage")),
                "skin_c": skin_c,
                "skin_dev": skin_dev,
            }
        scored = [x for x in recs if (x.get("score") or {}).get("recovery_score") is not None]
        if len(scored) >= 2:
            out["recovery_prev"] = _num(scored[1]["score"]["recovery_score"])
        if scored:
            vals = [float(x["score"]["recovery_score"]) for x in scored]
            out["recovery_avg"] = round(sum(vals) / len(vals))

        slp = await wget(c, "/activity/sleep", token, {"limit": 6})
        naps = (slp or {}).get("records", [])
        latest_sleep = _latest([x for x in naps if not x.get("nap")]) or _latest(naps)
        if latest_sleep:
            s = latest_sleep.get("score") or {}
            stg = s.get("stage_summary") or {}
            need = s.get("sleep_needed") or {}
            in_bed = _mins(stg.get("total_in_bed_time_milli"))
            awake = _mins(stg.get("total_awake_time_milli"))
            out["sleep"] = {
                "perf": _num(s.get("sleep_performance_percentage")),
                "efficiency": _num(s.get("sleep_efficiency_percentage")),
                "resp": _num(s.get("respiratory_rate"), 1),
                "in_bed_min": in_bed,
                "asleep_min": (in_bed - awake) if (in_bed is not None and awake is not None) else None,
                "deep_min": _mins(stg.get("total_slow_wave_sleep_time_milli")),
                "rem_min": _mins(stg.get("total_rem_sleep_time_milli")),
                "light_min": _mins(stg.get("total_light_sleep_time_milli")),
                "awake_min": awake,
                "debt_min": _mins(need.get("need_from_sleep_debt_milli")),
            }

        cyc = await wget(c, "/cycle", token, {"limit": 3})
        latest_cycle = _latest((cyc or {}).get("records", []))
        if latest_cycle:
            s = latest_cycle.get("score") or {}
            kj = s.get("kilojoule")
            out["cycle"] = {
                "strain": _num(s.get("strain"), 1),
                "avg_hr": _num(s.get("average_heart_rate")),
                "max_hr": _num(s.get("max_heart_rate")),
                "cal": round(float(kj) / 4.184) if kj is not None else None,
                "steps": _num(latest_cycle.get("step_count") or s.get("step_count")),
            }

        wk = await wget(c, "/activity/workout", token, {"limit": 10})
        wk_recs = [x for x in (wk or {}).get("records", []) if x]

        def _map_wk(w):
            s = (w or {}).get("score") or {}
            kj = s.get("kilojoule")
            dur = None
            try:
                st = datetime.fromisoformat(w["start"].replace("Z", "+00:00"))
                en = datetime.fromisoformat(w["end"].replace("Z", "+00:00"))
                dur = round((en - st).total_seconds() / 60)
            except Exception:
                pass
            return {
                "sport": w.get("sport_name"),
                "strain": _num(s.get("strain"), 1),
                "avg_hr": _num(s.get("average_heart_rate")),
                "max_hr": _num(s.get("max_heart_rate")),
                "cal": round(float(kj) / 4.184) if kj is not None else None,
                "dur_min": dur,
                "start": w.get("start"),
            }

        wk_sorted = sorted(wk_recs, key=lambda x: x.get("start") or "", reverse=True)
        if wk_sorted:
            out["workout"] = _map_wk(wk_sorted[0])          # latest (back-compat)
            out["workouts"] = [_map_wk(x) for x in wk_sorted[:8]]  # recent list
    return out


app = FastAPI(title="Ascent WHOOP API")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET"],
    allow_headers=["*"],
)


# ---- serve the Ascent app itself (same origin as the API) ------------------
_APP_HTML = ""
try:
    with open(os.path.join(os.path.dirname(__file__), "app_index.html"),
              "r", encoding="utf-8") as _f:
        _APP_HTML = _f.read()
except Exception as e:  # pragma: no cover
    log.warning("app_index.html not loaded: %s", e)


@app.get("/", response_class=HTMLResponse)
async def home(key: str = Query(default="")):
    # Gate the app behind the key so only the owner's bookmarked URL opens it.
    # The key lives only in that URL, never in the code or the served HTML.
    if API_KEY and key != API_KEY:
        return HTMLResponse(
            "<!doctype html><meta charset=utf-8><meta name=viewport content='width=device-width,initial-scale=1'>"
            "<title>Ascent</title><body style='margin:0;background:#0b1020;color:#9fb0d0;"
            "font:16px -apple-system,system-ui,sans-serif;display:grid;place-items:center;height:100vh'>"
            "<div style='text-align:center;padding:24px'>\u2191<br>Open Ascent from your saved link.</div>",
            status_code=401,
        )
    if not _APP_HTML:
        return HTMLResponse("<h1>Ascent</h1><p>App not loaded.</p>", status_code=200)
    return HTMLResponse(_APP_HTML)


@app.get("/healthz")
async def healthz():
    return {"ok": True}


# ---- keep the free instance warm (self-ping) -------------------------------
# Render spins a free web service down after ~15 min without inbound traffic.
# Pinging our own public URL every 10 min keeps it awake, so the first open
# never waits for a cold start. Render sets RENDER_EXTERNAL_URL automatically.
_SELF_URL = os.environ.get(
    "RENDER_EXTERNAL_URL", "https://ascent-whoop-api.onrender.com"
).rstrip("/")


async def _keep_warm():
    await asyncio.sleep(30)
    while True:
        try:
            async with httpx.AsyncClient(timeout=20) as c:
                await c.get(f"{_SELF_URL}/healthz")
        except Exception as e:  # pragma: no cover
            log.warning("keep-warm ping failed: %s", e)
        await asyncio.sleep(600)  # 10 min, under Render's ~15-min idle cutoff


@app.on_event("startup")
async def _startup():
    asyncio.create_task(_keep_warm())


@app.get("/api/snapshot")
async def snapshot(key: str = Query(default="")):
    if API_KEY and key != API_KEY:
        raise HTTPException(401, "bad key")
    try:
        data = await build_snapshot()
    except HTTPException:
        raise
    except Exception as e:
        log.exception("snapshot failed")
        return JSONResponse({"ok": False, "error": str(e)}, status_code=500)
    return data
