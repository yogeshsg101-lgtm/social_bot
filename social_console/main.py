"""
Social Lead Console — voice + typed chat + Vapi calling; leads from Google Sheet CSV or local file.

Run from repo root:
  uvicorn social_console.main:app --reload --port 5051

Uses parent `.env` (`OPENAI_API_KEY`, `N8N_SOCIAL_WEBHOOK_URL` or `N8N_WEBHOOK_URL`, `VAPI_*`). Same WebSocket + TTS + `app.chat_session` n8n stack as the main app.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
from pathlib import Path

from dotenv import load_dotenv

_PKG_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _PKG_DIR.parent

load_dotenv(_REPO_ROOT / ".env", override=False)

# Unified n8n chat (Qdrant KB) — import app.* only after this so call_n8n sees the right URL.
_social_n8n = (os.environ.get("N8N_SOCIAL_WEBHOOK_URL") or "").strip()
_kb_n8n = (os.environ.get("N8N_KB_WEBHOOK_URL") or "").strip()
if _social_n8n:
    os.environ["N8N_WEBHOOK_URL"] = _social_n8n
elif _kb_n8n:
    os.environ["N8N_WEBHOOK_URL"] = _kb_n8n
# Company KB lead flow (no “listings” copy); optional second URL via N8N_KB_WEBHOOK_URL when set.
os.environ["CHAT_LEAD_DEFAULT_N8N_CHAT_KIND"] = "kb"

import requests  # noqa: E402
from fastapi import FastAPI, Query, Request, WebSocket  # noqa: E402
from fastapi.middleware.cors import CORSMiddleware  # noqa: E402
from fastapi.responses import HTMLResponse, JSONResponse, Response  # noqa: E402
from fastapi.staticfiles import StaticFiles  # noqa: E402
from pydantic import BaseModel, ConfigDict  # noqa: E402
from starlette.middleware.base import BaseHTTPMiddleware  # noqa: E402

from app.tts_service import synthesize_wav_bytes  # noqa: E402
from app.websocket_handler import run_session_websocket  # noqa: E402

from .social_sheet import default_sheet_export_url, load_social_leads  # noqa: E402

log = logging.getLogger("social-console")
if _social_n8n:
    log.info("N8N_SOCIAL_WEBHOOK_URL overrides N8N_WEBHOOK_URL for this process (unified KB chatbot).")
elif _kb_n8n:
    log.info("N8N_SOCIAL_WEBHOOK_URL unset; using N8N_KB_WEBHOOK_URL for Social Lead Console chat.")
else:
    log.warning(
        "Neither N8N_SOCIAL_WEBHOOK_URL nor N8N_KB_WEBHOOK_URL is set; chat uses N8N_WEBHOOK_URL from .env "
        "(ensure that URL matches the n8n workflow you intend).",
    )
STATIC_DIR = _PKG_DIR / "static"

DEFAULT_SHEET_ID = "1R4R2eKSKHy9pD4UVwdUObOH6e264RmVI46Qew02s54w"


def _env(name: str, default: str = "") -> str:
    return (os.environ.get(name) or default).strip()


def normalize_phone(phone: str) -> str:
    raw = (phone or "").strip()
    if raw in ("", "—", "-", "–"):
        return ""
    digits = "".join(c for c in raw if c.isdigit())
    if not digits:
        return ""
    explicit_plus = raw.startswith("+")
    if len(digits) == 11 and digits.startswith("1"):
        return "+" + digits
    if len(digits) == 10:
        return "+1" + digits
    if explicit_plus or len(digits) > 11:
        return "+" + digits
    return "+" + digits


class PrivateNetworkAccessMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        response = await call_next(request)
        if request.headers.get("access-control-request-private-network") == "true":
            response.headers["Access-Control-Allow-Private-Network"] = "true"
        return response


class SpeakTextBody(BaseModel):
    text: str = ""


class ClientVoiceEvent(BaseModel):
    ts: int
    level: str = "info"
    event: str
    detail: dict | None = None


class ClientVoiceLogBatch(BaseModel):
    model_config = ConfigDict(extra="ignore")

    sessionId: str | None = None
    href: str | None = None
    userAgent: str | None = None
    events: list[ClientVoiceEvent]


class VapiOutboundBody(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str = ""
    phone: str = ""
    email: str = ""
    relationshipContext: str = ""


VAPI_BASE = "https://api.vapi.ai"


def _vapi_headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}


client_voice_log = logging.getLogger("client-voice-social")
if not client_voice_log.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter("%(message)s"))
    client_voice_log.addHandler(_h)
client_voice_log.setLevel(logging.INFO)
client_voice_log.propagate = False

app = FastAPI(title="Social Lead Console")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)
app.add_middleware(PrivateNetworkAccessMiddleware)


@app.get("/health")
async def health():
    return {"ok": True, "app": "social-console"}


@app.get("/", response_class=HTMLResponse)
async def index_page():
    html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
    return HTMLResponse(content=html, headers={"Cache-Control": "no-store"})


@app.get("/api/social-leads")
async def api_social_leads(
    limit: int = Query(500, ge=1, le=5000),
):
    """
    Rows from Google Sheet CSV export (see env) or local CSV fallback.
    """
    custom_url = _env("SOCIAL_SHEET_CSV_URL")
    sheet_id = _env("GOOGLE_SHEET_ID", DEFAULT_SHEET_ID)
    gid = _env("GOOGLE_SHEET_GID", "0")
    url = custom_url or default_sheet_export_url(sheet_id, gid)

    local_override = _env("SOCIAL_LEADS_LOCAL_PATH")
    paths: list[Path] = []
    if local_override:
        paths.append((_REPO_ROOT / local_override).resolve() if not Path(local_override).is_absolute() else Path(local_override))
    paths.append((_REPO_ROOT / "Social Leads - Social Leads.csv").resolve())
    paths.append((_PKG_DIR / "data" / "social_leads.csv").resolve())

    rows, src = await load_social_leads(url=url, local_paths=paths, limit=limit)
    return {"count": len(rows), "source": src, "rows": rows}


@app.post("/api/voice-speak")
async def api_voice_speak(body: SpeakTextBody):
    text = (body.text or "").strip()
    if not text:
        return JSONResponse({"error": "text is required"}, status_code=400)
    text = text[:8000]
    cancel = asyncio.Event()
    try:
        wav = await synthesize_wav_bytes(text, cancel)
    except Exception as e:
        return JSONResponse({"error": str(e)}, status_code=500)
    if not wav:
        return Response(status_code=204)
    return Response(content=wav, media_type="audio/wav")


@app.post("/api/client-logs")
async def client_logs(batch: ClientVoiceLogBatch):
    base = {
        "sessionId": batch.sessionId,
        "href": batch.href,
        "userAgent": batch.userAgent,
    }
    for ev in batch.events:
        line = json.dumps(
            {**base, "ts": ev.ts, "level": ev.level, "event": ev.event, "detail": ev.detail or {}},
            ensure_ascii=False,
        )
        client_voice_log.info(line)
    return {"ok": True, "received": len(batch.events)}


@app.get("/api/vapi/calls")
async def vapi_list_calls(request: Request):
    token = _env("VAPI_PRIVATE_KEY")
    if not token:
        return JSONResponse(
            {"error": "Missing VAPI_PRIVATE_KEY in .env"},
            status_code=500,
        )
    qs = request.url.query
    url = f"{VAPI_BASE}/call" + (f"?{qs}" if qs else "")

    def _get():
        return requests.get(url, headers=_vapi_headers(token), timeout=60)

    r = await asyncio.to_thread(_get)
    if not r.ok:
        return JSONResponse(
            {"error": "Vapi list calls failed", "status": r.status_code, "body": r.text[:4000]},
            status_code=502,
        )
    try:
        return r.json()
    except ValueError:
        return JSONResponse({"error": "Vapi returned non-JSON", "raw": r.text[:2000]}, status_code=502)


@app.post("/api/vapi/outbound")
async def vapi_outbound(body: VapiOutboundBody):
    token = _env("VAPI_PRIVATE_KEY")
    assistant_id = _env("VAPI_ASSISTANT_ID")
    phone_number_id = _env("VAPI_PHONE_NUMBER_ID")
    if not token or not assistant_id or not phone_number_id:
        return JSONResponse(
            {
                "error": (
                    "Missing VAPI_PRIVATE_KEY, VAPI_ASSISTANT_ID, or VAPI_PHONE_NUMBER_ID in .env."
                )
            },
            status_code=500,
        )

    phone_e164 = normalize_phone(body.phone)
    if not phone_e164:
        return JSONResponse({"error": "phone is required (E.164)"}, status_code=400)

    lead_name = (body.name or "").strip() or "Lead"
    lead_email = (body.email or "").strip()
    customer: dict = {"number": phone_e164}
    if lead_name and lead_name != "Lead":
        customer["name"] = lead_name

    meta: dict = {"leadName": lead_name, "leadEmail": lead_email}
    rc = (body.relationshipContext or "").strip()
    if rc:
        meta["relationshipContext"] = rc[:4000]

    payload: dict = {
        "assistantId": assistant_id,
        "phoneNumberId": phone_number_id,
        "customer": customer,
        "metadata": meta,
    }

    def _post():
        return requests.post(
            f"{VAPI_BASE}/call",
            headers=_vapi_headers(token),
            data=json.dumps(payload),
            timeout=60,
        )

    r = await asyncio.to_thread(_post)
    try:
        data = r.json()
    except ValueError:
        data = {"raw": r.text[:4000]}
    if not r.ok:
        return JSONResponse(
            {"error": "Vapi create call failed", "status": r.status_code, "vapi": data},
            status_code=502,
        )
    return data


@app.websocket("/ws/session")
async def ws_session(ws: WebSocket):
    await run_session_websocket(ws)


app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
