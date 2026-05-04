# Social Lead Console

Standalone UI and API in this folder: **typed chat**, **voice** (same WebSocket stack as `app/`), **Vapi outbound calling**, and a **Social leads** tab fed by **Google Sheet CSV export** or a **local CSV** (your pipeline can overwrite the file as it updates).

This is **not** the US Real Estate dashboard — branding and property features were removed. Voice/chat use the same server stack (`OPENAI_API_KEY`, `/ws/session`) but should call the **unified Internal Company Chatbot** workflow in n8n (single Qdrant KB + history/summary webhooks), not the real-estate CSV workflow.

### n8n (marketing KB + Qdrant)

1. Import / update **`Internal Chatbot Marketing Developer Separate KB Prod.json`** in n8n (workflow name: **Internal Company Chatbot Unified KB**). It mirrors the **US Real Estate** layout for side paths:
   - **Chat** → `Internal Company Chatbot` → **`Normalize Chat Out`** (same `{ "output": "..." }` contract as the property bot).
   - **Get History Webhook** → Postgres fetch → **Format History** → **Return History** (same paths as US: `conversation-history`).
   - **Quick Summary Webhook** → build prompt → **Quick Summary Agent** → normalize → return (same path as US: `us-real-estate-quick-summary`).
2. **Deactivate** the old **US Real Estate Chatbot** workflow (or any other workflow) that registers the same webhook **paths**, or n8n will conflict on `conversation-history` / `us-real-estate-quick-summary`.
3. Main chat memory is **Postgres Chat Memory** (same `n8n_chat_histories` table as US) keyed by **`Chat Interface`** `sessionId`, so **conversation history** and **quick summary** behave like the real-estate app.
4. Activate the workflow and copy the **Chat** webhook URL (ends with `/webhook/<id>/chat` on n8n Cloud).
5. In repo root **`.env`** set **`N8N_SOCIAL_WEBHOOK_URL`** to that URL.  
   When you run **only** `social_console`, it sets `N8N_WEBHOOK_URL` from `N8N_SOCIAL_WEBHOOK_URL`, or from `N8N_KB_WEBHOOK_URL` if the social URL is unset, and forces company KB lead prompts (`CHAT_LEAD_DEFAULT_N8N_CHAT_KIND=kb`).  
   The main real-estate app on port 5050 can keep using **`N8N_WEBHOOK_URL`** for the property workflow if that workflow stays active on another n8n instance or path.

## Run

From the **repository root** (so `app/` imports resolve):

```bash
pip install -r requirements.txt   # repo root
uvicorn social_console.main:app --reload --port 5051
```

Open **http://127.0.0.1:5051/**

## Data sources (in order)

1. **`SOCIAL_SHEET_CSV_URL`** — full URL to a CSV (e.g. Google Sheet export).
2. Else **`GOOGLE_SHEET_ID`** + **`GOOGLE_SHEET_GID`** — builds  
   `https://docs.google.com/spreadsheets/d/{id}/export?format=csv&gid={gid}`  
   Default sheet id matches your shared sheet; the sheet must be viewable without login, or fetch will fail and fall back to files.
3. **Local CSV**, first file that exists:
   - `SOCIAL_LEADS_LOCAL_PATH` (relative to repo root unless absolute)
   - `Social Leads - Social Leads.csv` (repo root)
   - `social_console/data/social_leads.csv` (demo rows)

## Environment (repo root `.env`)

| Variable | Purpose |
|----------|---------|
| `OPENAI_API_KEY` | STT/TTS + realtime |
| `N8N_SOCIAL_WEBHOOK_URL` | **Recommended:** marketing + Qdrant chatbot Chat URL (overrides `N8N_WEBHOOK_URL` when running social_console) |
| `N8N_WEBHOOK_URL` | Fallback if `N8N_SOCIAL_WEBHOOK_URL` is unset |
| `VAPI_PRIVATE_KEY`, `VAPI_ASSISTANT_ID`, `VAPI_PHONE_NUMBER_ID` | Outbound calls |
| `GOOGLE_SHEET_ID`, `GOOGLE_SHEET_GID` | Sheet CSV export |
| `SOCIAL_SHEET_CSV_URL` | Override export URL |
| `SOCIAL_LEADS_LOCAL_PATH` | Prefer a synced CSV path |

## Tabs

- **Dashboard** — Quick overview + outbound call (no social row context unless you selected one earlier in-session).
- **Social leads** — Table from CSV; **click a row** to attach CRM context to **voice** and to **Vapi** `metadata.relationshipContext` on the next outbound call.
- **Integration** — How to wire Google Sheets / env / fallbacks.
- **Call history** — Proxied Vapi list.
