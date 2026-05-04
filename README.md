# Social Lead Console (standalone)

Portable **Social Lead Console** only: voice + typed chat + Vapi + Google Sheet leads, backed by a **minimal** `app/` package (WebSocket, STT, TTS, n8n chat session). There is **no** US real estate dashboard, no `frontend/`, and no property CSV `data/`.

Copy this whole folder anywhere; paths resolve inside this directory only.

## Setup

1. `cd` into this folder (you should see `app/`, `social_console/`, `requirements.txt`, `pyproject.toml`).
2. Create a venv if you like, then: `pip install -r requirements.txt` (installs this project in editable mode and pulls dependencies from `pyproject.toml`).
3. `cp .env.example .env` and set keys (at minimum `OPENAI_API_KEY`, `N8N_SOCIAL_WEBHOOK_URL` or `N8N_KB_WEBHOOK_URL`, and Vapi fields if you use calling).

Run the Social Lead Console from **any** directory (no `PYTHONPATH`):

```bash
uvicorn social_console.main:app --reload --host 127.0.0.1 --port 5051
```

`.env` is read from the project root next to `social_console/` (the folder that contains `pyproject.toml`), not from your current working directory.

## Refresh from the monorepo

From the **repository root**:

```bash
./scripts/pack_standalone.sh
```

That re-syncs `social_console/` and the slim `app/` subset into `standalone/`.
