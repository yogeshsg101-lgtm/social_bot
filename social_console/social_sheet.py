"""
Load social leads from a published Google Sheet CSV export URL and/or a local CSV file.

Sheet must be shared as “Anyone with the link can view” for the default export URL to work,
or set SOCIAL_LEADS_LOCAL_PATH / sync the CSV into the repo (e.g. Zapier → Drive → file).
"""

from __future__ import annotations

import csv
import io
import logging
from pathlib import Path
from typing import Any

import httpx

log = logging.getLogger("social-sheet")


def default_sheet_export_url(sheet_id: str, gid: str = "0") -> str:
    return f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}"


def parse_csv_text(text: str) -> list[dict[str, Any]]:
    text = (text or "").lstrip("\ufeff")
    if not text.strip():
        return []
    reader = csv.DictReader(io.StringIO(text))
    return [dict(row) for row in reader if row]


async def fetch_url_csv(url: str, timeout: float = 45.0) -> str:
    async with httpx.AsyncClient(timeout=httpx.Timeout(timeout, connect=15.0), follow_redirects=True) as client:
        r = await client.get(url)
        r.raise_for_status()
        return r.text


def read_local_csv(path: Path) -> str:
    return path.read_text(encoding="utf-8", errors="replace")


async def load_social_leads(
    *,
    url: str | None,
    local_paths: list[Path],
    limit: int = 500,
) -> tuple[list[dict[str, Any]], str]:
    """
    Returns (rows, source_description).
    Tries URL first when given; falls back to first existing local path.
    """
    url = (url or "").strip()
    last_err: str | None = None

    if url:
        try:
            raw = await fetch_url_csv(url)
            rows = parse_csv_text(raw)
            return rows[:limit], f"url:{url[:80]}…"
        except Exception as e:
            last_err = str(e)
            log.warning("CSV URL fetch failed: %s", e)

    for p in local_paths:
        if p.is_file():
            try:
                raw = read_local_csv(p)
                rows = parse_csv_text(raw)
                desc = f"file:{p}"
                if last_err:
                    desc += f" (URL failed: {last_err[:120]})"
                return rows[:limit], desc
            except Exception as e:
                log.warning("Local CSV read failed %s: %s", p, e)
                last_err = str(e)

    return [], last_err or "no data source"
