"""
OpenAI Realtime API — transcription-only session (no model answers).
Audio: PCM mono little-endian at 24000 Hz (required by Realtime transcription).
"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import os
from typing import Any
from urllib.parse import quote

from .ws_compat import connect_authorized

log = logging.getLogger("openai-stt")

OPENAI_REALTIME_WS = (os.environ.get("OPENAI_REALTIME_BASE") or "wss://api.openai.com/v1/realtime").strip()


def _transcription_session_update() -> dict[str, Any]:
    """
    GA Realtime transcription session (see OpenAI Realtime transcription guide).
    Connect with ``?intent=transcription`` only — adding ``?model=`` to the URL is rejected
    (invalid_model) for this mode. Transcription model lives here under ``audio.input``.
    """
    model = (os.environ.get("OPENAI_TRANSCRIPTION_MODEL") or "gpt-4o-mini-transcribe").strip()
    # Keep this short. Longer prompts can be echoed back as transcripts by Realtime.
    prompt = (
        os.environ.get("OPENAI_TRANSCRIPTION_PROMPT")
        or "Transcribe spoken English using Latin letters only."
    ).strip()
    t_block: dict[str, Any] = {
        "model": model,
        # Voice product: always English output regardless of .env locale overrides.
        "language": "en",
    }
    if prompt:
        t_block["prompt"] = prompt[:1024]
    return {
        "type": "session.update",
        "session": {
            "type": "transcription",
            "audio": {
                "input": {
                    "format": {"type": "audio/pcm", "rate": 24000},
                    "noise_reduction": {"type": "near_field"},
                    "transcription": t_block,
                    "turn_detection": {
                        "type": "server_vad",
                        "threshold": float(os.environ.get("OPENAI_VAD_THRESHOLD", "0.5")),
                        "prefix_padding_ms": int(os.environ.get("OPENAI_VAD_PREFIX_MS", "300")),
                        # Longer silence before a turn is finalized — avoids submitting mid-thought pauses (1–2s).
                        "silence_duration_ms": int(os.environ.get("OPENAI_VAD_SILENCE_MS", "2000")),
                    },
                }
            },
        },
    }


class OpenAIRealtimeTranscriber:
    """Owns one OpenAI Realtime WebSocket configured for transcription only."""

    __slots__ = ("_api_key", "_ws", "_recv_task", "_queue")

    def __init__(self, api_key: str):
        self._api_key = api_key.strip()
        self._ws: Any = None
        self._recv_task: asyncio.Task | None = None
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=256)

    @property
    def connected(self) -> bool:
        return self._ws is not None and self._recv_task is not None and not self._recv_task.done()

    async def connect(self) -> None:
        if self.connected:
            return
        # Transcription-only GA: ``wss://.../realtime?intent=transcription`` (no ``model=`` query).
        intent = (os.environ.get("OPENAI_REALTIME_INTENT") or "transcription").strip()
        url = f"{OPENAI_REALTIME_WS}?intent={quote(intent, safe='')}"
        self._ws = await connect_authorized(
            url,
            authorization=f"Bearer {self._api_key}",
            max_size=None,
        )
        await self._ws.send(json.dumps(_transcription_session_update()))
        self._recv_task = asyncio.create_task(self._reader_loop())
        log.info(
            "OpenAI Realtime connected (url_intent=%s, transcribe_model=%s)",
            intent,
            (os.environ.get("OPENAI_TRANSCRIPTION_MODEL") or "gpt-4o-mini-transcribe").strip(),
        )

    async def _reader_loop(self) -> None:
        assert self._ws is not None
        try:
            async for raw in self._ws:
                try:
                    ev = json.loads(raw)
                except ValueError:
                    continue
                typ = ev.get("type")
                if typ == "error":
                    log.warning("OpenAI Realtime error event: %s", ev)
                try:
                    self._queue.put_nowait(ev)
                except asyncio.QueueFull:
                    _ = await self._queue.get()
                    self._queue.put_nowait(ev)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("OpenAI Realtime reader stopped: %s", e)
            try:
                self._queue.put_nowait({"type": "internal.stt_fatal", "message": str(e)})
            except asyncio.QueueFull:
                pass
        finally:
            try:
                self._queue.put_nowait({"type": "internal.stt_shutdown"})
            except Exception:
                pass

    async def recv_event(self) -> dict[str, Any]:
        return await self._queue.get()

    async def send_pcm24_append(self, pcm_s16le_mono: bytes) -> None:
        if not self._ws:
            raise RuntimeError("OpenAI STT not connected")
        payload = {
            "type": "input_audio_buffer.append",
            "audio": base64.b64encode(pcm_s16le_mono).decode("ascii"),
        }
        await self._ws.send(json.dumps(payload))

    async def clear_input_audio_buffer(self) -> None:
        """Drop buffered mic audio without committing a turn (e.g. user ended voice call)."""
        if not self._ws:
            return
        await self._ws.send(json.dumps({"type": "input_audio_buffer.clear"}))

    async def aclose(self) -> None:
        if self._recv_task:
            self._recv_task.cancel()
            try:
                await self._recv_task
            except asyncio.CancelledError:
                pass
            self._recv_task = None
        if self._ws:
            try:
                await self._ws.close()
            except Exception:
                pass
            self._ws = None
