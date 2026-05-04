"""
OpenAI Text-to-Speech (HTTP). Streaming binary PCM for low latency; WAV helper for HTTP playback.
"""

from __future__ import annotations

import asyncio
import io
import logging
import os
import wave
from collections.abc import AsyncIterator

import httpx

log = logging.getLogger("openai-tts")

OPENAI_SPEECH_URL = "https://api.openai.com/v1/audio/speech"
OPENAI_TTS_MODEL_DEFAULT = "gpt-4o-mini-tts"
OPENAI_TTS_VOICE_DEFAULT = "nova"
# OpenAI PCM output is 24 kHz mono s16le for speech API when response_format is pcm
TTS_PCM_SAMPLE_RATE = 24000


def _api_key() -> str:
    k = (os.environ.get("OPENAI_API_KEY") or "").strip()
    if not k:
        raise RuntimeError("OPENAI_API_KEY is not set")
    return k


def _headers() -> dict[str, str]:
    return {"Authorization": f"Bearer {_api_key()}", "Content-Type": "application/json"}


async def iter_tts_pcm_chunks(text: str, cancel: asyncio.Event) -> AsyncIterator[bytes]:
    """Yield raw PCM s16le mono (24 kHz) chunks as they arrive from OpenAI."""
    t = (text or "").strip()
    if not t:
        return
    t = t[:4096]
    model = (os.environ.get("OPENAI_TTS_MODEL") or OPENAI_TTS_MODEL_DEFAULT).strip()
    voice = (os.environ.get("OPENAI_TTS_VOICE") or OPENAI_TTS_VOICE_DEFAULT).strip()
    body_stream = {
        "model": model,
        "voice": voice,
        "input": t,
        "response_format": "pcm",
        "stream_format": "audio",
    }
    body_full = {"model": model, "voice": voice, "input": t, "response_format": "pcm"}
    async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=30.0)) as client:
        use_fallback = False
        async with client.stream("POST", OPENAI_SPEECH_URL, headers=_headers(), json=body_stream) as resp:
            if resp.status_code >= 400:
                err_body = (await resp.aread())[:2000]
                log.warning(
                    "TTS stream HTTP %s: %s",
                    resp.status_code,
                    err_body.decode(errors="replace"),
                )
                use_fallback = True
            else:
                resp.raise_for_status()
                async for chunk in resp.aiter_bytes():
                    if cancel.is_set():
                        break
                    if chunk:
                        yield chunk
        if use_fallback:
            r2 = await client.post(OPENAI_SPEECH_URL, headers=_headers(), json=body_full)
            r2.raise_for_status()
            if not cancel.is_set():
                yield r2.content


async def synthesize_wav_bytes(text: str, cancel: asyncio.Event) -> bytes:
    """Full WAV (PCM16 mono 24 kHz) for browser decodeAudioData."""
    pcm = bytearray()
    async for part in iter_tts_pcm_chunks(text, cancel):
        pcm.extend(part)
    if cancel.is_set() or not pcm:
        return b""
    buf = io.BytesIO()
    with wave.open(buf, "wb") as wf:
        wf.setnchannels(1)
        wf.setsampwidth(2)
        wf.setframerate(TTS_PCM_SAMPLE_RATE)
        wf.writeframes(bytes(pcm))
    return buf.getvalue()
