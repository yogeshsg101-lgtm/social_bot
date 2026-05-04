"""
Unified WebSocket: typed chat (n8n + lead flow), voice mic → STT, streamed TTS, interrupts.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import struct

from fastapi import WebSocket, WebSocketDisconnect

from .chat_session import apply_crm_to_session, get_lead_session, replace_lead_session
from .interruption_manager import InterruptionManager
from .stt_service import OpenAIRealtimeTranscriber
from .tts_service import iter_tts_pcm_chunks

log = logging.getLogger("voice-ws")

MIC_KIND = 0x01
TTS_KIND = 0x02


def _pcm16_peak(pcm_s16le: bytes) -> float:
    n = len(pcm_s16le) // 2
    if n <= 0:
        return 0.0
    mx = 0
    for i in range(0, 2 * n, 2):
        v = struct.unpack_from("<h", pcm_s16le, i)[0]
        a = abs(v)
        if a > mx:
            mx = a
    return mx / 32768.0


_NOISE_INTERJECTION = re.compile(
    r"^\s*(mhm|hm|hmm|mmm|mm|uh|um|uhm|erm|er)\s*\.{0,3}\s*$",
    re.I,
)


def _likely_brief_noise_transcript(text: str) -> bool:
    """Single-syllable backchannels / noise often hallucinated or from room tone after TTS."""
    t = (text or "").strip()
    if not t or len(t) > 16:
        return False
    return bool(_NOISE_INTERJECTION.match(t))


def _discard_as_transcription_prompt_echo(text: str) -> bool:
    """
    OpenAI Realtime can surface the transcription `prompt` as user text (often after silence / VAD).
    Never forward that to the client or n8n.
    """
    t = (text or "").strip()
    if not t:
        return True
    low = t.lower()
    if low.startswith("context:"):
        return True
    if "###" in t and ("transcribe" in low or "latin letters" in low):
        return True
    if "transcribe in english using latin letters" in low:
        return True
    if "do not output devanagari" in low or "do not output gurmukhi" in low:
        return True
    if "non-latin scripts" in low:
        return True
    return False


_NON_LATIN_SCRIPT = re.compile(r"[\u0900-\u097f\u0980-\u09ff\u0a00-\u0a7f\u0a80-\u0aff\u0b00-\u0b7f]")


def _contains_non_latin_script(text: str) -> bool:
    """Guardrail for occasional Indic-script misfires when the product expects English."""
    t = (text or "").strip()
    if not t:
        return False
    return bool(_NON_LATIN_SCRIPT.search(t))


async def run_session_websocket(ws: WebSocket) -> None:
    await ws.accept()

    api_key = (os.environ.get("OPENAI_API_KEY") or "").strip()
    if not api_key:
        await ws.send_text(json.dumps({"type": "error", "message": "OPENAI_API_KEY is not configured on the server."}))
        await ws.close()
        return

    cancel = asyncio.Event()
    state = "IDLE"
    partial_by_item: dict[str, str] = {}
    pending_voice_turns: list[str] = []
    # Lower = faster local barge-in backup; primary path is OpenAI VAD (mic must be forwarded during TTS).
    interrupt_peak_during_tts = float(os.environ.get("VOICE_INTERRUPT_PEAK_DURING_TTS", "0.05"))
    barge_in_consecutive = max(2, int(os.environ.get("VOICE_BARGE_IN_CONSECUTIVE_FRAMES", "3")))
    tts_barge_hits = 0
    conn_session_id = ""
    conn_voice_opening = ""
    voice_tts_enabled = False
    tts_allow_barge_in = True

    async def send_interrupt_json() -> None:
        await ws.send_text(json.dumps({"type": "interrupt"}))

    mgr = InterruptionManager(cancel, send_interrupt_json)
    oa: OpenAIRealtimeTranscriber | None = None

    try:
        oa = OpenAIRealtimeTranscriber(api_key)
        await oa.connect()
    except Exception as e:
        log.exception("OpenAI STT connect failed")
        try:
            await ws.send_text(json.dumps({"type": "error", "message": str(e)}))
            await ws.close()
        except WebSocketDisconnect:
            pass
        return

    state = "LISTENING"

    async def halt_voice_session(*, notify_client: bool) -> None:
        """Stop TTS pipeline, drop STT buffer, reset partials — voice ended or explicit stop."""
        nonlocal state, pending_voice_turns, tts_allow_barge_in
        partial_by_item.clear()
        pending_voice_turns.clear()
        tts_allow_barge_in = True
        await mgr.interrupt(notify_client=notify_client)
        cancel.clear()
        state = "LISTENING"
        if oa and oa.connected:
            try:
                await oa.clear_input_audio_buffer()
            except Exception as e:
                log.debug("input_audio_buffer.clear: %s", e)
        try:
            await ws.send_text(json.dumps({"type": "tts_done"}))
        except Exception:
            pass

    async def stream_tts_to_ws(text: str) -> None:
        tts_chunk = int(os.environ.get("VOICE_TTS_WS_CHUNK_BYTES", "8192"))
        if tts_chunk < 2048:
            tts_chunk = 2048
        pcm_buf = bytearray()
        async for pcm_chunk in iter_tts_pcm_chunks(text, cancel):
            if cancel.is_set():
                break
            if not pcm_chunk:
                continue
            pcm_buf.extend(pcm_chunk)
            while len(pcm_buf) >= tts_chunk:
                await ws.send_bytes(bytes([TTS_KIND]) + pcm_buf[:tts_chunk])
                del pcm_buf[:tts_chunk]
        if pcm_buf and not cancel.is_set():
            await ws.send_bytes(bytes([TTS_KIND]) + bytes(pcm_buf))

    async def dispatch_lead_events(user_text: str) -> None:
        nonlocal state, tts_barge_hits, conn_session_id, pending_voice_turns, tts_allow_barge_in
        cancel.clear()
        try:
            state = "PROCESSING"
            tts_barge_hits = 0
            sid = (conn_session_id or "").strip()
            if not sid:
                await ws.send_text(json.dumps({"type": "error", "message": "Set session with {\"type\":\"session\",\"sessionId\":\"...\"} first."}))
                return
            lead = get_lead_session(sid)
            events = await lead.process_message(user_text)
            if cancel.is_set():
                return
            for ev in events:
                if cancel.is_set():
                    break
                typ = ev.get("type")
                if typ == "typing":
                    await ws.send_text(json.dumps(ev))
                    continue
                if typ == "session_summary":
                    await ws.send_text(json.dumps(ev))
                    continue
                if typ == "assistant_message":
                    speak = bool(ev.get("speak"))
                    txt = (ev.get("text") or "").strip()
                    await ws.send_text(
                        json.dumps({"type": "assistant_message", "text": ev.get("text") or "", "speak": speak})
                    )
                    if voice_tts_enabled and speak and txt:
                        state = "SPEAKING"
                        tts_barge_hits = 0
                        tts_allow_barge_in = bool(ev.get("allow_barge_in", True))
                        try:
                            await stream_tts_to_ws(txt)
                        except Exception as ex:
                            log.warning("TTS stream failed: %s", ex)
                            try:
                                await ws.send_text(json.dumps({"type": "error", "message": str(ex)}))
                            except Exception:
                                pass
                        finally:
                            tts_allow_barge_in = True
                        state = "PROCESSING"
                        # One tts_done per spoken segment so the client flushes playback before the next line (no overlap).
                        try:
                            await ws.send_text(json.dumps({"type": "tts_done"}))
                        except Exception:
                            pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            try:
                await ws.send_text(json.dumps({"type": "error", "message": str(e)}))
            except Exception:
                pass
        finally:
            tts_barge_hits = 0
            state = "LISTENING"
            mgr.clear_pipeline_ref()
            sid = (conn_session_id or "").strip()
            while sid and pending_voice_turns:
                nxt = (pending_voice_turns.pop(0) or "").strip()
                if not nxt or _likely_brief_noise_transcript(nxt) or _discard_as_transcription_prompt_echo(nxt):
                    continue
                t2 = asyncio.create_task(dispatch_lead_events(nxt))
                mgr.attach_pipeline(t2)
                break

    async def maybe_interrupt_on_user_audio(pcm: bytes) -> None:
        nonlocal state, tts_barge_hits, tts_allow_barge_in
        if state not in ("SPEAKING", "PROCESSING"):
            return
        if state == "PROCESSING":
            # Do not cancel in-flight lead/n8n work on raw audio peaks. While PROCESSING, STT completions
            # are queued and dispatched after the current pipeline finishes.
            return
        if state == "SPEAKING" and not tts_allow_barge_in:
            return
        peak = _pcm16_peak(pcm)
        if peak < interrupt_peak_during_tts:
            tts_barge_hits = 0
            return
        tts_barge_hits += 1
        if tts_barge_hits < barge_in_consecutive:
            return
        tts_barge_hits = 0
        await mgr.interrupt(notify_client=True)
        state = "LISTENING"

    async def handle_oa_event(ev: dict) -> None:
        nonlocal state, tts_barge_hits, pending_voice_turns, tts_allow_barge_in
        typ = ev.get("type")
        if typ == "internal.stt_fatal":
            try:
                await ws.send_text(json.dumps({"type": "error", "message": ev.get("message", "STT connection lost")}))
            except Exception:
                pass
            return

        if typ == "input_audio_buffer.speech_started":
            if state == "SPEAKING":
                if not tts_allow_barge_in:
                    return
                # User started talking over TTS — stop playback and pipeline immediately (don't wait for PCM peaks).
                tts_barge_hits = 0
                await mgr.interrupt(notify_client=True)
                cancel.clear()
                state = "LISTENING"
                return
            # Do not interrupt during PROCESSING — mic is still streaming to STT while n8n runs;
            # VAD/speech_started would cancel dispatch_lead_events and the answer never reaches the client.
            if state == "PROCESSING":
                return
            return

        if typ == "conversation.item.input_audio_transcription.delta":
            item_id = str(ev.get("item_id") or "")
            delta = ev.get("delta") or ""
            if not isinstance(delta, str):
                delta = str(delta)
            acc = partial_by_item.get(item_id, "") + delta
            partial_by_item[item_id] = acc
            if state == "LISTENING":
                try:
                    await ws.send_text(json.dumps({"type": "partial_transcript", "text": acc}))
                except Exception:
                    pass
            elif state == "SPEAKING":
                return
            elif state == "PROCESSING":
                return
            return

        if typ == "conversation.item.input_audio_transcription.completed":
            item_id = str(ev.get("item_id") or "")
            partial_by_item.pop(item_id, None)
            transcript = (ev.get("transcript") or "").strip()
            if not transcript:
                return
            if _contains_non_latin_script(transcript):
                log.debug("dropped STT transcript (non-latin script): %s", transcript[:120])
                if state == "LISTENING":
                    try:
                        await ws.send_text(
                            json.dumps(
                                {
                                    "type": "assistant_message",
                                    "text": "Sorry, I did not catch that clearly. Please repeat in English.",
                                    "speak": True,
                                }
                            )
                        )
                    except Exception:
                        pass
                return
            if _discard_as_transcription_prompt_echo(transcript):
                log.debug("dropped STT transcript (prompt echo or empty): %s", transcript[:120])
                return
            if _likely_brief_noise_transcript(transcript):
                log.debug("dropped STT transcript (brief noise): %s", transcript[:80])
                return
            if state == "PROCESSING":
                # n8n / lead lock still held — do not cancel. Queue so the next dispatch can run
                # (e.g. user says "Seattle" while the webhook is in flight).
                try:
                    await ws.send_text(json.dumps({"type": "final_transcript", "text": transcript}))
                except Exception:
                    return
                pending_voice_turns.append(transcript)
                return
            if state == "SPEAKING":
                if not tts_allow_barge_in:
                    # Filler TTS (no mic to STT) — ignore stray completions (echo) so we don't spin a bogus n8n turn.
                    return
                await mgr.interrupt(notify_client=True)
                cancel.clear()
                state = "LISTENING"
            elif state != "LISTENING":
                return
            if mgr.is_busy():
                await mgr.interrupt(notify_client=True)
                cancel.clear()
            state = "LISTENING"
            try:
                await ws.send_text(json.dumps({"type": "final_transcript", "text": transcript}))
            except Exception:
                return
            t = asyncio.create_task(dispatch_lead_events(transcript))
            mgr.attach_pipeline(t)
            return

        if typ == "error":
            err = ev.get("error") or ev
            msg = err.get("message") if isinstance(err, dict) else str(err)
            try:
                await ws.send_text(json.dumps({"type": "error", "message": msg or "OpenAI error"}))
            except Exception:
                pass

    async def client_loop() -> None:
        nonlocal state, conn_session_id, conn_voice_opening, voice_tts_enabled
        while True:
            msg = await ws.receive()
            if msg.get("type") == "websocket.disconnect":
                return
            if msg.get("text"):
                try:
                    obj = json.loads(msg["text"])
                except ValueError:
                    continue
                ot = obj.get("type")
                if ot == "stop_audio":
                    await halt_voice_session(notify_client=True)
                    continue
                if ot == "session":
                    conn_session_id = (obj.get("sessionId") or "").strip()
                    _vog = obj.get("voiceOpeningGreeting")
                    conn_voice_opening = ("" if _vog is None else str(_vog)).strip()
                    crm = obj.get("crmContact")
                    sid = conn_session_id or "default"
                    if bool(obj.get("clearCrm")):
                        replace_lead_session(sid)
                    elif isinstance(crm, dict) and (
                        crm.get("contactId") or crm.get("phone") or crm.get("firstName") or crm.get("contactName")
                    ):
                        apply_crm_to_session(sid, crm)
                    lead = get_lead_session(sid)
                    if "n8nChatKind" in obj:
                        k = (obj.get("n8nChatKind") or "").strip().lower()
                        lead.set_n8n_chat_kind("kb" if k == "kb" else "default")
                    elif (os.environ.get("CHAT_LEAD_DEFAULT_N8N_CHAT_KIND") or "").strip().lower() != "kb":
                        # Main dashboard: session updates usually omit the field for portfolio mode — treat as default.
                        lead.set_n8n_chat_kind("default")
                    continue
                if ot == "voice_output":
                    was_enabled = voice_tts_enabled
                    voice_tts_enabled = bool(obj.get("enabled"))
                    if not voice_tts_enabled and was_enabled:
                        await halt_voice_session(notify_client=True)
                        continue
                    if voice_tts_enabled and not was_enabled:

                        async def opening_greeting() -> None:
                            nonlocal state
                            greet = (conn_voice_opening or os.environ.get("VOICE_OPENING_GREETING") or "Hi — how can I assist you?").strip()
                            if not greet:
                                greet = "Hi — how can I assist you?"
                            try:
                                await ws.send_text(
                                    json.dumps(
                                        {
                                            "type": "assistant_message",
                                            "text": greet,
                                            "speak": True,
                                            "showInChat": False,
                                        }
                                    )
                                )
                                await stream_tts_to_ws(greet)
                            except asyncio.CancelledError:
                                raise
                            except Exception as ex:
                                log.warning("voice opening greeting: %s", ex)
                            finally:
                                try:
                                    await ws.send_text(json.dumps({"type": "tts_done"}))
                                except Exception:
                                    pass
                                if oa and oa.connected:
                                    try:
                                        await oa.clear_input_audio_buffer()
                                    except Exception:
                                        pass
                                state = "LISTENING"
                                mgr.clear_pipeline_ref()

                        if not mgr.is_busy():
                            # SPEAKING while greeting TTS streams so speech_started / peak barge-in can stop it.
                            state = "SPEAKING"
                            gt = asyncio.create_task(opening_greeting())
                            mgr.attach_pipeline(gt)
                    continue
                if ot == "chat":
                    text = (obj.get("text") or "").strip()
                    sid = (obj.get("sessionId") or conn_session_id or "").strip()
                    if sid:
                        conn_session_id = sid
                    if not text:
                        continue
                    # Typed messages should not be dropped while TTS/n8n is still running (e.g. follow-up "Miami?").
                    if mgr.is_busy():
                        await halt_voice_session(notify_client=True)
                    t = asyncio.create_task(dispatch_lead_events(text))
                    mgr.attach_pipeline(t)
                    continue
                continue
            b = msg.get("bytes")
            if not b:
                continue
            if b[0] != MIC_KIND:
                continue
            payload = b[1:]
            if not payload:
                continue
            await maybe_interrupt_on_user_audio(payload)
            # During normal TTS, stream mic so VAD can barge-in. During non-interruptible filler TTS, skip
            # append so speaker echo does not trigger speech_started / bogus transcripts.
            if oa and oa.connected and not (state == "SPEAKING" and not tts_allow_barge_in):
                try:
                    await oa.send_pcm24_append(payload)
                except Exception as e:
                    log.warning("append to OpenAI failed: %s", e)

    async def oa_loop() -> None:
        assert oa is not None
        while True:
            ev = await oa.recv_event()
            if ev.get("type") == "internal.stt_shutdown":
                break
            await handle_oa_event(ev)

    client_task = asyncio.create_task(client_loop())
    oa_task = asyncio.create_task(oa_loop())
    try:
        done, pending = await asyncio.wait(
            {client_task, oa_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for t in pending:
            t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        for t in done:
            if not t.cancelled() and t.exception():
                log.debug("session ws task ended: %s", t.exception())
    except WebSocketDisconnect:
        pass
    finally:
        await mgr.interrupt(notify_client=False)
        if oa:
            await oa.aclose()


# Backwards compatibility
async def run_voice_websocket(ws: WebSocket, response_generator=None) -> None:  # noqa: ARG001
    await run_session_websocket(ws)
