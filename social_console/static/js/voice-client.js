/**
 * Voice UI: WebSocket mic → server → OpenAI Realtime (STT) + OpenAI TTS stream playback.
 * Mic is captured as PCM via Web Audio (ScriptProcessor); OpenAI Realtime transcription expects 24 kHz PCM.
 * Optional typed-reply speech via POST /api/voice-speak (OpenAI TTS WAV).
 */
(function () {
  'use strict';

  const MIC_KIND = 0x01;
  const TTS_KIND = 0x02;
  /** OpenAI Realtime transcription input (mono s16le LE). */
  const TARGET_SR = 24000;

  let voiceWs = null;
  let audioCtx = null;
  let micStream = null;
  let micNode = null;
  let micMonitor = null;
  /** Streaming TTS: carry 0–1 byte so int16 frames never straddle WebSocket chunks (prevents crackle). */
  let ttsPcmTail = null;
  /** Next scheduled start time (audioCtx.currentTime); 0 = not in a stream yet. */
  let ttsNextPlayTime = 0;
  /** Coalesce small WS frames into larger play blocks (fewer BufferSources, less jitter underrun). */
  let ttsMergeParts = [];
  let ttsMergeByteLen = 0;
  let ttsFlushTimer = null;
  /** Server sent end of this TTS utterance — flush remainder even if below min size. */
  let ttsEndPending = false;
  const TTS_FLUSH_MS = 32;
  /** ~60 ms @ 24 kHz mono s16le before we play (smooths bursty arrivals). */
  const TTS_MIN_MERGE_BYTES = 2880;
  /** Hard cap so one utterance cannot grow RAM without bound (~340 ms). */
  const TTS_MAX_MERGE_BYTES = 16384;
  let sourceQueue = [];
  let activeSources = [];
  let voiceEnabled = false;
  let partialVoice = '';
  let voiceLogBuffer = [];
  let voiceLogFlushTimer = null;
  let voiceAudioCbCount = 0;
  let voiceLastMaxSampleLogTs = 0;

  let _sessionId = '';
  /** Social console uses company KB workflow — must match server ``CHAT_LEAD_DEFAULT_N8N_CHAT_KIND=kb``. */
  let _n8nChatKind = 'kb';
  /** Optional fields merged into `{ type: 'session', sessionId }` (e.g. voiceOpeningGreeting, crmContact). */
  let _sessionExtra = null;
  let _voiceWsUrl = '';
  let _clientLogUrl = '/api/client-logs';
  let _addMsg = null;
  /** Server streams TTS over WS when mic is on (voice_output enabled). */
  let voiceTtsFromServer = false;
  let _handleWsMessage = null;
  let _sessionWsConnectPromise = null;
  let _micBtnRef = null;
  let _callBarEl = null;
  let _endCallBound = false;

  function voiceLog(event, detail) {
    try {
      voiceLogBuffer.push({
        ts: Date.now(),
        level: 'info',
        event: String(event || 'event'),
        detail: detail && typeof detail === 'object' ? detail : { message: String(detail || '') },
      });
      if (voiceLogBuffer.length > 200) voiceLogBuffer.splice(0, voiceLogBuffer.length - 200);
    } catch (e) {}
    if (voiceLogFlushTimer) return;
    voiceLogFlushTimer = setTimeout(flushVoiceLogsToServer, 250);
  }

  function flushVoiceLogsToServer() {
    voiceLogFlushTimer = null;
    if (!voiceLogBuffer.length) return;
    const batch = voiceLogBuffer.splice(0, voiceLogBuffer.length);
    const body = JSON.stringify({
      sessionId: _sessionId,
      href: String(location.href || ''),
      userAgent: String(navigator.userAgent || ''),
      events: batch,
    });
    try {
      if (navigator.sendBeacon) {
        const blob = new Blob([body], { type: 'application/json' });
        navigator.sendBeacon(_clientLogUrl, blob);
        return;
      }
    } catch (e) {}
    fetch(_clientLogUrl, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Accept: 'application/json' },
      body: body,
      keepalive: true,
    }).catch(function () {});
  }

  function cancelTtsFlushTimer() {
    if (ttsFlushTimer) {
      clearTimeout(ttsFlushTimer);
      ttsFlushTimer = null;
    }
  }

  function resetTtsStreamState() {
    ttsPcmTail = null;
    ttsNextPlayTime = 0;
    ttsMergeParts = [];
    ttsMergeByteLen = 0;
    ttsEndPending = false;
    cancelTtsFlushTimer();
  }

  function stopAllPlayback() {
    sourceQueue = [];
    activeSources.forEach(function (s) {
      try {
        s.stop();
      } catch (e) {}
    });
    activeSources = [];
    resetTtsStreamState();
  }

  async function ensureAudioCtx() {
    const Ctx = window.AudioContext || window.webkitAudioContext;
    if (!Ctx) throw new Error('Web Audio API not available in this browser.');
    if (!audioCtx) audioCtx = new Ctx();
    voiceLog('audioctx_state', { state: audioCtx.state, sampleRate: audioCtx.sampleRate });
    if (audioCtx.state === 'suspended') await audioCtx.resume();
    voiceLog('audioctx_state_after_resume', { state: audioCtx.state, sampleRate: audioCtx.sampleRate });
    return audioCtx;
  }

  function floatTo16BitPCM(float32) {
    const out = new Int16Array(float32.length);
    for (let i = 0; i < float32.length; i++) {
      let s = Math.max(-1, Math.min(1, float32[i]));
      out[i] = s < 0 ? s * 0x8000 : s * 0x7fff;
    }
    return out;
  }

  function resampleToTargetRate(float32, inRate) {
    if (inRate === TARGET_SR) return float32;
    const ratio = inRate / TARGET_SR;
    const newLen = Math.round(float32.length / ratio);
    const out = new Float32Array(newLen);
    for (let i = 0; i < newLen; i++) {
      const pos = i * ratio;
      const idx = Math.floor(pos);
      const frac = pos - idx;
      const a = float32[idx] || 0;
      const b = float32[idx + 1] || a;
      out[i] = a + (b - a) * frac;
    }
    return out;
  }

  function attachSessionWsHandlers(ws) {
    ws.onmessage = function (ev) {
      if (typeof ev.data === 'string') {
        let msg;
        try {
          msg = JSON.parse(ev.data);
        } catch (e) {
          return;
        }
        if (msg.type === 'interrupt') {
          voiceLog('ws_msg_interrupt', {});
          stopAllPlayback();
          return;
        }
        if (msg.type === 'typing' || msg.type === 'session_summary') {
          if (_handleWsMessage) {
            try {
              _handleWsMessage(msg);
            } catch (e) {}
          }
          return;
        }
        if (msg.type === 'assistant_message') {
          if (msg.speak) {
            stopAllPlayback();
          }
          resetTtsStreamState();
          if (_handleWsMessage) {
            try {
              _handleWsMessage(msg);
            } catch (e) {}
            return;
          }
          const at = String(msg.text || '').trim();
          const speak = !!msg.speak;
          const showChat = msg.showInChat !== false;
          if (at && _addMsg && showChat) _addMsg(at, 'bot');
          if (speak && voiceEnabled && !voiceTtsFromServer) speakAgentText(at);
          return;
        }
        if (msg.type === 'tts_done') {
          voiceLog('ws_msg_tts_done', {});
          ttsEndPending = true;
          cancelTtsFlushTimer();
          ttsMergeTimerTick();
          return;
        }
        if (msg.type === 'partial_transcript') {
          partialVoice = msg.text || '';
          voiceLog('ws_msg_partial_transcript', { len: (partialVoice || '').length });
          return;
        }
        if (msg.type === 'final_transcript') {
          const t = (msg.text || '').trim();
          voiceLog('ws_msg_final_transcript', { len: t.length });
          if (t && _addMsg) _addMsg(t, 'user');
          partialVoice = '';
          return;
        }
        if (msg.type === 'error') {
          voiceLog('ws_msg_error', { message: msg.message || '' });
          if (_handleWsMessage) {
            try {
              _handleWsMessage(msg);
            } catch (e) {}
          } else if (_addMsg) {
            _addMsg('Voice error: ' + (msg.message || 'unknown'), 'bot');
          }
          return;
        }
        return;
      }

      const u8 = new Uint8Array(ev.data);
      if (!u8.length) return;
      const kind = u8[0];
      if (kind !== TTS_KIND) return;
      const pcm = u8.slice(1);
      voiceLog('ws_msg_audio_chunk', { bytes: pcm.byteLength });
      feedStreamingTtsPcm(pcm);
    };
  }

  function buildSessionPayload() {
    const base = { type: 'session', sessionId: String(_sessionId || '') };
    if (_n8nChatKind === 'kb') {
      base.n8nChatKind = 'kb';
    }
    if (_sessionExtra && typeof _sessionExtra === 'object') {
      Object.keys(_sessionExtra).forEach(function (k) {
        if (k === 'type' || k === 'sessionId') return;
        base[k] = _sessionExtra[k];
      });
    }
    return base;
  }

  function connectSessionWebSocket() {
    if (voiceWs && voiceWs.readyState === 1) {
      try {
        if (_sessionId) voiceWs.send(JSON.stringify(buildSessionPayload()));
      } catch (e) {}
      return Promise.resolve();
    }
    if (_sessionWsConnectPromise) return _sessionWsConnectPromise;
    _sessionWsConnectPromise = new Promise(function (resolve, reject) {
      let opened = false;
      try {
        voiceWs = new WebSocket(_voiceWsUrl);
        voiceWs.binaryType = 'arraybuffer';
        voiceLog('ws_constructed', { url: _voiceWsUrl });
      } catch (e) {
        _sessionWsConnectPromise = null;
        reject(e);
        return;
      }
      const ws = voiceWs;
      ws.onerror = function () {
        voiceLog('ws_error', { readyState: ws.readyState });
      };
      ws.onclose = function (ev) {
        voiceLog('ws_close', { code: ev && ev.code, reason: ev && ev.reason });
        if (!opened) {
          _sessionWsConnectPromise = null;
          reject(
            new Error(
              'WebSocket closed before open (code ' + (ev && ev.code != null ? ev.code : '?') + ').',
            ),
          );
        }
        voiceWs = null;
        _sessionWsConnectPromise = null;
      };
      ws.onopen = function () {
        opened = true;
        voiceLog('ws_open', { readyState: ws.readyState });
        try {
          if (_sessionId) ws.send(JSON.stringify(buildSessionPayload()));
        } catch (e) {}
        attachSessionWsHandlers(ws);
        _sessionWsConnectPromise = null;
        resolve();
      };
    });
    return _sessionWsConnectPromise;
  }

  function forceReconnectSessionWebSocket() {
    try {
      if (voiceWs) {
        voiceWs.close();
        voiceWs = null;
      }
    } catch (e) {}
    _sessionWsConnectPromise = null;
    return connectSessionWebSocket();
  }

  function sendMicPcm(int16Pcm) {
    if (!voiceWs || voiceWs.readyState !== 1) return;
    const payload = new Uint8Array(int16Pcm.buffer);
    const out = new Uint8Array(1 + payload.byteLength);
    out[0] = MIC_KIND;
    out.set(payload, 1);
    voiceWs.send(out);
  }

  /**
   * Append one raw s16le mono chunk from the wire. Chunks are not guaranteed to be sample-aligned
   * or evenly spaced in time; we align to 16-bit frames and schedule strictly back-to-back on
   * the AudioContext clock to avoid overlap/gaps clicks ("pccchu" distortion).
   */
  function feedStreamingTtsPcm(chunkU8) {
    if (!audioCtx || !chunkU8 || !chunkU8.byteLength) return;
    var buf = chunkU8;
    if (ttsPcmTail && ttsPcmTail.byteLength) {
      var merged = new Uint8Array(ttsPcmTail.byteLength + buf.byteLength);
      merged.set(ttsPcmTail, 0);
      merged.set(buf, ttsPcmTail.byteLength);
      buf = merged;
      ttsPcmTail = null;
    }
    var evenLen = buf.byteLength - (buf.byteLength % 2);
    if (evenLen < buf.byteLength) {
      ttsPcmTail = buf.slice(evenLen);
    }
    if (evenLen === 0) return;
    var aligned =
      buf.byteOffset === 0 && evenLen === buf.byteLength ? buf.subarray(0, evenLen) : buf.slice(0, evenLen);
    appendTtsMerge(aligned);
  }

  function appendTtsMerge(alignedU8) {
    if (!alignedU8.byteLength) return;
    ttsMergeParts.push(alignedU8);
    ttsMergeByteLen += alignedU8.byteLength;
    if (ttsMergeByteLen >= TTS_MAX_MERGE_BYTES) {
      flushTtsMergeCoalesced();
    } else if (!ttsEndPending && ttsMergeByteLen >= TTS_MIN_MERGE_BYTES) {
      cancelTtsFlushTimer();
      flushTtsMergeCoalesced();
    } else {
      armTtsFlushTimer();
    }
  }

  function armTtsFlushTimer() {
    if (ttsFlushTimer || !ttsMergeByteLen) return;
    ttsFlushTimer = setTimeout(function () {
      ttsFlushTimer = null;
      ttsMergeTimerTick();
    }, TTS_FLUSH_MS);
  }

  function ttsMergeTimerTick() {
    if (!ttsMergeByteLen) {
      ttsEndPending = false;
      return;
    }
    if (!ttsEndPending && ttsMergeByteLen < TTS_MIN_MERGE_BYTES) {
      armTtsFlushTimer();
      return;
    }
    flushTtsMergeCoalesced();
  }

  function flushTtsMergeCoalesced() {
    cancelTtsFlushTimer();
    if (!ttsMergeByteLen) {
      ttsEndPending = false;
      return;
    }
    var merged = new Uint8Array(ttsMergeByteLen);
    var off = 0;
    for (var i = 0; i < ttsMergeParts.length; i++) {
      var p = ttsMergeParts[i];
      merged.set(p, off);
      off += p.byteLength;
    }
    ttsMergeParts = [];
    ttsMergeByteLen = 0;
    ttsEndPending = false;
    schedulePcmSequenced(merged, TARGET_SR);
  }

  function schedulePcmSequenced(int16U8, sampleRate) {
    if (!audioCtx) return;
    var n = int16U8.byteLength >> 1;
    if (n <= 0) return;
    var pcm16 = new Int16Array(int16U8.buffer, int16U8.byteOffset, n);
    var abuf = audioCtx.createBuffer(1, n, sampleRate);
    var ch = abuf.getChannelData(0);
    for (var i = 0; i < n; i++) ch[i] = pcm16[i] / 32768;

    var src = audioCtx.createBufferSource();
    src.buffer = abuf;
    src.connect(audioCtx.destination);
    src.onended = function () {
      activeSources = activeSources.filter(function (x) {
        return x !== src;
      });
    };
    activeSources.push(src);

    var now = audioCtx.currentTime;
    var leadFirst = 0.12;
    var t0 = ttsNextPlayTime > 0 ? ttsNextPlayTime : now + leadFirst;
    if (t0 < now + 0.003) {
      t0 = now + 0.003;
    }
    ttsNextPlayTime = t0 + abuf.duration;
    src.start(t0);
  }

  function assertMicEnvironment() {
    if (typeof window.isSecureContext === 'boolean' && !window.isSecureContext) {
      const host = location.hostname || '';
      const hint =
        host === '127.0.0.1'
          ? 'Try http://localhost:' + location.port + ' instead of 127.0.0.1.'
          : 'Serve the site over HTTPS, or use http://localhost (not a LAN IP / not 127.0.0.1).';
      throw new Error('Microphone needs a secure browser context. ' + hint);
    }
    if (!navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
      throw new Error('Microphone API not available in this browser.');
    }
  }

  async function startVoice() {
    voiceAudioCbCount = 0;
    voiceLastMaxSampleLogTs = 0;
    voiceLog('voice_start_attempt', {
      href: String(location.href || ''),
      host: String(location.hostname || ''),
      secureContext: !!window.isSecureContext,
      protocol: String(location.protocol || ''),
    });

    assertMicEnvironment();

    await ensureAudioCtx();

    try {
      micStream = await navigator.mediaDevices.getUserMedia({
        audio: {
          echoCancellation: true,
          noiseSuppression: true,
          autoGainControl: true,
        },
      });
      const tracks = (micStream.getAudioTracks() || []).map(function (t) {
        return { label: t.label, enabled: t.enabled, muted: t.muted, readyState: t.readyState };
      });
      voiceLog('mic_granted', { tracks: tracks });
    } catch (e) {
      const name = e && e.name ? String(e.name) : 'Error';
      const msg = e && e.message ? String(e.message) : String(e);
      voiceLog('mic_denied', { name: name, message: msg });
      throw new Error('Microphone permission / capture failed (' + name + '): ' + msg);
    }

    await connectSessionWebSocket();
    voiceTtsFromServer = true;
    try {
      if (voiceWs && voiceWs.readyState === 1) {
        if (_sessionId) voiceWs.send(JSON.stringify(buildSessionPayload()));
        voiceWs.send(JSON.stringify({ type: 'voice_output', enabled: true }));
      }
    } catch (e) {}

    const src = audioCtx.createMediaStreamSource(micStream);
    micNode = audioCtx.createScriptProcessor(4096, 1, 1);
    micNode.onaudioprocess = function (e) {
      voiceAudioCbCount += 1;
      if (!voiceEnabled) return;
      const input = e.inputBuffer.getChannelData(0);
      let maxAbs = 0;
      for (let i = 0; i < input.length; i++) {
        const v = Math.abs(input[i]);
        if (v > maxAbs) maxAbs = v;
      }
      const now = Date.now();
      if (now - voiceLastMaxSampleLogTs > 1000) {
        voiceLastMaxSampleLogTs = now;
        voiceLog('mic_audio_tick', {
          cb: voiceAudioCbCount,
          inSamples: input.length,
          inRate: audioCtx.sampleRate,
          maxAbs: maxAbs,
          wsReady: voiceWs ? voiceWs.readyState : -1,
        });
      }
      const resampled = resampleToTargetRate(input, audioCtx.sampleRate);
      const pcm16 = floatTo16BitPCM(resampled);
      sendMicPcm(pcm16);
    };
    src.connect(micNode);
    micMonitor = audioCtx.createGain();
    micMonitor.gain.value = 0.0;
    micNode.connect(micMonitor);
    micMonitor.connect(audioCtx.destination);
    voiceLog('mic_graph_wired', { bufferSize: 4096 });
    updateCallChrome(true);
  }

  function updateCallChrome(active) {
    if (_micBtnRef) {
      _micBtnRef.classList.toggle('is-call-active', !!active);
      _micBtnRef.style.opacity = active ? '1' : '0.6';
      _micBtnRef.style.background = active ? 'rgba(255,255,255,0.12)' : '';
      _micBtnRef.setAttribute('aria-label', active ? 'End voice call' : 'Start voice call');
      _micBtnRef.title = active ? 'End call' : 'Voice call';
    }
    if (_callBarEl) {
      _callBarEl.classList.toggle('hidden', !active);
      _callBarEl.setAttribute('aria-hidden', active ? 'false' : 'true');
    }
  }

  function stopVoice() {
    voiceEnabled = false;
    voiceTtsFromServer = false;
    updateCallChrome(false);
    voiceLog('voice_stop', { audioCallbacks: voiceAudioCbCount });
    flushVoiceLogsToServer();
    stopAllPlayback();
    try {
      if (voiceWs && voiceWs.readyState === 1) {
        // stop_audio first so the server cancels TTS/STT before voice_output disables streaming.
        voiceWs.send(JSON.stringify({ type: 'stop_audio' }));
        voiceWs.send(JSON.stringify({ type: 'voice_output', enabled: false }));
      }
    } catch (e) {}
    try {
      if (micNode) micNode.disconnect();
    } catch (e) {}
    micNode = null;
    try {
      if (micMonitor) micMonitor.disconnect();
    } catch (e) {}
    micMonitor = null;
    try {
      if (micStream) micStream.getTracks().forEach(function (t) { t.stop(); });
    } catch (e) {}
    micStream = null;
  }

  /**
   * Speak assistant text via server OpenAI TTS (WAV). Truncates very long strings.
   */
  async function sendChatMessage(text, sessionId) {
    const t = String(text || '').trim();
    if (!t) return;
    await connectSessionWebSocket();
    if (!voiceWs || voiceWs.readyState !== 1) {
      throw new Error('WebSocket not connected');
    }
    voiceWs.send(
      JSON.stringify({
        type: 'chat',
        text: t,
        sessionId: String(sessionId || _sessionId || ''),
      }),
    );
  }

  async function speakAgentText(text) {
    const t = String(text || '').trim();
    if (!t) return;
    const clipped = t.length > 6000 ? t.slice(0, 6000) : t;
    try {
      await ensureAudioCtx();
      stopAllPlayback();
      const res = await fetch('/api/voice-speak', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Accept: 'audio/wav' },
        body: JSON.stringify({ text: clipped }),
      });
      if (!res.ok) return;
      const arr = await res.arrayBuffer();
      const decoded = await audioCtx.decodeAudioData(arr.slice(0));
      const bufSrc = audioCtx.createBufferSource();
      bufSrc.buffer = decoded;
      bufSrc.connect(audioCtx.destination);
      bufSrc.onended = function () {
        activeSources = activeSources.filter(function (x) {
          return x !== bufSrc;
        });
      };
      activeSources.push(bufSrc);
      bufSrc.start();
    } catch (e) {
      console.warn('speakAgentText:', e);
    }
  }

  window.ReVoiceClient = {
    init: function (opts) {
      opts = opts || {};
      _sessionId = String(opts.sessionId || '');
      _n8nChatKind = String(opts.n8nChatKind || 'kb').toLowerCase() === 'kb' ? 'kb' : '';
      _addMsg = typeof opts.addMsg === 'function' ? opts.addMsg : null;
      _handleWsMessage = typeof opts.handleWsMessage === 'function' ? opts.handleWsMessage : null;
      _clientLogUrl = String(opts.clientLogUrl || '/api/client-logs');
      _voiceWsUrl =
        opts.voiceWsUrl ||
        (location.protocol === 'https:' ? 'wss://' : 'ws://') + location.host + '/ws/session';

      connectSessionWebSocket().catch(function (e) {
        const m = e && e.message ? String(e.message) : String(e);
        if (_addMsg) _addMsg('Chat connection failed: ' + m, 'bot');
      });

      const micBtn = opts.micBtn;
      if (!micBtn) return;

      _micBtnRef = micBtn;
      _callBarEl =
        opts.voiceCallBar ||
        (typeof document !== 'undefined' ? document.getElementById('re-voice-call-bar') : null);
      const endBtn =
        opts.voiceEndBtn ||
        (typeof document !== 'undefined' ? document.getElementById('re-voice-end-btn') : null);

      updateCallChrome(false);

      if (endBtn && !_endCallBound) {
        _endCallBound = true;
        endBtn.addEventListener('click', function () {
          voiceEnabled = false;
          stopVoice();
          if (_addMsg) _addMsg('Voice call ended.', 'bot');
        });
      }

      micBtn.addEventListener('click', async function () {
        voiceEnabled = !voiceEnabled;
        if (voiceEnabled) {
          try {
            await startVoice();
          } catch (e) {
            voiceEnabled = false;
            const detail = e && e.message ? String(e.message) : String(e);
            if (_addMsg) _addMsg('Voice call failed: ' + detail, 'bot');
            stopVoice();
          }
        } else {
          stopVoice();
          if (_addMsg) _addMsg('Voice call ended.', 'bot');
        }
      });

      window.addEventListener('pagehide', function () {
        flushVoiceLogsToServer();
      });
    },

    speakAgentText: speakAgentText,
    stopPlayback: stopAllPlayback,
    sendChatMessage: sendChatMessage,
    connectSessionWebSocket: connectSessionWebSocket,
    isVoiceTtsFromServer: function () {
      return voiceTtsFromServer;
    },
    /** True only while the mic call is active (not after End / phone toggle off). */
    isVoiceCallActive: function () {
      return !!voiceEnabled;
    },
    endVoiceCall: function () {
      voiceEnabled = false;
      stopVoice();
      if (_addMsg) _addMsg('Voice call ended.', 'bot');
    },

    /** Merge keys into the next WebSocket `session` message (voiceOpeningGreeting, crmContact, …). */
    setCrmSessionExtras: function (extra) {
      _sessionExtra = extra && typeof extra === 'object' ? extra : null;
    },

    clearCrmSessionExtras: function () {
      _sessionExtra = null;
      try {
        if (voiceWs && voiceWs.readyState === 1 && _sessionId) {
          const p = buildSessionPayload();
          p.clearCrm = true;
          p.voiceOpeningGreeting = '';
          voiceWs.send(JSON.stringify(p));
        }
      } catch (e) {}
    },

    /** Re-send `session` on an open socket (e.g. after selecting a CRM lead). */
    pushSessionUpdate: function () {
      try {
        if (voiceWs && voiceWs.readyState === 1 && _sessionId) {
          voiceWs.send(JSON.stringify(buildSessionPayload()));
        }
      } catch (e) {}
    },

    setSessionId: function (sid) {
      _sessionId = String(sid || '');
    },

    setN8nChatKind: function (kind) {
      _n8nChatKind = String(kind || '').toLowerCase() === 'kb' ? 'kb' : '';
    },

    forceReconnectSessionWebSocket: forceReconnectSessionWebSocket,
  };
})();
