"""
Server-side lead capture + n8n chat (same behaviour as the former index.html flow).
One instance per browser sessionId.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass, field

import httpx

log = logging.getLogger("chat-session")


def _default_n8n_chat_kind_for_session() -> str:
    """Set ``CHAT_LEAD_DEFAULT_N8N_CHAT_KIND=kb`` (e.g. Social Lead Console) for company KB prompts + webhook routing."""
    v = (os.environ.get("CHAT_LEAD_DEFAULT_N8N_CHAT_KIND") or "").strip().lower()
    return "kb" if v == "kb" else "default"


_PROPERTY_TERMS = re.compile(
    r"\b(look(?:ing)?\s+for|search(?:ing)?|find(?:ing)?|show\s+me|listings?|properties|"
    r"portfolio|mls|house|home|condo|townhouse|apartment|duplex|lot|acre|"
    r"buy(?:ing)?|purchase|sell(?:ing)?|rent(?:ing)?|lease|invest(or|ment)?|"
    r"under\s+\$|\$[\d,]+|bed(?:room)?s?|bath(?:room)?s?|sq\.?\s*ft|square\s+feet)\b",
    re.I,
)
_PLACE_IN = re.compile(r"\bin\s+[A-Z][\w\s'-]{2,60}\b")


def _is_greeting_like(text: str) -> bool:
    """Short hellos / thanks without a concrete property request."""
    t = (text or "").strip()
    if not t or len(t) > 96:
        return False
    if _PROPERTY_TERMS.search(t):
        return False
    low = t.lower().rstrip("!.? ")
    one_liners = {
        "hi",
        "hello",
        "hey",
        "yo",
        "sup",
        "hiya",
        "howdy",
        "good morning",
        "good afternoon",
        "good evening",
        "morning",
        "evening",
        "afternoon",
        "thanks",
        "thank you",
        "thankyou",
        "hello there",
        "hey there",
        "hi there",
        "good day",
        "greetings",
        "cheers",
    }
    if low in one_liners:
        return True
    if re.match(r"^(hi|hello|hey|good\s+(morning|afternoon|evening))\b", low) and len(t) <= 48:
        return True
    return False


def _looks_like_property_intent(text: str) -> bool:
    t = text or ""
    if _PROPERTY_TERMS.search(t):
        return True
    if _PLACE_IN.search(t):
        return True
    return False


def _asks_about_assistant(text: str) -> bool:
    low = (text or "").lower()
    return any(
        p in low
        for p in (
            "your name",
            "who are you",
            "what are you",
            "what's your name",
            "whats your name",
            "what is your name",
            "who is this",
            "who am i speaking",
            "who do i speak",
        )
    )


_NAME_STRIP_PATTERNS = (
    r"^my\s+name\s+is\s+",
    r"^my\s+name'?s\s+",
    r"^the\s+name\s+is\s+",
    r"^you\s+can\s+call\s+me\s+",
    r"^people\s+call\s+me\s+",
    r"^i\s+am\s+",
    r"^i'?m\s+",
    r"^im\s+",
    r"^it'?s\s+",
    r"^its\s+",
    r"^this\s+is\s+",
    r"^call\s+me\s+",
    r"^name\s+is\s+",
    r"^name'?s\s+",
)


def _normalize_user_name(text: str) -> str:
    t = (text or "").strip()
    if not t:
        return t
    for _ in range(8):
        matched = False
        for pat in _NAME_STRIP_PATTERNS:
            m = re.match(pat, t, flags=re.I)
            if m:
                t = t[m.end() :].strip()
                matched = True
                break
        if not matched:
            break
    parts = t.split()
    if not parts:
        return t
    return " ".join(parts[:4])


_PHONE_INTRO_PREFIXES = sorted(
    (
        "my phone number is ",
        "my phone number's ",
        "my telephone number is ",
        "my cell number is ",
        "my mobile number is ",
        "my phone is ",
        "my cell is ",
        "my mobile is ",
        "the number is ",
        "the phone number is ",
        "it's ",
        "its ",
        "number is ",
        "phone is ",
        "call me at ",
        "reach me at ",
        "text me at ",
        "you can reach me at ",
    ),
    key=len,
    reverse=True,
)


def _digits_only_us_phone(s: str) -> str:
    d = re.sub(r"\D", "", s or "")
    if len(d) >= 11 and d.startswith("1"):
        d = d[1:]
    if len(d) > 10:
        d = d[-10:]
    return d


def _normalize_user_phone(text: str) -> str:
    """Pull a US-style 10-digit number out of a full sentence; avoid storing raw prose."""
    raw = (text or "").strip()
    if not raw:
        return raw
    low = raw.lower()
    body = raw
    for p in _PHONE_INTRO_PREFIXES:
        if low.startswith(p):
            body = raw[len(p) :].strip()
            break
    d = _digits_only_us_phone(body)
    if len(d) == 10:
        return f"{d[:3]}-{d[3:6]}-{d[6:]}"
    d2 = _digits_only_us_phone(raw)
    if len(d2) == 10:
        return f"{d2[:3]}-{d2[3:6]}-{d2[6:]}"
    if 7 <= len(d2) <= 9:
        return d2
    return d if d else d2


def _last_bot_asked_for_location(last_bot: str) -> bool:
    low = (last_bot or "").lower()
    return any(
        n in low
        for n in (
            "city or neighborhood",
            "specify a city",
            "which city",
            "what city",
            "where are you looking",
            "which neighborhood",
            "what neighborhood",
            "where would you",
            "what area",
            "which area",
            "neighborhood to find",
        )
    )


def _looks_like_short_location_reply(user_text: str) -> bool:
    t = (user_text or "").strip().rstrip(".,!?")
    if not t or len(t) > 48:
        return False
    if len(t.split()) > 3:
        return False
    if _looks_like_property_intent(t):
        return False
    if _is_greeting_like(t):
        return False
    if not re.match(r"^[A-Za-z][A-Za-z'\-\s]{1,45}$", t):
        return False
    low = t.lower()
    first = low.split()[0]
    non_cities = {
        "yes",
        "no",
        "ok",
        "okay",
        "sure",
        "thanks",
        "thank",
        "why",
        "here",
        "there",
        "please",
        "help",
        "hello",
        "hi",
        "hey",
        "none",
        "maybe",
        "anywhere",
        "everywhere",
        "online",
    }
    if low in non_cities or first in non_cities:
        return False
    return True


def _enrich_ready_followup(last_bot: str, user_text: str) -> str | None:
    if not _last_bot_asked_for_location(last_bot):
        return None
    if not _looks_like_short_location_reply(user_text):
        return None
    loc = (user_text or "").strip().rstrip(".,!?")
    return (
        f"[Follow-up: your previous reply asked where the user wants to search. "
        f"They now answer with this location: \"{loc}\". "
        f"Treat \"{loc}\" as the city or neighborhood and continue with listings or helpful next steps. "
        f"Do not ask again for the same location unless it is ambiguous.]"
    )


def _first_name(full: str) -> str:
    return (full or "").strip().split()[0] if (full or "").strip() else ""


def _assistant_intro(*, kb_flow: bool = False) -> str:
    s = (os.environ.get("AGENT_DISPLAY_NAME") or "").strip()
    if s:
        return s
    return "your assistant" if kb_flow else "your real estate assistant"


def _first_turn_prompt(*, kind: str, kb_flow: bool = False) -> str:
    if kb_flow:
        if kind == "greeting":
            return (
                "Hi — I answer from our company knowledge base. "
                "What name should I use for you?"
            )
        if kind == "property":
            return "I'll pull details from our knowledge base next. May I have your name?"
        return "Thanks — may I have your name?"
    if kind == "greeting":
        return (
            "Hi there — I can help with listings, pricing, and neighborhoods. "
            "To get started, what name should I use for you?"
        )
    if kind == "property":
        return (
            "I'll look that up in our listings next. First, may I have your name?"
        )
    return "Thanks for sharing that — may I have your name?"


_CLOSING_USER = re.compile(
    r"\b("
    r"bye|goodbye|see\s+you|talk\s+to\s+you\s+later|catch\s+you\s+later|"
    r"talk\s+soon|until\s+next\s+time|take\s+care|"
    r"have\s+a\s+(good|great|nice)\s+(day|one|evening|weekend)|"
    r"that'?s\s+all|nothing\s+else|no\s+more\s+questions|all\s+set|"
    r"signing\s+off|gotta\s+go|got\s+to\s+go|i'?m\s+done|"
    r"let\s+you\s+know\s+if|get\s+in\s+touch\s+if|"
    r"in\s+case\s+i\s+need|if\s+i\s+need\s+anything\s+else"
    r")\b",
    re.I,
)


def _is_farewell_or_closing_user_message(text: str) -> bool:
    """User is wrapping up / ending the conversation."""
    t = (text or "").strip()
    if not t or len(t) > 600:
        return False
    low = t.lower()
    if _CLOSING_USER.search(low):
        return True
    if re.search(r"\breach\s+out\b", low) and re.search(
        r"\b(in\s+case|if\s+i\s+need|when\s+i\s+need)\b", low
    ):
        return True
    if "thank" in low and re.search(r"\b(bye|goodbye|see\s+you|later|take\s+care)\b", low):
        return True
    return False


def _extract_output(data: dict) -> str:
    if data.get("output") is not None:
        return str(data["output"])
    if data.get("text") is not None:
        return str(data["text"])
    if data.get("message") is not None:
        return str(data["message"])
    return json.dumps(data, ensure_ascii=False)


def _n8n_chat_webhook_url(lead: "LeadChatSession | None") -> str:
    if lead is not None and lead.n8n_chat_kind == "kb":
        u = (os.environ.get("N8N_KB_WEBHOOK_URL") or "").strip()
        if u:
            return u
    main = (os.environ.get("N8N_WEBHOOK_URL") or "").strip()
    if not main:
        raise RuntimeError("N8N_WEBHOOK_URL is not set on the server.")
    return main


async def call_n8n(
    *,
    chat_input: str,
    session_id: str,
    user_name: str,
    user_phone: str,
    lead: "LeadChatSession | None" = None,
) -> dict:
    url = _n8n_chat_webhook_url(lead)
    payload = {
        "action": "sendMessage",
        "chatInput": chat_input,
        "sessionId": session_id,
        "userName": user_name or "",
        "userPhone": user_phone or "",
    }
    async with httpx.AsyncClient(timeout=httpx.Timeout(90.0, connect=20.0)) as client:
        r = await client.post(url, json=payload)
        r.raise_for_status()
        return r.json()


def format_first_message(name: str, phone: str, query: str) -> str:
    return f"Contact: Name: {name} | Phone: {phone}\n\nUser request: {query}"


@dataclass
class LeadChatSession:
    session_id: str
    phase: str | None = None
    pending_query: str = ""
    name: str = ""
    phone: str = ""
    pending_n8n_task: asyncio.Task | None = None
    last_assistant_answer: str = ""
    """Optional CRM block prepended to n8n chatInput when calling from All Leads / GHL context."""
    relationship_context: str = ""
    """`kb` uses N8N_KB_WEBHOOK_URL when set; otherwise default n8n URL."""
    n8n_chat_kind: str = field(default_factory=_default_n8n_chat_kind_for_session)

    _lock: asyncio.Lock = field(default_factory=asyncio.Lock, repr=False)

    def set_n8n_chat_kind(self, kind: str | None) -> None:
        k = (kind or "").strip().lower()
        self.n8n_chat_kind = "kb" if k == "kb" else "default"

    def is_kb_flow(self) -> bool:
        return self.n8n_chat_kind == "kb"

    def _wrap_n8n_input(self, chat_input: str) -> str:
        ctx = (self.relationship_context or "").strip()
        if not ctx:
            return chat_input
        return (
            "[CRM relationship context — personalize replies; do not read this block verbatim unless the caller asks.]\n"
            f"{ctx}\n\nUser message:\n"
            f"{chat_input or ''}"
        )

    def apply_crm_contact(self, c: dict) -> None:
        """Reset lead flow and attach GHL / AI relationship context (voice + n8n)."""
        fn = str(c.get("firstName") or "").strip()
        ln = str(c.get("lastName") or "").strip()
        nm = f"{fn} {ln}".strip() or str(c.get("contactName") or "").strip() or "Lead"
        self.name = _normalize_user_name(nm)
        self.phone = _normalize_user_phone(str(c.get("phone") or "").strip())
        rel = str(c.get("relationshipType") or "").strip()
        nid = str(c.get("contactId") or "").strip()
        agent_extra = str(c.get("agentNotes") or "").strip()[:800]
        nt = str(c.get("notesSummary") or "").strip()[:4000]
        parts = []
        if rel:
            parts.append(f"Tagged relationship: {rel}")
        if nid:
            parts.append(f"GHL contact id: {nid}")
        parts.append("CRM notes:")
        parts.append(nt if nt else "(none)")
        if agent_extra:
            parts.append("AI CRM summary: " + agent_extra)
        self.relationship_context = "\n".join(parts).strip()
        self.phase = "ready"
        self.pending_query = ""
        self.pending_n8n_task = None
        self.last_assistant_answer = ""

    async def process_message(self, text: str) -> list[dict]:
        """Return WebSocket JSON event dicts (type + fields)."""
        text = (text or "").strip()
        if not text:
            return []

        out: list[dict] = []

        async with self._lock:
            if self.phase is None:
                self.phase = "await_name"
                self.pending_query = text
                if _is_greeting_like(text):
                    self.pending_n8n_task = None
                    kind = "greeting"
                else:
                    if self.is_kb_flow():
                        kind = "general"
                    else:
                        kind = "property" if _looks_like_property_intent(text) else "general"
                    self.pending_n8n_task = asyncio.create_task(
                        call_n8n(
                            chat_input=self._wrap_n8n_input(text),
                            session_id=self.session_id,
                            user_name="",
                            user_phone="",
                            lead=self,
                        )
                    )
                out.append(
                    {
                        "type": "assistant_message",
                        "text": _first_turn_prompt(kind=kind, kb_flow=self.is_kb_flow()),
                        "speak": True,
                    }
                )
                return out

            if self.phase == "await_name":
                if _asks_about_assistant(text):
                    intro = _assistant_intro(kb_flow=self.is_kb_flow())
                    out.append(
                        {
                            "type": "assistant_message",
                            "text": f"I'm {intro}. What name should I use for you?",
                            "speak": True,
                        }
                    )
                    return out
                if (
                    not self.is_kb_flow()
                    and _looks_like_property_intent(text)
                    and len(text) >= 18
                ):
                    if self.pending_n8n_task and not self.pending_n8n_task.done():
                        self.pending_n8n_task.cancel()
                        try:
                            await self.pending_n8n_task
                        except asyncio.CancelledError:
                            pass
                    self.pending_query = text
                    self.pending_n8n_task = asyncio.create_task(
                        call_n8n(
                            chat_input=self._wrap_n8n_input(text),
                            session_id=self.session_id,
                            user_name="",
                            user_phone="",
                            lead=self,
                        )
                    )
                    out.append(
                        {
                            "type": "assistant_message",
                            "text": "I've updated your search. May I have your name?",
                            "speak": True,
                        }
                    )
                    return out
                self.phase = "await_phone"
                self.name = _normalize_user_name(text)
                fn = _first_name(self.name)
                phone_line = (
                    f"Nice to meet you, {fn}. What's your phone number if we need to follow up?"
                    if fn
                    else "Thanks. What's your phone number if we need to follow up?"
                )
                out.append(
                    {
                        "type": "assistant_message",
                        "text": phone_line,
                        "speak": True,
                    }
                )
                return out

            if self.phase == "await_phone":
                self.phase = "ready"
                self.phone = _normalize_user_phone(text)
                fn = _first_name(self.name)
                out.append(
                    {
                        "type": "assistant_message",
                        "text": f"Thanks, {fn}." if fn else "Thanks.",
                        "speak": True,
                        "allow_barge_in": False,
                    }
                )
                out.append({"type": "typing", "show": True})
                data: dict | None = None
                try:
                    if self.pending_n8n_task is not None and not self.pending_n8n_task.done():
                        try:
                            data = await self.pending_n8n_task
                        except asyncio.CancelledError:
                            data = None
                    elif self.pending_n8n_task is not None:
                        try:
                            data = self.pending_n8n_task.result()
                        except (asyncio.CancelledError, Exception) as e:
                            if not isinstance(e, asyncio.CancelledError):
                                log.warning("n8n (first answer, prior task): %s", e)
                            data = None
                    else:
                        data = None
                    if data is None:
                        data = await call_n8n(
                            chat_input=self._wrap_n8n_input(
                                format_first_message(self.name, self.phone, self.pending_query)
                            ),
                            session_id=self.session_id,
                            user_name=self.name,
                            user_phone=self.phone,
                            lead=self,
                        )
                except Exception as e:
                    log.warning("n8n (first answer): %s", e)
                    data = None
                self.pending_n8n_task = None
                out.append({"type": "typing", "show": False})
                if data is None:
                    out.append(
                        {
                            "type": "assistant_message",
                            "text": (
                                "⚠️ Could not reach the agent. Make sure the n8n workflow is published and active."
                            ),
                            "speak": False,
                        }
                    )
                    return out
                answer = _extract_output(data)
                self.last_assistant_answer = (answer or "")[:1200]
                out.append(
                    {
                        "type": "assistant_message",
                        "text": answer,
                        "speak": True,
                    }
                )
                out.append(
                    {
                        "type": "session_summary",
                        "sessionId": self.session_id,
                        "name": self.name,
                        "phone": self.phone,
                        "query": self.pending_query,
                        "answerText": answer,
                    }
                )
                return out

            if self.phase == "ready":
                out.append({"type": "typing", "show": True})
                enriched = (
                    None
                    if self.is_kb_flow()
                    else _enrich_ready_followup(self.last_assistant_answer, text)
                )
                chat_in = enriched if enriched else text
                try:
                    data2 = await call_n8n(
                        chat_input=self._wrap_n8n_input(chat_in),
                        session_id=self.session_id,
                        user_name=self.name,
                        user_phone=self.phone,
                        lead=self,
                    )
                except Exception as e:
                    log.warning("n8n (follow-up): %s", e)
                    out.append({"type": "typing", "show": False})
                    out.append(
                        {
                            "type": "assistant_message",
                            "text": (
                                "⚠️ Could not reach the agent. Make sure the n8n workflow is published and active."
                            ),
                            "speak": False,
                        }
                    )
                    return out
                out.append({"type": "typing", "show": False})
                answer2 = _extract_output(data2)
                self.last_assistant_answer = (answer2 or "")[:1200]
                out.append(
                    {
                        "type": "assistant_message",
                        "text": answer2,
                        "speak": True,
                    }
                )
                out.append(
                    {
                        "type": "session_summary",
                        "sessionId": self.session_id,
                        "name": self.name,
                        "phone": self.phone,
                        "query": text,
                        "answerText": answer2,
                    }
                )
                return out

        return out


_sessions: dict[str, LeadChatSession] = {}


def get_lead_session(session_id: str) -> LeadChatSession:
    sid = (session_id or "").strip() or "default"
    if sid not in _sessions:
        _sessions[sid] = LeadChatSession(session_id=sid)
    return _sessions[sid]


def replace_lead_session(session_id: str) -> LeadChatSession:
    """Fresh session object (e.g. switching CRM lead on same browser session id)."""
    sid = (session_id or "").strip() or "default"
    _sessions[sid] = LeadChatSession(session_id=sid)
    return _sessions[sid]


def apply_crm_to_session(session_id: str, crm: dict | None) -> LeadChatSession:
    lead = replace_lead_session(session_id)
    if crm and isinstance(crm, dict):
        lead.apply_crm_contact(crm)
    return lead
