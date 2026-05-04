"""
Voice session interruption: cancel in-flight TTS / pipeline and signal the browser.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable

log = logging.getLogger("voice-interrupt")


class InterruptionManager:
    __slots__ = ("_cancel", "_pipeline_task", "_send_interrupt_json")

    def __init__(
        self,
        cancel: asyncio.Event,
        send_interrupt_json: Callable[[], Awaitable[None]],
    ):
        self._cancel = cancel
        self._pipeline_task: asyncio.Task | None = None
        self._send_interrupt_json = send_interrupt_json

    def attach_pipeline(self, task: asyncio.Task | None) -> None:
        self._pipeline_task = task

    def clear_pipeline_ref(self) -> None:
        self._pipeline_task = None

    def is_busy(self) -> bool:
        return self._pipeline_task is not None and not self._pipeline_task.done()

    async def interrupt(self, *, notify_client: bool) -> None:
        """Stop TTS / response work; optionally tell the client to stop speakers."""
        if notify_client:
            try:
                await self._send_interrupt_json()
            except Exception:
                pass
        self._cancel.set()
        t = self._pipeline_task
        if t and not t.done():
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass
            except Exception as e:
                log.debug("pipeline join: %s", e)
        self._pipeline_task = None
