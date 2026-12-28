"""Run flow handlers in the service process."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable


class LocalExecution:
    """Run async handlers on the event loop and synchronous handlers in a thread."""

    async def run(self, callback: Callable[..., object], **inputs: object) -> object:
        value: object
        if inspect.iscoroutinefunction(callback):
            value = callback(**inputs)
        else:
            value = await asyncio.to_thread(callback, **inputs)
        return await value if isinstance(value, Awaitable) else value
