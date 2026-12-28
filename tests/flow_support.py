"""Exercise flows through a running service in tests that need final results."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from fastlifecycle import DispatchResult, FastLifecycle, Flow


@asynccontextmanager
async def serving(lifecycle: FastLifecycle) -> AsyncIterator[None]:
    service = asyncio.create_task(lifecycle.serve())
    try:
        yield
    finally:
        if not service.done():
            service.cancel()
        with suppress(asyncio.CancelledError):
            await service


async def dispatch_and_wait(
    lifecycle: FastLifecycle,
    flow: Flow,
    *,
    entity_id: str,
    idempotency_key: str,
    expected_version: int | None = None,
    **inputs: object,
) -> DispatchResult:
    async with serving(lifecycle):
        execution = await lifecycle.dispatch(
            flow,
            entity_id=entity_id,
            idempotency_key=idempotency_key,
            expected_version=expected_version,
            **inputs,
        )
        return await asyncio.wait_for(execution.wait(poll_interval=0.01), 5)
