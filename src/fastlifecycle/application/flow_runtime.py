"""Internal runtime for flows that declare a persisted process."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Iterable
from sqlite3 import OperationalError
from typing import TYPE_CHECKING, Any, TypeVar

from fastlifecycle.domain.entity import Flow, JobDefinition, _loaded_flows, _loaded_jobs
from fastlifecycle.domain.errors import FlowError
from fastlifecycle.execution.scheduler import LeaseLostError, Scheduler, Worker

from .flow_dag import FlowCoordinator

if TYPE_CHECKING:
    from fastlifecycle.persistence.sqlite import SQLiteStorage

    from .ports import Execution

_LOG = logging.getLogger(__name__)
_POLL_INTERVAL = 0.1
Key = TypeVar("Key")
Definition = TypeVar("Definition")


def _unique_definitions(
    entries: Iterable[tuple[Key, Definition]],
) -> dict[Key, Definition]:
    """An ambiguous persisted identity cannot safely be claimed."""
    definitions: dict[Key, Definition] = {}
    conflicts: set[Key] = set()
    for key, definition in entries:
        if definitions.setdefault(key, definition) is not definition:
            conflicts.add(key)
    for key in conflicts:
        del definitions[key]
    return definitions


class _DiscoveredCoordinator(FlowCoordinator):
    def _available_flows(self) -> dict[tuple[str, str, str], Flow]:
        return _unique_definitions(
            (self._key(flow, flow.definition_version), flow) for flow in _loaded_flows()
        )


class _DiscoveredScheduler(Scheduler):
    _linked_only = True

    def _deployment_jobs(self) -> tuple[JobDefinition[..., Any], ...]:
        return tuple(_loaded_jobs())

    def _available_jobs(self) -> dict[tuple[str, str], JobDefinition[..., Any]]:
        return _unique_definitions(
            ((job.name, job.definition_version), job) for job in _loaded_jobs()
        )


class FlowRuntime:
    """Run the coordinator and workers for the lifetime of the application loop."""

    def __init__(self, storage: SQLiteStorage, execution: Execution) -> None:
        self.coordinator = _DiscoveredCoordinator(
            _DiscoveredScheduler(storage), execution
        )
        self._stop: asyncio.Event | None = None
        self._stopped: asyncio.Event | None = None

    def version_for(self, flow: Flow) -> str:
        version = flow.definition_version
        key = self.coordinator._key(flow, version)
        if self.coordinator._available_flows().get(key) is not flow:
            raise FlowError(f"More than one flow defines the identity {key!r}.")
        if (
            self._stop is not None
            and flow._dag is not None
            and flow not in self.coordinator._declared_dags
        ):
            raise FlowError(f"Load DAG flow {flow.name!r} before starting the service.")
        return version

    async def serve(self) -> None:
        if self._stop is not None:
            raise FlowError("The lifecycle service is already running.")
        stop = self._stop = asyncio.Event()
        stopped = self._stopped = asyncio.Event()
        tasks: list[asyncio.Task[None]] = []

        def start_workers() -> None:
            if tasks or stop.is_set():
                return
            scheduler = self.coordinator.scheduler
            daemons = (
                self.coordinator.run_one,
                self.coordinator.run_one,
                Worker(scheduler).run_one,
                Worker(scheduler).run_one,
            )
            for run_one in daemons:
                task = asyncio.create_task(self._poll(run_one, stop))
                task.add_done_callback(lambda _: stop.set())
                tasks.append(task)

        try:
            await self.coordinator._prepare_declared_dags(stop, on_ready=start_workers)
            await stop.wait()
        finally:
            stop.set()
            try:
                results = await asyncio.gather(*tasks, return_exceptions=True)
            finally:
                self._stop = self._stopped = None
                stopped.set()
        for result in results:
            if isinstance(result, BaseException):
                raise result

    @staticmethod
    async def _poll(
        run_one: Callable[[], Awaitable[bool]], stop: asyncio.Event
    ) -> None:
        while not stop.is_set():
            try:
                if await run_one():
                    continue
            except (LeaseLostError, OperationalError):
                _LOG.warning(
                    "Flow runtime will retry polling after an error.", exc_info=True
                )
            try:
                await asyncio.wait_for(stop.wait(), timeout=_POLL_INTERVAL)
            except asyncio.TimeoutError:
                continue

    async def close(self) -> None:
        stop, stopped = self._stop, self._stopped
        if stop is not None and stopped is not None:
            stop.set()
            await stopped.wait()
