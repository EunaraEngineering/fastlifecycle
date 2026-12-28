"""Run declared flow processes independently of the submitting coroutine."""

from __future__ import annotations

import asyncio
import inspect
import uuid
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING

from fastlifecycle.domain.entity import Flow
from fastlifecycle.domain.errors import (
    FlowError,
    FlowInputError,
    InvalidFlowDecisionError,
)
from fastlifecycle.domain.serialization import decode_json, encode_json
from fastlifecycle.execution.flow_plan import FlowPlan, unpack_decision

from .models import DispatchResult
from .service import FastLifecycle, _apply_decision, _dispatch_result, _entity_type_name

if TYPE_CHECKING:
    import sqlite3

    from fastlifecycle.execution.scheduler import ProcessExecution, Scheduler
    from fastlifecycle.persistence.flow_dag_sqlite import SQLiteFlowDagStorage


@dataclass(frozen=True, slots=True)
class FlowExecution:
    """A persisted flow command that can be reopened on another instance."""

    id: int
    _coordinator: FlowCoordinator = field(repr=False, compare=False)
    _duplicate: bool = field(default=False, repr=False, compare=False)

    async def process(self) -> ProcessExecution | None:
        """Return the linked process once the flow declaration is persisted."""
        row = await asyncio.to_thread(self._coordinator._store.command, self.id)
        dag_id = row["dag_id"]
        return (
            None
            if dag_id is None
            else self._coordinator.scheduler.get_execution(dag_id)
        )

    async def status(self) -> tuple[str, str | None]:
        """Read the command's status, including unresolved worker interruption."""
        row = await asyncio.to_thread(self._coordinator._store.command, self.id)
        return self._status(row)

    @staticmethod
    def _status(row: sqlite3.Row) -> tuple[str, str | None]:
        status = str(row["status"])
        if status == "running" and row["dag_status"] == "uncertain":
            return "uncertain", "A process job needs manual resolution."
        if status == "running" and row["dag_status"] == "failed":
            return "draining", row["dag_error"]
        return status, row["error"]

    async def wait(self, *, poll_interval: float = 0.1) -> DispatchResult:
        """Wait for the entity commit. Cancelling this wait leaves the DAG running."""
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        storage = self._coordinator._store
        while True:
            row = await asyncio.to_thread(storage.command, self.id)
            status, error = self._status(row)
            if status == "completed":
                result = await asyncio.to_thread(
                    storage.storage.find_command,
                    entity_type=row["entity_type"],
                    entity_id=row["entity_id"],
                    idempotency_key=row["idempotency_key"],
                    trigger=row["flow"],
                    inputs=decode_json(row["inputs_json"]),
                )
                if result is None:
                    raise FlowError(f"Completed flow command {self.id} has no result.")
                dispatch = _dispatch_result(result)
                if not self._duplicate:
                    dispatch = replace(dispatch, duplicate=False)
                return dispatch
            if status in {"failed", "uncertain"}:
                raise FlowError(f"Flow command {self.id} is {status}: {error}")
            await asyncio.sleep(poll_interval)


class FlowCoordinator:
    """Claim queued declarations and finalize completed jobs on shared SQLite."""

    def __init__(self, scheduler: Scheduler) -> None:
        from fastlifecycle.persistence.flow_dag_sqlite import SQLiteFlowDagStorage

        self.scheduler = scheduler
        self._store: SQLiteFlowDagStorage = SQLiteFlowDagStorage(
            scheduler._storage.storage
        )
        self._flows: dict[tuple[str, str, str], Flow] = {}
        self._dispatch_versions: dict[Flow, str] = {}

    @staticmethod
    def _key(flow: Flow, version: str) -> tuple[str, str, str]:
        if not isinstance(flow, Flow) or flow.owner is None:
            raise FlowInputError("Pass an entity flow declared with @flow.")
        if not isinstance(version, str) or not version:
            raise FlowInputError("A DAG flow version must be a non-empty string.")
        return _entity_type_name(flow.owner), flow.name, version

    def register(self, *flows: Flow, version: str = "1") -> None:
        """Register a flow version and select it for new awaited dispatches."""
        for flow in flows:
            key = self._key(flow, version)
            if self._flows.setdefault(key, flow) is not flow:
                raise FlowInputError(f"A different DAG flow is registered for {key!r}.")
            self._dispatch_versions[flow] = version

    async def start(
        self,
        flow: Flow,
        *,
        entity_id: str,
        idempotency_key: str,
        flow_version: str = "1",
        expected_version: int | None = None,
        **inputs: object,
    ) -> FlowExecution:
        """Persist a command for any coordinator that has its version registered."""
        return await self._start(
            flow, flow_version, entity_id, idempotency_key, expected_version, inputs
        )

    async def _start(
        self,
        flow: Flow,
        flow_version: str,
        entity_id: str,
        idempotency_key: str,
        expected_version: int | None,
        inputs: dict[str, object],
    ) -> FlowExecution:
        entity_type, name, version = self._key(flow, flow_version)
        if not entity_id:
            raise FlowInputError("entity_id must be a non-empty string.")
        if not isinstance(idempotency_key, str) or not idempotency_key:
            raise FlowInputError("idempotency_key must be a non-empty string.")
        flow.validate_arguments(inputs)
        restored = decode_json(encode_json(inputs))
        flow.validate_arguments(restored)
        storage = self._store.storage
        await asyncio.to_thread(storage.check_compatible)
        command_id, submitted = await asyncio.to_thread(
            storage.enqueue_flow,
            entity_type=entity_type,
            entity_id=entity_id,
            flow=name,
            idempotency_key=idempotency_key,
            inputs=restored,
            owner=uuid.uuid4().hex,
            dag_version=version,
            expected_version=expected_version,
        )
        return FlowExecution(command_id, self, not submitted)

    def get_execution(self, command_id: int) -> FlowExecution:
        """Reopen a queued flow by its persisted command ID."""
        return FlowExecution(command_id, self)

    async def _declare(self, row: sqlite3.Row, flow: Flow, owner: str) -> None:
        from sqlite3 import Error as SQLiteError

        storage = self._store.storage
        entity_type = flow.owner
        assert entity_type is not None
        command_id = int(row["id"])
        started = False
        try:
            inputs = decode_json(row["inputs_json"])
            duplicate = await asyncio.to_thread(
                storage.find_command,
                entity_type=row["entity_type"],
                entity_id=row["entity_id"],
                idempotency_key=row["idempotency_key"],
                trigger=row["flow"],
                inputs=inputs,
            )
            if duplicate is not None:
                await asyncio.to_thread(
                    storage.settle_flow,
                    command_id=command_id,
                    owner=owner,
                    status="completed",
                )
                return
            snapshot = await asyncio.to_thread(
                storage.load, entity_type=row["entity_type"], entity_id=row["entity_id"]
            )
            entity, version, _ = FastLifecycle._prepare_flow(
                flow, entity_type, row["entity_id"], snapshot, row["expected_version"]
            )
            values = encode_json(entity._persistent_values())
            flow.validate_arguments(inputs)
            started = True
            method = flow._function.__get__(entity, entity_type)
            declaration = await asyncio.to_thread(method, **inputs)
            if inspect.isawaitable(declaration):
                declaration = await declaration
        except BaseException as error:
            await asyncio.to_thread(
                storage.settle_flow,
                command_id=command_id,
                owner=owner,
                status="uncertain" if started else "failed",
                error=f"{type(error).__name__}: {error}",
            )
            if not isinstance(error, Exception) or isinstance(error, SQLiteError):
                raise
            return

        try:
            if not isinstance(declaration, FlowPlan):
                raise InvalidFlowDecisionError(
                    "A queued DAG flow must return a FlowPlan."
                )
            if values != encode_json(entity._persistent_values()):
                raise InvalidFlowDecisionError(
                    "A DAG declaration cannot change entity fields. "
                    "Return field changes from the final job."
                )
            plan = self.scheduler._prepare(declaration.executable, declaration.input)
            if "job" not in plan.output_expression:
                raise InvalidFlowDecisionError("A flow DAG must end in a single job.")
        except (FlowError, TypeError, ValueError) as error:
            await asyncio.to_thread(
                storage.settle_flow,
                command_id=command_id,
                owner=owner,
                status="failed",
                error=f"{type(error).__name__}: {error}",
            )
            return
        await asyncio.to_thread(
            self._store.attach, command_id, owner, version, plan, declaration.input
        )

    async def _finalize(self, row: sqlite3.Row, flow: Flow) -> None:
        from sqlite3 import Error as SQLiteError

        storage = self._store.storage
        entity_type = flow.owner
        assert entity_type is not None
        try:
            snapshot = await asyncio.to_thread(
                storage.load, entity_type=row["entity_type"], entity_id=row["entity_id"]
            )
            entity, version, source = FastLifecycle._prepare_flow(
                flow, entity_type, row["entity_id"], snapshot, row["base_version"]
            )
            decision = unpack_decision(decode_json(row["result_json"]), type(source))
            decision, target = await _apply_decision(entity, flow, source, decision)
            await asyncio.to_thread(
                storage.commit,
                entity_type=row["entity_type"],
                entity_id=row["entity_id"],
                trigger=flow.name,
                outcome=decision.outcome,
                source_state=source,
                target_state=target,
                state_changed=source != target,
                expected_version=version,
                entity_values=entity._persistent_values(),
                inputs=decode_json(row["inputs_json"]),
                result=decision.result,
                idempotency_key=row["idempotency_key"],
                jobs=(),
                dag_command_id=row["id"],
            )
        except SQLiteError:
            raise
        except Exception as error:
            await asyncio.to_thread(
                self._store.reject_decision,
                row["id"],
                f"{type(error).__name__}: {error}",
            )

    def _available_flows(self) -> dict[tuple[str, str, str], Flow]:
        return self._flows

    async def run_one(self) -> bool:
        """Finalize or start one compatible command. Jobs run in separate workers."""
        await asyncio.to_thread(self._store.storage.check_compatible)
        flows = self._available_flows()
        for row in await asyncio.to_thread(self._store.ready):
            flow = flows.get((row["entity_type"], row["flow"], row["dag_version"]))
            if flow is not None:
                await self._finalize(row, flow)
                return True
        owner = uuid.uuid4().hex
        row_or_none = await asyncio.to_thread(self._store.claim, set(flows), owner)
        if row_or_none is None:
            return False
        key = (
            row_or_none["entity_type"],
            row_or_none["flow"],
            row_or_none["dag_version"],
        )
        await self._declare(row_or_none, flows[key], owner)
        return True

    async def run(self, *, poll_interval: float = 0.1) -> None:
        """Poll independently of clients that start or wait for commands."""
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        while True:
            if not await self.run_one():
                await asyncio.sleep(poll_interval)
