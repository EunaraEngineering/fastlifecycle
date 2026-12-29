"""Execute queued flows independently of the submitting coroutine."""

from __future__ import annotations

import asyncio
import uuid
from copy import deepcopy
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from fastlifecycle.domain.entity import Entity, Flow
from fastlifecycle.domain.errors import (
    FlowError,
    FlowInputError,
    InvalidFlowDecisionError,
)
from fastlifecycle.domain.serialization import decode_json, encode_json
from fastlifecycle.execution.contracts import result_annotation, validate_declared_dag
from fastlifecycle.execution.flow_plan import FlowPlan, unpack_decision
from fastlifecycle.execution.local import LocalExecution
from fastlifecycle.execution.planning import Plan, compile_plan

from .models import DispatchResult
from .service import FastLifecycle, _apply_decision, _dispatch_result, _entity_type_name

if TYPE_CHECKING:
    import sqlite3

    from fastlifecycle.domain.entity import JobDefinition
    from fastlifecycle.execution.scheduler import ProcessExecution, Scheduler
    from fastlifecycle.persistence.flow_dag_sqlite import SQLiteFlowDagStorage

    from .ports import Execution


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
        if status == "running" and row["dag_status"] in {"draining", "failed"}:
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
                raise FlowError(
                    f"Flow command {self.id} is {status}: {error or 'no details'}"
                )
            await asyncio.sleep(poll_interval)


@dataclass(frozen=True, slots=True)
class _DeclaredDag:
    plan: Plan
    roots: tuple[JobDefinition[..., Any], ...]


class FlowCoordinator:
    """Run queued flow handlers and finalize completed DAGs on shared SQLite."""

    def __init__(
        self, scheduler: Scheduler, execution: Execution | None = None
    ) -> None:
        from fastlifecycle.persistence.flow_dag_sqlite import SQLiteFlowDagStorage

        self.scheduler = scheduler
        self._execution = execution or LocalExecution()
        self._store: SQLiteFlowDagStorage = SQLiteFlowDagStorage(
            scheduler._storage.storage
        )
        self._flows: dict[tuple[str, str, str], Flow] = {}
        self._dispatch_versions: dict[Flow, str] = {}
        self._declared_dags: dict[Flow, _DeclaredDag] = {}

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
            if self._flows.get(key, flow) is not flow:
                raise FlowInputError(f"A different DAG flow is registered for {key!r}.")
            if flow._dag is not None and flow not in self._declared_dags:
                self._declared_dags[flow] = self._compile_declared_dag(flow)
            self._flows[key] = flow
            self._dispatch_versions[flow] = version

    def _prepare_declared_dags(self) -> None:
        self._declared_dags = {
            flow: self._compile_declared_dag(flow)
            for flow in self._available_flows().values()
            if flow._dag is not None
        }

    def _compile_declared_dag(self, flow: Flow) -> _DeclaredDag:
        assert flow._dag is not None and flow.owner is not None
        try:
            plan = compile_plan(flow._dag)
            definitions = self.scheduler._plan_jobs(plan)
            initial = result_annotation(
                flow._function, flow.input_hints.get("return", Any)
            )
            validate_declared_dag(plan, definitions, initial)
        except (FlowError, NameError, TypeError, ValueError) as error:
            raise FlowInputError(
                f"Invalid DAG for flow {flow.owner.__qualname__}.{flow.name}: {error}"
            ) from error
        roots = tuple(
            definition
            for job, definition in zip(plan.jobs, definitions, strict=True)
            if not job.dependencies
        )
        return _DeclaredDag(plan, roots)

    async def _enqueue(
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
            flow_version=version,
            expected_version=expected_version,
        )
        return FlowExecution(command_id, self, not submitted)

    def get_execution(self, command_id: int) -> FlowExecution:
        """Reopen a queued flow by its persisted command ID."""
        return FlowExecution(command_id, self)

    async def _execute(self, row: sqlite3.Row, flow: Flow, owner: str) -> None:
        from sqlite3 import Error as SQLiteError

        storage = self._store.storage
        entity_type = flow.owner
        assert entity_type is not None
        command_id = int(row["id"])
        started = False
        declared = self._declared_dags.get(flow)
        try:
            inputs = decode_json(row["inputs_json"])
            snapshot = await asyncio.to_thread(
                storage.load, entity_type=row["entity_type"], entity_id=row["entity_id"]
            )
            entity, version, source = FastLifecycle._prepare_flow(
                flow, entity_type, row["entity_id"], snapshot, row["expected_version"]
            )
            original = deepcopy(entity._persistent_values())
            flow.validate_arguments(inputs)
            started = True
            method = flow._function.__get__(entity, entity_type)
            result = await self._execution.run(method, **inputs)
            if declared is None and not isinstance(result, FlowPlan):
                await self._commit(row, flow, entity, source, result, version, owner)
                return
        except BaseException as error:
            await asyncio.to_thread(
                storage.settle_flow,
                command_id=command_id,
                owner=owner,
                status="uncertain" if started else "failed",
                error=f"{type(error).__name__}: {error}",
                strict=False,
            )
            if not isinstance(error, Exception) or isinstance(error, SQLiteError):
                raise
            return

        try:
            if encode_json(original) != encode_json(entity._persistent_values()):
                raise InvalidFlowDecisionError(
                    "A DAG declaration cannot change entity fields. "
                    "Return field changes from the final job."
                )
            if declared is None:
                assert isinstance(result, FlowPlan)
                plan = self.scheduler._prepare(result.executable, result.input)
                if "job" not in plan.output_expression:
                    raise InvalidFlowDecisionError(
                        "A flow DAG must end in a single job."
                    )
                value = result.input
            else:
                plan, value = declared.plan, result
                for job in declared.roots:
                    job.enqueue(value)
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
            self._store.attach, command_id, owner, version, plan, value
        )

    async def _commit(
        self,
        row: sqlite3.Row,
        flow: Flow,
        entity: Entity,
        source: object,
        decision: object,
        version: int,
        owner: str | None,
    ) -> None:
        resolved, target = await _apply_decision(entity, flow, source, decision)
        await asyncio.to_thread(
            self._store.storage.commit,
            entity_type=row["entity_type"],
            entity_id=row["entity_id"],
            trigger=flow.name,
            outcome=resolved.outcome,
            source_state=source,
            target_state=target,
            state_changed=source != target,
            expected_version=version,
            entity_values=entity._persistent_values(),
            inputs=decode_json(row["inputs_json"]),
            result=resolved.result,
            idempotency_key=row["idempotency_key"],
            jobs=resolved.jobs,
            dag_command_id=row["id"] if owner is None else None,
            flow_command_id=row["id"] if owner is not None else None,
            flow_owner=owner,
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
            await self._commit(row, flow, entity, source, decision, version, None)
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
            flow = flows.get((row["entity_type"], row["flow"], row["flow_version"]))
            if flow is not None:
                await self._finalize(row, flow)
                return True
        owner = uuid.uuid4().hex
        ready = {
            key
            for key, flow in flows.items()
            if flow._dag is None or flow in self._declared_dags
        }
        row_or_none = await asyncio.to_thread(self._store.claim, ready, owner)
        if row_or_none is None:
            return False
        key = (
            row_or_none["entity_type"],
            row_or_none["flow"],
            row_or_none["flow_version"],
        )
        await self._execute(row_or_none, flows[key], owner)
        return True

    async def run(self, *, poll_interval: float = 0.1) -> None:
        """Poll independently of clients that submit or wait for commands."""
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        while True:
            if not await self.run_one():
                await asyncio.sleep(poll_interval)
