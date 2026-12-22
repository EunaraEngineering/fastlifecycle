"""Use case for locally awaited flow dispatch."""

from __future__ import annotations

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from copy import deepcopy
from typing import TypeVar

from fastlifecycle.domain.entity import (
    Entity,
    Flow,
    FlowDecision,
    validate_invariants,
)
from fastlifecycle.domain.errors import (
    ConcurrentFlowError,
    EntityAlreadyExistsError,
    EntityNotFoundError,
    FlowError,
    FlowInputError,
    InvalidFlowDecisionError,
    InvalidStateError,
)

from .models import (
    DispatchResult,
    HistoryRecord,
    StoredCommand,
    StoredEntity,
    entity_from_snapshot,
)
from .ports import Execution, Storage

EntityType = TypeVar("EntityType", bound=Entity)


class FastLifecycle:
    """Dispatch public flows against explicitly supplied backend instances."""

    def __init__(self, storage: Storage, execution: Execution | None = None) -> None:
        self._storage = storage
        self._execution = execution or _InlineExecution()

    async def dispatch(
        self,
        flow: Flow,
        *,
        entity_id: str,
        idempotency_key: str,
        expected_version: int | None = None,
        **inputs: object,
    ) -> DispatchResult:
        """Enqueue a command, then await its serialized execution."""
        if not isinstance(flow, Flow) or flow.owner is None:
            raise FlowInputError(
                "Pass a flow declared with @flow, for example Order.receive_message."
            )
        if not entity_id:
            raise FlowInputError("entity_id must be a non-empty string.")
        if not isinstance(idempotency_key, str) or not idempotency_key:
            raise FlowInputError("idempotency_key must be a non-empty string.")
        flow.validate_arguments(dict(inputs))
        self._storage.check_compatible()
        type_name = _entity_type_name(flow.owner)
        owner = uuid.uuid4().hex
        command_id, submitted = self._storage.enqueue_flow(
            entity_type=type_name,
            entity_id=entity_id,
            flow=flow.name,
            idempotency_key=idempotency_key,
            inputs=dict(inputs),
            owner=owner,
        )
        started = False

        def mark_started() -> None:
            nonlocal started
            started = True

        try:
            while True:
                status, error = self._storage.flow_status(command_id)
                if status == "completed":
                    duplicate = self._storage.find_command(
                        entity_type=type_name,
                        entity_id=entity_id,
                        idempotency_key=idempotency_key,
                        trigger=flow.name,
                        inputs=dict(inputs),
                    )
                    if duplicate is None:
                        raise FlowError(
                            f"Completed flow command {command_id} has no result."
                        )
                    return _dispatch_result(duplicate)
                if status in ("failed", "uncertain"):
                    submitted = False
                    raise FlowError(
                        f"Flow command {command_id} is {status}: "
                        f"{error or 'no details'}"
                    )
                if submitted and self._storage.claim_flow(
                    command_id=command_id, owner=owner
                ):
                    break
                await asyncio.sleep(0.05)
            result = await self._dispatch_one(
                flow,
                mark_started,
                flow.owner,
                entity_id=entity_id,
                idempotency_key=idempotency_key,
                expected_version=expected_version,
                **inputs,
            )
        except BaseException as error:
            if submitted:
                self._storage.settle_flow(
                    command_id=command_id,
                    owner=owner,
                    status="uncertain" if started else "failed",
                    error=f"{type(error).__name__}: {error}",
                )
            raise
        self._storage.settle_flow(
            command_id=command_id, owner=owner, status="completed"
        )
        return result

    async def _dispatch_one(
        self,
        flow: Flow,
        mark_started: Callable[[], None],
        entity_type: type[Entity],
        /,
        *,
        entity_id: str,
        idempotency_key: str,
        expected_version: int | None,
        **inputs: object,
    ) -> DispatchResult:
        """Run one claimed command and persist its accepted decision."""
        type_name = _entity_type_name(entity_type)
        duplicate = self._storage.find_command(
            entity_type=type_name,
            entity_id=entity_id,
            idempotency_key=idempotency_key,
            trigger=flow.name,
            inputs=dict(inputs),
        )
        if duplicate is not None:
            return _dispatch_result(duplicate)
        snapshot = self._storage.load(entity_type=type_name, entity_id=entity_id)
        if flow.is_creation and snapshot is not None:
            # A concurrent identical command may have committed since the first lookup.
            duplicate = self._storage.find_command(
                entity_type=type_name,
                entity_id=entity_id,
                idempotency_key=idempotency_key,
                trigger=flow.name,
                inputs=dict(inputs),
            )
            if duplicate is not None:
                return _dispatch_result(duplicate)
            raise EntityAlreadyExistsError(
                f"Cannot dispatch creation flow {flow.name!r}: "
                f"{type_name} {entity_id!r} already exists."
            )
        if not flow.is_creation and snapshot is None:
            raise EntityNotFoundError(
                f"Cannot dispatch flow {flow.name!r}: "
                f"{type_name} {entity_id!r} does not exist."
            )
        entity, current_version = self._entity_for_dispatch(
            entity_type, entity_id, snapshot
        )
        required_version = (
            current_version if expected_version is None else expected_version
        )
        if required_version != current_version:
            raise ConcurrentFlowError(
                entity_type=type_name,
                entity_id=entity_id,
                expected=required_version,
                actual=current_version,
            )
        source_state = deepcopy(entity.__dict__["state"])
        if any(not isinstance(source, type(source_state)) for source in flow.sources):
            raise FlowInputError(
                f"Flow {flow.name!r} for {type_name} must declare source states "
                f"from {type(source_state).__name__}."
            )
        if flow.sources and source_state not in flow.sources:
            raise InvalidStateError(
                entity_type=type_name,
                entity_id=entity_id,
                flow=flow.name,
                expected=flow.sources,
                actual=source_state,
            )
        method = flow._function.__get__(entity, entity_type)
        mark_started()
        decision = await self._execution.run(method, **inputs)
        if not isinstance(decision, FlowDecision):
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} must return stay(...) or transition_to(...)."
            )
        if not decision.outcome:
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} must provide a non-empty outcome."
            )
        if "state" not in entity.__dict__ or entity.__dict__["state"] != source_state:
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} modified state directly; return "
                "transition_to(...) instead."
            )
        target_state = (
            source_state if decision.target_state is None else decision.target_state
        )
        if not isinstance(target_state, type(source_state)):
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} chose state {target_state!r}, which does "
                f"not match {type(source_state).__name__}."
            )
        state_changed = target_state != source_state
        resolved_state = deepcopy(target_state)
        entity.__dict__["state"] = target_state
        await validate_invariants(entity, flow)
        if "state" not in entity.__dict__ or entity.__dict__["state"] != resolved_state:
            raise InvalidFlowDecisionError(
                f"Invariant for flow {flow.name!r} modified state directly."
            )

        stored = self._storage.commit(
            entity_type=type_name,
            entity_id=entity_id,
            trigger=flow.name,
            outcome=decision.outcome,
            source_state=source_state,
            target_state=target_state,
            state_changed=state_changed,
            expected_version=required_version,
            entity_values=entity._persistent_values(),
            inputs=dict(inputs),
            result=decision.result,
            idempotency_key=idempotency_key,
            jobs=decision.jobs,
        )
        return _dispatch_result(stored)

    def get(
        self, entity_type: type[EntityType], entity_id: str
    ) -> tuple[EntityType, int] | None:
        """Get the latest persisted entity and its optimistic-lock version."""
        self._storage.check_compatible()
        snapshot = self._storage.load(
            entity_type=_entity_type_name(entity_type), entity_id=entity_id
        )
        if snapshot is None:
            return None
        return entity_from_snapshot(entity_type, snapshot), snapshot.version

    def history(self, entity_type: type[Entity], entity_id: str) -> list[HistoryRecord]:
        """Read ordinary append-only flow history."""
        self._storage.check_compatible()
        return self._storage.history(
            entity_type=_entity_type_name(entity_type), entity_id=entity_id
        )

    @staticmethod
    def _entity_for_dispatch(
        entity_type: type[EntityType], entity_id: str, snapshot: StoredEntity | None
    ) -> tuple[EntityType, int]:
        if snapshot is None:
            entity = entity_type()
            entity._entity_id = entity_id
            return entity, 0
        return entity_from_snapshot(entity_type, snapshot), snapshot.version


def _dispatch_result(stored: StoredCommand) -> DispatchResult:
    return DispatchResult(
        entity_id=stored.entity_id,
        entity_type=stored.entity_type,
        flow=stored.trigger,
        outcome=stored.outcome,
        source_state=stored.source_state,
        target_state=stored.target_state,
        state_changed=stored.state_changed,
        version=stored.version,
        result=stored.result,
        duplicate=stored.duplicate,
    )


def _entity_type_name(entity_type: type[Entity]) -> str:
    return f"{entity_type.__module__}.{entity_type.__qualname__}"


class _InlineExecution:
    """The dependency-free default local executor used when none is selected."""

    async def run(self, callback: Callable[..., object], **inputs: object) -> object:
        value = callback(**inputs)
        return await value if isinstance(value, Awaitable) else value
