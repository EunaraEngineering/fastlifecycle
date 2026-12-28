"""Submit and inspect entity flow commands."""

from __future__ import annotations

from copy import deepcopy
from typing import TYPE_CHECKING, Any, TypeVar

from fastlifecycle.domain.entity import (
    Entity,
    Flow,
    FlowDecision,
    _coerce,
    _matches_type,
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
from fastlifecycle.execution.local import LocalExecution

from .models import (
    DispatchResult,
    HistoryRecord,
    StoredCommand,
    StoredEntity,
    entity_from_snapshot,
)
from .ports import Execution, Storage

if TYPE_CHECKING:
    from .flow_dag import FlowCoordinator, FlowExecution
    from .flow_runtime import FlowRuntime

EntityType = TypeVar("EntityType", bound=Entity)


class FastLifecycle:
    """Dispatch public flows against explicitly supplied backend instances."""

    def __init__(
        self,
        storage: Storage,
        execution: Execution | None = None,
        *,
        flow_coordinator: FlowCoordinator | None = None,
    ) -> None:
        if (
            flow_coordinator is not None
            and flow_coordinator._store.storage is not storage
        ):
            raise ValueError(
                "FastLifecycle and FlowCoordinator must use the same storage."
            )
        self._storage = storage
        self._execution = execution or LocalExecution()
        self._flow_coordinator = flow_coordinator
        self._runtime: FlowRuntime | None = None
        self._service_closed = False

    def _managed_runtime(self) -> FlowRuntime:
        from fastlifecycle.persistence.sqlite import SQLiteStorage

        from .flow_runtime import FlowRuntime

        if self._runtime is None:
            if not isinstance(self._storage, SQLiteStorage):
                raise FlowInputError("Queued flows require SQLite storage.")
            self._runtime = FlowRuntime(self._storage, self._execution)
        return self._runtime

    async def serve(self) -> None:
        """Run the framework's daemons until shutdown, independently of dispatch."""
        if self._service_closed:
            return
        if self._flow_coordinator is not None:
            raise FlowError("A configured FlowCoordinator owns its worker lifecycle.")
        await self._managed_runtime().serve()

    async def aclose(self) -> None:
        """Close the local service and wait for any active attempts to settle."""
        self._service_closed = True
        if self._runtime is not None:
            await self._runtime.close()

    async def dispatch(
        self,
        flow: Flow,
        *,
        entity_id: str,
        idempotency_key: str,
        expected_version: int | None = None,
        **inputs: object,
    ) -> FlowExecution:
        """Enqueue a flow and return its handle after the queue entry is committed."""
        if not isinstance(flow, Flow) or flow.owner is None:
            raise FlowInputError(
                "Pass a flow declared with @flow, for example Order.receive_message."
            )
        coordinator = self._flow_coordinator
        if coordinator is None:
            runtime = self._managed_runtime()
            version = runtime.version_for(flow)
            coordinator = runtime.coordinator
        else:
            registered_version = coordinator._dispatch_versions.get(flow)
            if registered_version is None:
                raise FlowInputError(
                    f"Register flow {flow.name!r} with the configured FlowCoordinator."
                )
            version = registered_version
        return await coordinator._enqueue(
            flow, version, entity_id, idempotency_key, expected_version, inputs
        )

    def get_execution(self, command_id: int) -> FlowExecution:
        """Reopen a queued flow for inspection or waiting."""
        coordinator = self._flow_coordinator
        if coordinator is None:
            coordinator = self._managed_runtime().coordinator
        return coordinator.get_execution(command_id)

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

    @classmethod
    def _prepare_flow(
        cls,
        flow: Flow,
        entity_type: type[Entity],
        entity_id: str,
        snapshot: StoredEntity | None,
        expected_version: int | None,
    ) -> tuple[Entity, int, Any]:
        type_name = _entity_type_name(entity_type)
        if flow.is_creation and snapshot is not None:
            raise EntityAlreadyExistsError(
                f"Cannot dispatch creation flow {flow.name!r}: "
                f"{type_name} {entity_id!r} already exists."
            )
        if not flow.is_creation and snapshot is None:
            raise EntityNotFoundError(
                f"Cannot dispatch flow {flow.name!r}: "
                f"{type_name} {entity_id!r} does not exist."
            )
        entity, current_version = cls._entity_for_dispatch(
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
        return entity, required_version, source_state

    @staticmethod
    def _entity_for_dispatch(
        entity_type: type[EntityType], entity_id: str, snapshot: StoredEntity | None
    ) -> tuple[EntityType, int]:
        if snapshot is None:
            entity = entity_type()
            entity._entity_id = entity_id
            return entity, 0
        return entity_from_snapshot(entity_type, snapshot), snapshot.version


async def _apply_decision(
    entity: Entity, flow: Flow, source_state: Any, decision: object
) -> tuple[FlowDecision, Any]:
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
    fields = type(entity)._fields()
    for name, value in decision.changes.items():
        if name == "state" or name not in fields:
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} cannot patch field {name!r}."
            )
        annotation = fields[name]
        try:
            value = _coerce(value, annotation)
        except (TypeError, ValueError) as error:
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} returned an invalid value for field {name!r}."
            ) from error
        if not _matches_type(value, annotation):
            raise InvalidFlowDecisionError(
                f"Flow {flow.name!r} returned an invalid value for field {name!r}."
            )
        setattr(entity, name, value)
    resolved_state = deepcopy(target_state)
    entity.__dict__["state"] = target_state
    await validate_invariants(entity, flow)
    if "state" not in entity.__dict__ or entity.__dict__["state"] != resolved_state:
        raise InvalidFlowDecisionError(
            f"Invariant for flow {flow.name!r} modified state directly."
        )

    return decision, target_state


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
