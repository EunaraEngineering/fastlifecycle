"""Public API for FastLifecycle."""

from typing import TYPE_CHECKING, Any

from .application import DispatchResult, FastLifecycle, HistoryRecord
from .application.flow_dag import FlowCoordinator, FlowExecution
from .configuration import lifecycle_from_environment, redact
from .domain import (
    ConcurrentFlowError,
    ConfigurationError,
    DirectJobExecutionError,
    Entity,
    EntityAlreadyExistsError,
    EntityNotFoundError,
    FastLifecycleError,
    Flow,
    FlowDecision,
    FlowError,
    FlowInputError,
    IdempotencyConflictError,
    InvalidFlowDecisionError,
    InvalidStateError,
    InvariantError,
    SchemaNotReadyError,
    State,
    UnsupportedSchemaError,
    flow,
    invariant,
    job,
    stay,
    transition_to,
)
from .execution import LocalExecution
from .execution.flow_plan import FlowPlan
from .execution.process import parallel, sequence
from .execution.scheduler import (
    LeaseLostError,
    ProcessAttempt,
    ProcessExecution,
    ProcessFailedError,
    ProcessJob,
    ProcessResolution,
    Scheduler,
    Worker,
)

if TYPE_CHECKING:
    from .persistence.sqlite import SCHEMA_VERSION, SQLiteSettings, SQLiteStorage


def __getattr__(name: str) -> Any:
    """Load the SQLite compatibility exports only when explicitly requested."""
    if name in {"SCHEMA_VERSION", "SQLiteSettings", "SQLiteStorage"}:
        from .persistence import sqlite

        return getattr(sqlite, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


__all__ = (
    "SCHEMA_VERSION",
    "ConcurrentFlowError",
    "ConfigurationError",
    "DirectJobExecutionError",
    "DispatchResult",
    "Entity",
    "EntityAlreadyExistsError",
    "EntityNotFoundError",
    "FastLifecycle",
    "FastLifecycleError",
    "Flow",
    "FlowCoordinator",
    "FlowDecision",
    "FlowError",
    "FlowExecution",
    "FlowInputError",
    "FlowPlan",
    "HistoryRecord",
    "IdempotencyConflictError",
    "InvalidFlowDecisionError",
    "InvalidStateError",
    "InvariantError",
    "LeaseLostError",
    "LocalExecution",
    "ProcessAttempt",
    "ProcessExecution",
    "ProcessFailedError",
    "ProcessJob",
    "ProcessResolution",
    "SQLiteSettings",
    "SQLiteStorage",
    "Scheduler",
    "SchemaNotReadyError",
    "State",
    "UnsupportedSchemaError",
    "Worker",
    "__version__",
    "flow",
    "invariant",
    "job",
    "lifecycle_from_environment",
    "parallel",
    "redact",
    "sequence",
    "stay",
    "transition_to",
)

__version__ = "0.1.0"
