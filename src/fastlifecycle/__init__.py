"""Public API for FastLifecycle."""

from typing import TYPE_CHECKING, Any

from .application import DispatchResult, FastLifecycle, HistoryRecord
from .configuration import lifecycle_from_environment, redact
from .domain import (
    ConcurrentTriggerError,
    ConfigurationError,
    DirectJobExecutionError,
    Entity,
    FastLifecycleError,
    GuardRejectedError,
    IdempotencyConflictError,
    InvalidStateError,
    InvalidTriggerDecisionError,
    InvariantError,
    SchemaNotReadyError,
    Trigger,
    TriggerDecision,
    TriggerError,
    TriggerInputError,
    UnsupportedSchemaError,
    invariant,
    job,
    stay,
    transition_to,
    trigger,
)
from .execution import LocalExecution
from .execution.process import parallel, sequence
from .execution.scheduler import (
    LeaseLostError,
    ProcessExecution,
    ProcessFailedError,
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
    "ConcurrentTriggerError",
    "ConfigurationError",
    "DirectJobExecutionError",
    "DispatchResult",
    "Entity",
    "FastLifecycle",
    "FastLifecycleError",
    "GuardRejectedError",
    "HistoryRecord",
    "IdempotencyConflictError",
    "InvalidStateError",
    "InvalidTriggerDecisionError",
    "InvariantError",
    "LeaseLostError",
    "LocalExecution",
    "ProcessExecution",
    "ProcessFailedError",
    "SQLiteSettings",
    "SQLiteStorage",
    "Scheduler",
    "SchemaNotReadyError",
    "Trigger",
    "TriggerDecision",
    "TriggerError",
    "TriggerInputError",
    "UnsupportedSchemaError",
    "Worker",
    "__version__",
    "invariant",
    "job",
    "lifecycle_from_environment",
    "parallel",
    "redact",
    "sequence",
    "stay",
    "transition_to",
    "trigger",
)

__version__ = "0.1.0"
