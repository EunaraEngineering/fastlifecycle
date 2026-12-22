"""Errors raised when a lifecycle command cannot be accepted."""

from __future__ import annotations


class FastLifecycleError(Exception):
    """Base class for all public FastLifecycle errors."""


class DirectJobExecutionError(FastLifecycleError):
    """A decorated job was called directly instead of by a runner."""


class FlowError(FastLifecycleError):
    """Base class for rejected flows."""


class FlowInputError(FlowError):
    """The arguments supplied to a flow do not match its signature."""


class InvalidStateError(FlowError):
    """A flow was attempted from a state it does not accept."""

    def __init__(
        self,
        *,
        entity_type: str,
        entity_id: str,
        flow: str,
        expected: tuple[object, ...],
        actual: object,
    ) -> None:
        super().__init__(
            f"Cannot dispatch flow {flow!r} for {entity_type} {entity_id!r}: "
            f"expected state {expected!r}, got {actual!r}."
        )


class EntityNotFoundError(FlowError):
    """An existing entity was required but not found."""


class EntityAlreadyExistsError(FlowError):
    """A creation flow was attempted for an existing entity."""


class InvariantError(FlowError):
    """An entity invariant did not hold after a flow."""


class InvalidFlowDecisionError(FlowError):
    """A flow handler returned an invalid decision or mutated state directly."""


class ConcurrentFlowError(FlowError):
    """The stored entity version changed before the flow was committed."""

    def __init__(
        self, *, entity_type: str, entity_id: str, expected: int, actual: int
    ) -> None:
        super().__init__(
            f"Concurrent flow for {entity_type} {entity_id!r}: expected version "
            f"{expected}, got {actual}."
        )


class IdempotencyConflictError(FlowError):
    """An idempotency key was reused for a different command."""


class StorageError(FastLifecycleError):
    """Base class for persistence and schema errors."""


class SchemaNotReadyError(StorageError):
    """The framework-owned SQLite schema has not been migrated."""


class UnsupportedSchemaError(StorageError):
    """The database was created by a newer FastLifecycle version."""


class ConfigurationError(FastLifecycleError):
    """Backend configuration is missing, invalid, or incompatible."""
