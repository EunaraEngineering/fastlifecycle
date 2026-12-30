"""Typed entity primitives and flow-driven lifecycle validation."""

from __future__ import annotations

import inspect
import types
from collections.abc import Awaitable, Callable, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
from enum import Enum
from threading import Lock
from typing import (
    TYPE_CHECKING,
    Any,
    ClassVar,
    Generic,
    Literal,
    NoReturn,
    ParamSpec,
    TypeVar,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
    overload,
)
from weakref import WeakValueDictionary

from .errors import (
    DirectJobExecutionError,
    FlowInputError,
    InvalidFlowDecisionError,
    InvariantError,
)
from .serialization import decode_json, encode_json

if TYPE_CHECKING:
    from fastlifecycle.execution.process import Executable

Invariant = Callable[..., bool | Awaitable[bool]]
EntityType = TypeVar("EntityType", bound="Entity")
JobParams = ParamSpec("JobParams")
JobReturn = TypeVar("JobReturn")

_definition_lock = Lock()
_job_definitions: WeakValueDictionary[int, JobDefinition[..., Any]] = (
    WeakValueDictionary()
)
_flow_definitions: WeakValueDictionary[int, Flow] = WeakValueDictionary()


def _loaded_jobs() -> list[JobDefinition[..., Any]]:
    with _definition_lock:
        return list(_job_definitions.values())


def _loaded_flows() -> list[Flow]:
    with _definition_lock:
        return list(_flow_definitions.values())


class State(str, Enum):
    """Base class for the states declared by an entity lifecycle."""


@dataclass(frozen=True, slots=True)
class FlowDecision:
    """The explicit business outcome produced by one accepted flow."""

    outcome: str
    result: Any = None
    target_state: object | None = None
    jobs: tuple[Job, ...] = ()
    changes: dict[str, object] = field(default_factory=dict)

    @property
    def state_changed(self) -> bool:
        """Whether the decision requests a state change."""
        return self.target_state is not None


@dataclass(frozen=True, slots=True)
class Job:
    """An experimental, versioned description of work to perform later."""

    name: str
    definition_version: str
    payload: dict[str, Any]

    def __post_init__(self) -> None:
        if not self.name or not self.definition_version:
            raise ValueError("Job name and definition version must be non-empty.")


class JobDefinition(Generic[JobParams, JobReturn]):
    """A job description factory and its persisted identity."""

    def __init__(
        self, function: Callable[JobParams, JobReturn], *, name: str, version: str
    ) -> None:
        if not name or not version:
            raise ValueError("Job name and definition version must be non-empty.")
        self._function = function
        self.name = name
        self.definition_version = version
        self._signature = inspect.signature(function)
        for parameter in self._signature.parameters.values():
            if parameter.kind in (parameter.POSITIONAL_ONLY, parameter.VAR_POSITIONAL):
                raise TypeError(
                    "Job handlers cannot have positional-only or *args parameters."
                )

        with _definition_lock:
            _job_definitions[id(self)] = self

    def __call__(self, *args: JobParams.args, **kwargs: JobParams.kwargs) -> NoReturn:
        raise DirectJobExecutionError(
            f"Cannot execute job {self.name!r} directly; use its enqueue(...) "
            "method in a flow and execute it with a job runner."
        )

    def enqueue(self, *args: JobParams.args, **kwargs: JobParams.kwargs) -> Job:
        """Describe work without executing it; arguments must be JSON-compatible."""
        bound = self._signature.bind(*args, **kwargs)
        hints = get_type_hints(self._function)
        payload: dict[str, Any] = {}
        for name, value in bound.arguments.items():
            parameter = self._signature.parameters[name]
            if parameter.kind is parameter.VAR_KEYWORD:
                payload.update(value)
            else:
                if not _matches_type(value, hints.get(name, parameter.annotation)):
                    raise TypeError(f"Invalid value for job argument {name!r}.")
                payload[name] = value
        persisted_payload: dict[str, Any] = decode_json(encode_json(payload))
        restored = self._signature.bind(**persisted_payload)
        for name, value in restored.arguments.items():
            parameter = self._signature.parameters[name]
            if parameter.kind is parameter.VAR_KEYWORD:
                continue
            if not _matches_type(value, hints.get(name, parameter.annotation)):
                raise TypeError(
                    f"Job argument {name!r} is incompatible with its handler "
                    "after JSON serialization."
                )
        return Job(self.name, self.definition_version, persisted_payload)


@overload
def job(
    function: Callable[JobParams, JobReturn], /
) -> JobDefinition[JobParams, JobReturn]: ...


@overload
def job(
    *, name: str | None = None, version: str = "1"
) -> Callable[
    [Callable[JobParams, JobReturn]], JobDefinition[JobParams, JobReturn]
]: ...


def job(
    function: Callable[JobParams, JobReturn] | None = None,
    /,
    *,
    name: str | None = None,
    version: str = "1",
) -> (
    JobDefinition[JobParams, JobReturn]
    | Callable[[Callable[JobParams, JobReturn]], JobDefinition[JobParams, JobReturn]]
):
    """Declare a job with an optional stable name and payload contract version."""

    def decorate(
        callback: Callable[JobParams, JobReturn],
    ) -> JobDefinition[JobParams, JobReturn]:
        identity = (
            name
            if name is not None
            else f"{callback.__module__}.{callback.__qualname__}"
        )
        return JobDefinition(callback, name=identity, version=version)

    return decorate if function is None else decorate(function)


def transition_to(
    target_state: object,
    *,
    outcome: str,
    result: Any = None,
    jobs: tuple[Job, ...] = (),
    changes: dict[str, object] | None = None,
) -> FlowDecision:
    """Return a decision that moves the entity to ``target_state``."""
    return FlowDecision(
        outcome=outcome,
        result=result,
        target_state=target_state,
        jobs=jobs,
        changes=dict(changes or {}),
    )


def stay(
    *,
    outcome: str,
    result: Any = None,
    jobs: tuple[Job, ...] = (),
    changes: dict[str, object] | None = None,
) -> FlowDecision:
    """Return an accepted flow decision that leaves the state unchanged."""
    return FlowDecision(
        outcome=outcome,
        result=result,
        jobs=jobs,
        changes=dict(changes or {}),
    )


def _type_name(annotation: object) -> str:
    return getattr(annotation, "__name__", repr(annotation))


def _matches_type(value: object, annotation: object) -> bool:
    """Provide pragmatic runtime checks for flow input annotations."""
    if annotation is Any or annotation is inspect.Signature.empty:
        return True
    if annotation is None or annotation is type(None):
        return value is None
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        return any(_matches_type(value, option) for option in get_args(annotation))
    if origin is Literal:
        return any(
            type(value) is type(option) and value == option
            for option in get_args(annotation)
        )
    if is_typeddict(annotation):
        if not isinstance(value, dict):
            return False
        hints = get_type_hints(annotation)
        required: frozenset[str] = getattr(annotation, "__required_keys__", frozenset())
        return required <= value.keys() and all(
            name in hints and _matches_type(item, hints[name])
            for name, item in value.items()
        )
    if origin is list:
        return isinstance(value, list) and all(
            _matches_type(item, get_args(annotation)[0]) for item in value
        )
    if origin is dict:
        args = get_args(annotation)
        return isinstance(value, dict) and all(
            _matches_type(key, args[0]) and _matches_type(item, args[1])
            for key, item in value.items()
        )
    if origin is tuple:
        return isinstance(value, tuple)
    if isinstance(annotation, type):
        return isinstance(value, annotation)
    return True


def _field_annotations(entity_type: type[Entity]) -> dict[str, object]:
    fields: dict[str, object] = {}
    for base in reversed(entity_type.__mro__):
        if not issubclass(base, Entity):
            continue
        try:
            annotations = get_type_hints(base)
        except (NameError, TypeError):
            annotations = getattr(base, "__annotations__", {})
        for name, annotation in annotations.items():
            if get_origin(annotation) is ClassVar or name.startswith("_"):
                continue
            fields[name] = annotation
    return fields


def _coerce(value: object, annotation: object) -> object:
    """Restore enum values after JSON round-tripping entity state."""
    origin = get_origin(annotation)
    if origin in (Union, types.UnionType):
        for option in get_args(annotation):
            try:
                return _coerce(value, option)
            except (TypeError, ValueError):
                continue
        return value
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        return annotation(value)
    return value


class Entity:
    """Base class for persistent lifecycle entities."""

    _entity_id: str | None

    def __setattr__(self, name: str, value: object) -> None:
        if name == "state" and "state" in self.__dict__:
            raise InvalidFlowDecisionError(
                f"{type(self).__name__} {self.__dict__.get('_entity_id')!r} "
                "modified state directly; "
                "dispatch a flow that returns transition_to(...) instead."
            )
        super().__setattr__(name, value)

    def __delattr__(self, name: str) -> None:
        if name == "state":
            raise InvalidFlowDecisionError(
                f"Cannot delete state from {type(self).__name__}; "
                "dispatch a flow that returns transition_to(...) instead."
            )
        super().__delattr__(name)

    def __init__(self, **values: object) -> None:
        fields = _field_annotations(type(self))
        if "state" not in fields:
            raise TypeError(f"{type(self).__name__} must declare a state field.")
        state_type = fields["state"]
        if (
            not isinstance(state_type, type)
            or state_type is State
            or not issubclass(state_type, State)
        ):
            raise TypeError(
                f"{type(self).__name__}.state must be annotated with a State enum."
            )
        unknown = set(values).difference(fields)
        if unknown:
            names = ", ".join(sorted(unknown))
            raise TypeError(f"Unknown fields for {type(self).__name__}: {names}")
        for name, annotation in fields.items():
            if name in values:
                value = values[name]
            elif hasattr(type(self), name):
                value = deepcopy(getattr(type(self), name))
            else:
                raise TypeError(
                    f"Missing required field {name!r} for {type(self).__name__}"
                )
            if not _matches_type(value, annotation):
                raise TypeError(
                    f"Field {name!r} for {type(self).__name__} must be "
                    f"{_type_name(annotation)}, got {type(value).__name__}."
                )
            setattr(self, name, value)
        self._entity_id = None

    @classmethod
    def _fields(cls) -> dict[str, object]:
        return _field_annotations(cls)

    def _persistent_values(self) -> dict[str, object]:
        return {name: getattr(self, name) for name in self._fields()}

    @classmethod
    def _from_persistent_values(
        cls: type[EntityType], values: dict[str, object], *, entity_id: str
    ) -> EntityType:
        restored = {
            name: _coerce(value, cls._fields()[name]) for name, value in values.items()
        }
        entity = cls(**restored)
        entity._entity_id = entity_id
        return entity

    @property
    def entity_id(self) -> str | None:
        """Identifier attached by a lifecycle dispatch or lookup."""
        return self._entity_id


class Flow:
    """A lifecycle flow with an inline decision or a fixed job graph."""

    def __init__(
        self,
        function: Callable[..., object],
        *,
        from_states: Sequence[State] | None = None,
        is_creation: bool = False,
        version: str = "1",
        dag: Executable | None = None,
        replaces: str | None = None,
    ) -> None:
        if is_creation and from_states:
            raise ValueError("A creation flow cannot specify from_states.")
        if replaces is not None and (
            dag is None or not isinstance(replaces, str) or not replaces.strip()
        ):
            raise ValueError("A flow rename requires a DAG and a previous flow name.")
        self._function = function
        self._dag = dag
        self._replaces = replaces
        self.name = function.__name__
        self.sources = tuple(from_states or ())
        self.is_creation = is_creation
        if not isinstance(version, str) or not version:
            raise ValueError("Flow version must be a non-empty string.")
        self.definition_version = version
        self.owner: type[Entity] | None = None
        self.signature = inspect.signature(function)
        self.input_hints = get_type_hints(function)

    def __set_name__(self, owner: type[Entity], name: str) -> None:
        self.owner = owner
        self.name = name
        with _definition_lock:
            _flow_definitions[id(self)] = self

    @overload
    def __get__(self, instance: None, owner: type[Entity]) -> Flow: ...

    @overload
    def __get__(
        self, instance: Entity, owner: type[Entity]
    ) -> Callable[..., object]: ...

    def __get__(
        self, instance: Entity | None, owner: type[Entity]
    ) -> Flow | Callable[..., object]:
        if instance is None:
            return self
        raise FlowInputError(
            f"Cannot call flow {self.name!r} directly on "
            f"{type(instance).__name__} {instance.entity_id!r}; use "
            f"lifecycle.dispatch({type(instance).__name__}.{self.name}, "
            "entity_id=..., idempotency_key=..., ...)."
        )

    def __set__(self, instance: Entity, value: object) -> None:
        raise FlowInputError(
            f"Cannot replace flow {self.name!r} on {type(instance).__name__}."
        )

    def __delete__(self, instance: Entity) -> None:
        raise FlowInputError(
            f"Cannot delete flow {self.name!r} on {type(instance).__name__}."
        )

    def validate_arguments(self, values: dict[str, object]) -> None:
        try:
            bound = self.signature.bind(None, **values)
        except TypeError as error:
            raise FlowInputError(
                f"Invalid input for flow {self.name!r}: {error}"
            ) from error
        for name, value in bound.arguments.items():
            if name == "self":
                continue
            annotation = self.input_hints.get(
                name, self.signature.parameters[name].annotation
            )
            if not _matches_type(value, annotation):
                raise FlowInputError(
                    f"Invalid input {name!r} for flow {self.name!r}: expected "
                    f"{_type_name(annotation)}, got {type(value).__name__}."
                )


@overload
def flow(function: Callable[..., object]) -> Flow: ...


@overload
def flow(
    *,
    from_states: Sequence[State] | None = None,
    is_creation: bool = False,
    version: str = "1",
    dag: Executable | None = None,
    replaces: str | None = None,
) -> Callable[[Callable[..., object]], Flow]:
    """Declare a publicly dispatchable lifecycle flow."""


def flow(
    function: Callable[..., object] | None = None,
    *,
    from_states: Sequence[State] | None = None,
    is_creation: bool = False,
    version: str = "1",
    dag: Executable | None = None,
    replaces: str | None = None,
) -> Flow | Callable[[Callable[..., object]], Flow]:
    """Declare a flow handler or an input builder for a fixed DAG."""

    def decorate(decorated: Callable[..., object]) -> Flow:
        return Flow(
            decorated,
            from_states=from_states,
            is_creation=is_creation,
            version=version,
            dag=dag,
            replaces=replaces,
        )

    return decorate if function is None else decorate(function)


def invariant(function: Invariant) -> Invariant:
    """Mark an entity method as an invariant checked after every flow."""
    function.__dict__["__fastlifecycle_invariant__"] = True
    return function


async def call_validation(callback: Invariant, entity: Entity) -> bool:
    """Invoke an invariant whether it expects ``self`` or no argument."""
    signature = inspect.signature(callback)
    required = [
        parameter
        for parameter in signature.parameters.values()
        if parameter.default is inspect.Signature.empty
        and parameter.kind
        in (parameter.POSITIONAL_ONLY, parameter.POSITIONAL_OR_KEYWORD)
    ]
    value = callback(entity) if required else callback()
    if inspect.isawaitable(value):
        value = await value
    return bool(value)


async def validate_invariants(entity: Entity, flow_def: Flow) -> None:
    for base in type(entity).__mro__:
        for callback in vars(base).values():
            if getattr(callback, "__fastlifecycle_invariant__", False):
                bound = callback.__get__(entity, type(entity))
                if not await call_validation(bound, entity):
                    raise InvariantError(
                        f"Invariant {callback.__name__!r} failed after flow "
                        f"{flow_def.name!r} for {type(entity).__name__} "
                        f"{entity.entity_id!r}."
                    )
