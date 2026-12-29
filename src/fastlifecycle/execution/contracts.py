"""Validate declared job connections without running handlers."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Coroutine
from types import UnionType
from typing import (
    TYPE_CHECKING,
    Any,
    Literal,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
)

from fastlifecycle.domain.entity import FlowDecision, _matches_type
from fastlifecycle.domain.errors import InvalidFlowDecisionError

if TYPE_CHECKING:
    from collections.abc import Callable

    from fastlifecycle.domain.entity import JobDefinition
    from fastlifecycle.execution.planning import Plan

_JSON_TYPES: tuple[type[object], ...] = (type(None), bool, int, float, str, list, dict)


def _known_json_types(annotation: object) -> set[type[object]] | None:
    """Identify outer JSON types without guessing how other annotations persist."""
    origin = get_origin(annotation)
    if origin in (Union, UnionType):
        types: set[type[object]] = set()
        for option in get_args(annotation):
            option_types = _known_json_types(option)
            if option_types is None:
                return None
            types.update(option_types)
        return types
    if origin is Literal:
        literal_types = {type(value) for value in get_args(annotation)}
        return literal_types if literal_types.issubset(_JSON_TYPES) else None
    if is_typeddict(annotation):
        return {dict}
    kind = origin or annotation
    return next(({candidate} for candidate in _JSON_TYPES if kind is candidate), None)


def types_disjoint(output: object, expected: object) -> bool:
    """Check for incompatible JSON types, deferring uncertain cases to workers."""
    if get_origin(output) is Literal and get_origin(expected) is Literal:
        return not any(_matches_type(value, expected) for value in get_args(output))
    outputs = _known_json_types(output)
    inputs = _known_json_types(expected)
    if outputs is None or inputs is None:
        return False
    # Either annotation may admit a narrower value such as bool under int.
    return not any(
        issubclass(produced, accepted) or issubclass(accepted, produced)
        for produced in outputs
        for accepted in inputs
    )


def result_annotation(function: Callable[..., object], annotation: object) -> object:
    if not inspect.iscoroutinefunction(function) and get_origin(annotation) in (
        Awaitable,
        Coroutine,
    ):
        return get_args(annotation)[-1]
    return annotation


def _allows_decision(annotation: object) -> bool:
    if annotation is Any:
        return True
    if get_origin(annotation) in (Union, UnionType):
        return any(_allows_decision(option) for option in get_args(annotation))
    return isinstance(annotation, type) and (
        FlowDecision in annotation.__mro__ or annotation in FlowDecision.__mro__
    )


def _input_problem(
    expression: dict[str, Any], expected: object, outputs: list[object], initial: object
) -> str | None:
    if "input" in expression or "job" in expression:
        actual = initial if "input" in expression else outputs[expression["job"]]
        if types_disjoint(actual, expected):
            return f"receives {inspect.formatannotation(actual)}"
        return None

    origin = get_origin(expected)
    if origin in (Union, UnionType):
        alternatives = [
            _input_problem(expression, option, outputs, initial)
            for option in get_args(expected)
        ]
        return None if None in alternatives else alternatives[0]

    if "parallel" in expression:
        if types_disjoint(list, expected):
            return "receives a parallel list"
        if origin is list:
            item_type = get_args(expected)[0]
            for index, child in enumerate(expression["parallel"], start=1):
                problem = _input_problem(child, item_type, outputs, initial)
                if problem is not None:
                    return f"parallel branch {index} {problem}"
        return None

    branches: dict[str, dict[str, Any]] = expression["named_parallel"]
    if types_disjoint(dict, expected):
        return "receives a named parallel dictionary"
    if is_typeddict(expected):
        fields = get_type_hints(expected)
        required: frozenset[str] = getattr(expected, "__required_keys__", frozenset())
        missing = required - branches.keys()
        extra = branches.keys() - fields.keys()
        if missing or extra:
            problems = []
            if missing:
                problems.append(f"missing branches {', '.join(sorted(missing))}")
            if extra:
                problems.append(f"unexpected branches {', '.join(sorted(extra))}")
            return "has " + " and ".join(problems)
    elif origin is dict:
        key_type, value_type = get_args(expected)
        for name in branches:
            if not _matches_type(name, key_type):
                return f"receives incompatible branch key {name!r}"
        fields = dict.fromkeys(branches, value_type)
    else:
        return None
    for name, child in branches.items():
        problem = _input_problem(child, fields[name], outputs, initial)
        if problem is not None:
            return f"branch {name!r} {problem}"
    return None


def validate_declared_dag(
    plan: Plan, definitions: tuple[JobDefinition[..., Any], ...], initial: object
) -> None:
    if "job" not in plan.output_expression:
        raise InvalidFlowDecisionError("A flow DAG must end in a single job.")
    terminal = plan.output_expression["job"]
    hints = [get_type_hints(job._function) for job in definitions]
    outputs = [
        result_annotation(job._function, annotations.get("return", Any))
        for job, annotations in zip(definitions, hints, strict=True)
    ]
    if not _allows_decision(outputs[terminal]):
        raise InvalidFlowDecisionError(
            f"Final job {definitions[terminal].name!r} must return FlowDecision."
        )
    for index, annotation in enumerate(outputs):
        if (
            index != terminal
            and isinstance(annotation, type)
            and FlowDecision in annotation.__mro__
        ):
            raise InvalidFlowDecisionError(
                f"Only the final DAG job may return FlowDecision. "
                f"Job {definitions[index].name!r} is not the final job."
            )
    for step, definition, job_hints in zip(plan.jobs, definitions, hints, strict=True):
        parameter = next(iter(definition._signature.parameters))
        expected = job_hints.get(parameter, Any)
        problem = _input_problem(step.input_expression, expected, outputs, initial)
        if problem is not None:
            raise TypeError(
                f"Job {definition.name!r} input {parameter!r} {problem}. "
                f"Expected {inspect.formatannotation(expected)}."
            )
