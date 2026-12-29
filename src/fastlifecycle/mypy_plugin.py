"""Check the connections in composed jobs with mypy."""

from collections.abc import Callable

# Initialize the plugin API before importing mypy's internal type helpers.
from mypy.plugin import FunctionContext, Plugin

# isort: split
from mypy.errorcodes import ARG_TYPE
from mypy.maptype import map_instance_to_supertype
from mypy.messages import format_type
from mypy.nodes import ARG_STAR, Expression
from mypy.subtypes import is_subtype
from mypy.typeops import make_simplified_union
from mypy.types import (
    AnyType,
    Instance,
    Parameters,
    TupleType,
    Type,
    TypeOfAny,
    UnionType,
    UnpackType,
    get_proper_type,
)

_UNKNOWN = AnyType(TypeOfAny.special_form)


def _arguments(ctx: FunctionContext) -> list[tuple[Type, Expression]]:
    steps: list[tuple[Type, Expression]] = []
    for value, kind, expression in zip(
        ctx.arg_types[0], ctx.arg_kinds[0], ctx.args[0], strict=True
    ):
        if kind != ARG_STAR:
            steps.append((value, expression))
            continue
        unpacked = get_proper_type(value)
        if isinstance(unpacked, TupleType):
            steps.extend(
                (
                    _UNKNOWN if isinstance(get_proper_type(item), UnpackType) else item,
                    expression,
                )
                for item in unpacked.items
            )
        else:
            # An iterable of unknown length can hide connections between steps.
            steps.append((_UNKNOWN, expression))
    return steps


def _awaited(result: Type) -> Type:
    value = get_proper_type(result)
    if isinstance(value, UnionType):
        return make_simplified_union([_awaited(item) for item in value.items])
    if isinstance(value, Instance):
        for base in value.type.mro:
            if base.fullname == "typing.Awaitable":
                return map_instance_to_supertype(value, base).args[0]
    return result


def _contract(step: Type) -> tuple[list[Type], Type]:
    value = get_proper_type(step)
    if isinstance(value, Instance):
        if value.type.fullname == "fastlifecycle.domain.entity.JobDefinition":
            params = get_proper_type(value.args[0])
            inputs = (
                params.arg_types[:1]
                if isinstance(params, Parameters)
                and params.arg_kinds
                and params.arg_kinds[0].is_positional()
                else []
            )
            return inputs, _awaited(value.args[1])
        if value.type.fullname == "fastlifecycle.execution.process.Group":
            group_inputs = get_proper_type(value.args[0])
            return (
                group_inputs.items if isinstance(group_inputs, TupleType) else [],
                value.args[1],
            )
    return [], _UNKNOWN


def _group(ctx: FunctionContext, inputs: list[Type], output: Type) -> Type:
    group = get_proper_type(ctx.default_return_type)
    assert isinstance(group, Instance)
    input_types = TupleType(
        inputs, ctx.api.named_generic_type("builtins.tuple", [_UNKNOWN])
    )
    return group.copy_modified(args=[input_types, output])


def _sequence(ctx: FunctionContext) -> Type:
    steps = _arguments(ctx)
    if not steps:
        return ctx.default_return_type
    first_inputs, output = _contract(steps[0][0])
    for step, expression in steps[1:]:
        inputs, result = _contract(step)
        for expected in inputs:
            if not is_subtype(output, expected, ignore_promotions=True):
                actual_type = format_type(output, ctx.api.options)
                expected_type = format_type(expected, ctx.api.options)
                ctx.api.fail(
                    f"Sequence output {actual_type} is incompatible with the next "
                    f"step's input {expected_type}",
                    expression,
                    code=ARG_TYPE,
                )
        output = result
    return _group(ctx, first_inputs, output)


def _parallel(ctx: FunctionContext) -> Type:
    inputs: list[Type] = []
    results: list[Type] = []
    for step, _ in _arguments(ctx):
        accepted, result = _contract(step)
        inputs.extend(accepted)
        results.append(result)
    output = ctx.api.named_generic_type(
        "builtins.list", [make_simplified_union(results) if results else _UNKNOWN]
    )
    return _group(ctx, inputs, output)


class _FastLifecyclePlugin(Plugin):
    def get_function_hook(
        self, fullname: str
    ) -> Callable[[FunctionContext], Type] | None:
        if fullname == "fastlifecycle.execution.process.sequence":
            return _sequence
        if fullname == "fastlifecycle.execution.process.parallel":
            return _parallel
        return None


def plugin(version: str) -> type[Plugin]:
    """Register the FastLifecycle mypy plugin."""
    return _FastLifecyclePlugin
