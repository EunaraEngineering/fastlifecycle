"""Serializable definitions for deployment checks and DAG execution routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from inspect import Parameter, Signature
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

from fastlifecycle.domain.serialization import encode_json

from .contracts import result_annotation

if TYPE_CHECKING:
    from fastlifecycle.domain.entity import Flow, JobDefinition

    from .planning import Plan


def _type_contract(annotation: object, parents: tuple[object, ...] = ()) -> object:
    if annotation is Any or annotation is Signature.empty:
        return {"type": "any"}
    if is_typeddict(annotation):
        if annotation in parents:
            return {"recursive": parents.index(annotation)}
        required = set(getattr(annotation, "__required_keys__", ()))
        for name, field in get_type_hints(annotation, include_extras=True).items():
            qualifier = getattr(get_origin(field), "__qualname__", None)
            if qualifier == "Required":
                required.add(name)
            elif qualifier == "NotRequired":
                required.discard(name)
        return {
            "typed_dict": {
                name: {
                    "required": name in required,
                    "type": _type_contract(field, (*parents, annotation)),
                }
                for name, field in get_type_hints(annotation).items()
            }
        }
    origin = get_origin(annotation)
    if origin is Literal:
        return {
            "literal": sorted(
                map(_value_contract, get_args(annotation)), key=encode_json
            )
        }
    if origin in (Union, UnionType):
        return {
            "union": sorted(
                (_type_contract(item, parents) for item in get_args(annotation)),
                key=encode_json,
            )
        }
    if origin is not None:
        return {
            "origin": _type_contract(origin, parents),
            "arguments": [
                _type_contract(item, parents) for item in get_args(annotation)
            ],
        }
    if isinstance(annotation, type):
        name = f"{annotation.__module__}.{annotation.__qualname__}"
        if issubclass(annotation, Enum):
            return {
                "type": name,
                "members": {
                    key: member.value for key, member in annotation.__members__.items()
                },
            }
        return {"type": name}
    return {"annotation": str(annotation)}


def _value_contract(value: object) -> dict[str, object]:
    return {"type": _type_contract(type(value)), "value": value}


def _parameters(
    parameters: tuple[Parameter, ...], hints: dict[str, Any]
) -> list[dict[str, object]]:
    return [
        {
            "name": parameter.name,
            "kind": parameter.kind.name,
            "type": _type_contract(hints.get(parameter.name, Any)),
            **(
                {}
                if parameter.default is Parameter.empty
                else {"default": _value_contract(parameter.default)}
            ),
        }
        for parameter in parameters
    ]


@dataclass(frozen=True, slots=True)
class JobContract:
    name: str
    version: str
    contract_json: str

    @classmethod
    def describe(cls, job: JobDefinition[..., Any]) -> JobContract:
        hints = get_type_hints(job._function)
        return cls(
            job.name,
            job.definition_version,
            encode_json(
                {
                    "parameters": _parameters(
                        tuple(job._signature.parameters.values()), hints
                    ),
                    "return": _type_contract(
                        result_annotation(job._function, hints.get("return", Any))
                    ),
                }
            ),
        )


def flow_contract(flow: Flow) -> str:
    return encode_json(
        {
            "parameters": _parameters(
                tuple(flow.signature.parameters.values())[1:], flow.input_hints
            ),
            "return": _type_contract(
                result_annotation(flow._function, flow.input_hints.get("return", Any))
            ),
            "creation": flow.is_creation,
            "sources": sorted(state.value for state in flow.sources),
        }
    )


@dataclass(frozen=True, slots=True)
class DagRevision:
    entity_type: str
    flow: str
    flow_version: str
    graph_json: str
    output_json: str
    flow_contract_json: str
    replaces: str | None = field(default=None, compare=False)

    @classmethod
    def describe(
        cls,
        plan: Plan,
        *,
        key: tuple[str, str, str] = ("", "", ""),
        flow: Flow | None = None,
    ) -> DagRevision:
        return cls(
            *key,
            plan.graph_json(),
            encode_json(plan.output_expression),
            "null" if flow is None else flow_contract(flow),
            None if flow is None else flow._replaces,
        )
