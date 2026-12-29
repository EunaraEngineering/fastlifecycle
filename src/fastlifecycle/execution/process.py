"""Composable descriptions of independently scheduled work.

These descriptions do not execute handlers or write to storage.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from fastlifecycle.domain.entity import JobDefinition

_Inputs = TypeVar("_Inputs", covariant=True)
_Output = TypeVar("_Output", covariant=True)


@dataclass(frozen=True, slots=True)
class Group(Generic[_Inputs, _Output]):
    """An immutable ordered sequence or parallel collection of executables."""

    kind: str
    children: tuple[Executable, ...]

    def __post_init__(self) -> None:
        if self.kind not in {"sequence", "parallel"} or not self.children:
            raise ValueError("A group needs a valid kind and at least one child.")
        if not all(isinstance(item, (Group, JobDefinition)) for item in self.children):
            raise TypeError("Group children must be jobs or groups.")


Executable = JobDefinition[..., Any] | Group[Any, Any]


def sequence(*children: Executable) -> Group[Any, Any]:
    """Pass each child's result to the next child."""
    return Group("sequence", children)


def parallel(*children: Executable) -> Group[Any, Any]:
    """Pass the input to every child and collect results in declaration order."""
    return Group("parallel", children)
