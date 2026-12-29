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
    names: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.kind not in {"sequence", "parallel"} or not self.children:
            raise ValueError("A group needs a valid kind and at least one child.")
        if not all(isinstance(item, (Group, JobDefinition)) for item in self.children):
            raise TypeError("Group children must be jobs or groups.")
        if self.names and (
            self.kind != "parallel"
            or len(self.names) != len(self.children)
            or len(set(self.names)) != len(self.names)
            or not all(self.names)
        ):
            raise ValueError("Named parallel branches need unique, non-empty names.")


Executable = JobDefinition[..., Any] | Group[Any, Any]


def sequence(*children: Executable) -> Group[Any, Any]:
    """Pass each child's result to the next child."""
    return Group("sequence", children)


def parallel(*children: Executable, **branches: Executable) -> Group[Any, Any]:
    """Pass the input to every child and collect results by position or name."""
    if branches:
        if children:
            raise TypeError("Pass parallel branches by position or by name.")
        names = tuple(sorted(branches))
        return Group("parallel", tuple(branches[name] for name in names), names)
    return Group("parallel", children)
