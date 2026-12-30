"""Compile composable work into a serializable dependency graph."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from fastlifecycle.domain.entity import JobDefinition
from fastlifecycle.domain.serialization import encode_json
from fastlifecycle.execution.process import Executable, Group


@dataclass(frozen=True, slots=True)
class PlannedJob:
    """One occurrence of a job and the expression supplying its input."""

    name: str
    version: str
    input_expression: dict[str, Any]
    dependencies: tuple[int, ...]


@dataclass(frozen=True, slots=True)
class Plan:
    """An immutable job graph and its output expression."""

    jobs: tuple[PlannedJob, ...]
    output_expression: dict[str, Any]

    def graph_json(self) -> str:
        return encode_json(
            [
                [job.name, job.version, job.input_expression, job.dependencies]
                for job in self.jobs
            ]
        )


def compile_plan(executable: Executable) -> Plan:
    """Flatten a nested composition, retaining ordered result expressions."""
    jobs: list[PlannedJob] = []

    def visit(node: Executable, expression: dict[str, Any]) -> dict[str, Any]:
        if isinstance(node, JobDefinition):
            index = len(jobs)
            jobs.append(
                PlannedJob(
                    node.name,
                    node.definition_version,
                    expression,
                    tuple(sorted(references(expression))),
                )
            )
            return {"job": index}
        if isinstance(node, Group) and node.kind == "sequence":
            for child in node.children:
                expression = visit(child, expression)
            return expression
        if isinstance(node, Group):
            outputs = [visit(child, expression) for child in node.children]
            if node.names:
                return {"named_parallel": dict(zip(node.names, outputs, strict=True))}
            return {"parallel": outputs}
        raise TypeError("Expected a job or group.")

    output = visit(executable, {"input": True})
    return Plan(tuple(jobs), output)


def references(expression: dict[str, Any]) -> set[int]:
    """Find all job results needed to evaluate an expression."""
    if "job" in expression:
        return {int(expression["job"])}
    if "parallel" in expression:
        return set().union(*(references(child) for child in expression["parallel"]))
    if "named_parallel" in expression:
        return set().union(
            *(references(child) for child in expression["named_parallel"].values())
        )
    return set()


def evaluate(expression: dict[str, Any], input: Any, results: dict[int, Any]) -> Any:
    """Resolve a compiled expression from persisted input and job results."""
    if "job" in expression:
        return results[int(expression["job"])]
    if "parallel" in expression:
        return [evaluate(child, input, results) for child in expression["parallel"]]
    if "named_parallel" in expression:
        return {
            name: evaluate(child, input, results)
            for name, child in expression["named_parallel"].items()
        }
    return input
