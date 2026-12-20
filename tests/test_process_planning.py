"""Tests for composing and compiling standalone job graphs."""

from typing import Any

import pytest

from fastlifecycle import job
from fastlifecycle.execution.planning import compile_plan, evaluate, references
from fastlifecycle.execution.process import Group, parallel, sequence


@job(name="first")
def first(value: int) -> int:
    return value + 1


@job(name="second")
def second(value: int) -> int:
    return value * 2


@job(name="third")
def third(value: list[int]) -> int:
    return sum(value)


def test_single_job_plan() -> None:
    plan = compile_plan(first)
    assert len(plan.jobs) == 1
    assert plan.jobs[0].dependencies == ()
    assert plan.jobs[0].input_expression == {"input": True}
    assert plan.output_expression == {"job": 0}


def test_nested_graph_tracks_dependencies_and_ordered_data() -> None:
    plan = compile_plan(sequence(parallel(first, sequence(second, first)), third))
    assert [item.dependencies for item in plan.jobs] == [(), (), (1,), (0, 2)]
    assert plan.jobs[3].input_expression == {"parallel": [{"job": 0}, {"job": 2}]}
    assert evaluate(plan.jobs[3].input_expression, 1, {0: 2, 2: 3}) == [2, 3]
    assert plan.output_expression == {"job": 3}


def test_parallel_outputs_and_root_input() -> None:
    plan = compile_plan(parallel(first, second))
    assert evaluate({"input": True}, 4, {}) == 4
    assert evaluate(plan.output_expression, 4, {0: 5, 1: 8}) == [5, 8]
    assert references({"parallel": [{"job": 1}, {"job": 1}]}) == {1}


def test_invalid_groups_and_executable() -> None:
    with pytest.raises(ValueError):
        sequence()
    with pytest.raises(ValueError):
        Group("unknown", (first,))
    invalid: Any = object()
    with pytest.raises(TypeError):
        parallel(invalid)
    with pytest.raises(TypeError):
        compile_plan(invalid)
