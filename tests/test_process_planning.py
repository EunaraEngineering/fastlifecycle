"""Tests for composing and compiling standalone job graphs."""

from pathlib import Path
from typing import Any

import pytest
from mypy.api import run as run_mypy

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


def test_sequence_type_checker_reports_incompatible_jobs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    project = Path(__file__).resolve().parents[1]
    monkeypatch.setenv("MYPYPATH", str(project / "src"))
    example = tmp_path / "sequence_example.py"
    source = """\
from fastlifecycle import job, parallel, sequence
from fastlifecycle.execution.process import Executable

@job
def increment(value: int) -> int:
    return value + 1

@job
async def stringify(value: int) -> str:
    return str(value)

@job
def parse(value: str) -> int:
    return int(value)

@job
def any_input(value: object) -> str:
    return str(value)

@job
def combine(values: list[int | str]) -> str:
    return str(values)

def dynamic(jobs: tuple[Executable, ...]) -> None:
    sequence(*jobs)
    sequence(increment, *jobs, parse)
    sequence(*jobs, stringify, increment)  # incompatible

sequence(increment)
sequence(increment, any_input)
sequence(increment, stringify, parse)
sequence(stringify, parse)
sequence(increment, parallel(increment, stringify))
sequence(parallel(increment, stringify), combine, parse)
sequence(increment, parse)  # incompatible
sequence(stringify, increment)  # incompatible
sequence(increment, stringify, increment)  # incompatible
sequence(increment, increment, increment, increment, parse)  # incompatible
sequence(*(increment, increment, increment, increment, parse))  # incompatible
group = sequence(increment, increment, increment, stringify)
sequence(group, increment)  # incompatible
sequence(stringify, parallel(increment, parse))  # incompatible
sequence(parallel(increment, stringify), parse)  # incompatible
"""
    prefix = "increment, " * 24
    source += f"sequence({prefix}increment)\nsequence({prefix}parse)  # incompatible\n"
    example.write_text(source)
    output, errors, status = run_mypy(
        [
            "--config-file",
            str(project / "pyproject.toml"),
            "--cache-dir",
            str(tmp_path / "mypy-cache"),
            "--no-pretty",
            str(example),
        ]
    )
    assert not errors
    assert status == 1
    expected = [
        number
        for number, line in enumerate(source.splitlines(), start=1)
        if line.endswith("# incompatible")
    ]
    diagnostics = [line for line in output.splitlines() if ": error: " in line]
    assert all("Sequence output" in line for line in diagnostics), output
    reported = [int(line.split(":")[1]) for line in diagnostics]
    assert reported == expected, output
