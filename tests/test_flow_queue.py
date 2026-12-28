"""Conservative per-entity command serialization on real SQLite databases."""

import asyncio
import runpy
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, cast

import pytest
from flow_support import dispatch_and_wait, serving

from fastlifecycle import (
    Entity,
    FastLifecycle,
    FlowError,
    FlowInputError,
    IdempotencyConflictError,
    State,
    flow,
    stay,
)
from fastlifecycle.persistence.sqlite import SQLiteStorage


class QueueState(State):
    READY = "ready"


class QueueEntity(Entity):
    state: QueueState = QueueState.READY
    calls: int = 0

    @flow(is_creation=True)
    def create(self) -> object:
        return stay(outcome="created")

    @flow
    async def run(self, name: str) -> object:
        if name == "fail":
            raise RuntimeError("external result unknown")
        self.calls += 1
        return stay(outcome=name)


def test_uncertain_flow_blocks_until_audited_resolution(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    entity_type = f"{QueueEntity.__module__}.{QueueEntity.__qualname__}"

    async def scenario() -> None:
        await dispatch_and_wait(
            lifecycle, QueueEntity.create, entity_id="one", idempotency_key="create"
        )
        with pytest.raises(FlowError, match="external result unknown"):
            await dispatch_and_wait(
                lifecycle,
                QueueEntity.run,
                entity_id="one",
                idempotency_key="bad",
                name="fail",
            )
        with pytest.raises(FlowError, match="uncertain"):
            await dispatch_and_wait(
                lifecycle,
                QueueEntity.run,
                entity_id="one",
                idempotency_key="bad",
                name="fail",
            )
        waiting = await lifecycle.dispatch(
            QueueEntity.run, entity_id="one", idempotency_key="next", name="next"
        )
        assert (await waiting.status())[0] == "pending"
        commands = storage.flows_for_entity(entity_type=entity_type, entity_id="one")
        assert [record.status for record in commands] == [
            "completed",
            "uncertain",
            "pending",
        ]
        assert commands[1].inputs == {"name": "fail"}
        storage.resolve_interrupted_flow(
            command_id=commands[1].id, actor="oncall", reason="reconciled"
        )
        async with serving(lifecycle):
            assert (await asyncio.wait_for(waiting.wait(), 2)).outcome == "next"
        assert [
            record.status
            for record in storage.flows_for_entity(
                entity_type=entity_type, entity_id="one"
            )
        ] == ["completed", "failed", "completed"]

    asyncio.run(scenario())
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT actor, reason, resolution FROM fastlifecycle_flow_resolutions"
        ).fetchall() == [("oncall", "reconciled", "failed")]
        assert connection.execute(
            "SELECT duplicate FROM fastlifecycle_flow_invocations ORDER BY id"
        ).fetchall() == [(0,), (0,), (1,), (0,)]


def test_different_entities_can_run_together(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)

    async def scenario() -> None:
        both_started = asyncio.Event()
        calls = 0

        class ParallelEntity(Entity):
            state: QueueState = QueueState.READY

            @flow(is_creation=True)
            async def create(self) -> object:
                nonlocal calls
                calls += 1
                if calls == 2:
                    both_started.set()
                await both_started.wait()
                return stay(outcome="created")

        async with serving(lifecycle):
            a = await lifecycle.dispatch(
                ParallelEntity.create, entity_id="a", idempotency_key="a"
            )
            b = await lifecycle.dispatch(
                ParallelEntity.create, entity_id="b", idempotency_key="b"
            )
            results = await asyncio.wait_for(asyncio.gather(a.wait(), b.wait()), 2)
        assert len(results) == 2

    asyncio.run(scenario())


def test_interrupted_process_leaves_entity_blocked(tmp_path: Path) -> None:
    path = tmp_path / "crash.db"
    marker = tmp_path / "started"
    storage = SQLiteStorage(path)
    storage.migrate()
    script = """
import asyncio, pathlib, sys
from fastlifecycle import Entity, FastLifecycle, State, flow, stay
from fastlifecycle.persistence.sqlite import SQLiteStorage
class Status(State):
    READY = "ready"
class CrashEntity(Entity):
    state: Status = Status.READY
    @flow(is_creation=True)
    async def create(self):
        pathlib.Path(sys.argv[2]).write_text("started")
        await asyncio.Event().wait()
        return stay(outcome="created")
async def main():
    lifecycle = FastLifecycle(SQLiteStorage(sys.argv[1]))
    await lifecycle.dispatch(
        CrashEntity.create, entity_id="one", idempotency_key="first"
    )
    await lifecycle.serve()
asyncio.run(main())
"""
    process = subprocess.Popen([sys.executable, "-c", script, str(path), str(marker)])
    try:
        deadline = time.monotonic() + 5
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert marker.exists()
        process.kill()
        process.wait(timeout=5)
        first = storage.flows_for_entity(
            entity_type="__main__.CrashEntity", entity_id="one"
        )
        assert first[0].status == "running"
        later, _ = storage.enqueue_flow(
            entity_type="__main__.CrashEntity",
            entity_id="one",
            flow="other",
            idempotency_key="second",
            inputs={},
            owner="later",
        )
        assert not storage.claim_flow(command_id=later, owner="later")
        storage.resolve_interrupted_flow(
            command_id=first[0].id, actor="oncall", reason="process exit verified"
        )
        assert storage.claim_flow(command_id=later, owner="later")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def test_competing_processes_execute_in_queue_order(tmp_path: Path) -> None:
    path = tmp_path / "multiprocess.db"
    trace = tmp_path / "trace.txt"
    storage = SQLiteStorage(path)
    storage.migrate()
    script = """
import asyncio, sys, time
from fastlifecycle import Entity, FastLifecycle, State, flow, stay
from fastlifecycle.persistence.sqlite import SQLiteStorage
class Status(State):
    READY = "ready"
class SerialEntity(Entity):
    state: Status = Status.READY
    @flow(is_creation=True)
    def create(self):
        return stay(outcome="created")
    @flow
    def work(self, name: str):
        with open(sys.argv[2], "a") as trace:
            trace.write("start-" + name + "\\n")
            trace.flush()
            time.sleep(0.2)
            trace.write("end-" + name + "\\n")
        return stay(outcome=name)
async def main():
    lifecycle = FastLifecycle(SQLiteStorage(sys.argv[1]))
    service = asyncio.create_task(lifecycle.serve())
    try:
        if sys.argv[3] == "create":
            command = await lifecycle.dispatch(
                SerialEntity.create, entity_id="one", idempotency_key="create"
            )
        else:
            command = await lifecycle.dispatch(
                SerialEntity.work, entity_id="one", idempotency_key=sys.argv[3],
                name=sys.argv[3],
            )
        await command.wait()
    finally:
        await lifecycle.aclose()
        await service
asyncio.run(main())
"""
    subprocess.run(
        [sys.executable, "-c", script, str(path), str(trace), "create"],
        check=True,
        timeout=5,
    )
    processes = [
        subprocess.Popen([sys.executable, "-c", script, str(path), str(trace), key])
        for key in ("a", "b")
    ]
    try:
        for process in processes:
            assert process.wait(timeout=5) == 0
    finally:
        for process in processes:
            if process.poll() is None:
                process.kill()
                process.wait(timeout=5)
    lines = trace.read_text().splitlines()
    commands = storage.flows_for_entity(
        entity_type="__main__.SerialEntity", entity_id="one"
    )
    order = [command.idempotency_key for command in commands[1:]]
    assert lines == [f"{event}-{key}" for key in order for event in ("start", "end")]


def test_resolution_requires_audit_and_existing_interrupted_command(
    tmp_path: Path,
) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    with pytest.raises(ValueError, match="actor and reason"):
        storage.resolve_interrupted_flow(command_id=1, actor="", reason="test")
    with pytest.raises(ValueError, match="not interrupted"):
        storage.resolve_interrupted_flow(command_id=1, actor="operator", reason="test")


def test_pending_command_can_be_manually_resolved(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    command_id, _ = storage.enqueue_flow(
        entity_type="Order",
        entity_id="one",
        flow="create",
        idempotency_key="key",
        inputs={},
        owner="original",
    )
    assert not storage.claim_flow(command_id=command_id, owner="wrong")
    with pytest.raises(RuntimeError, match="no longer owned"):
        storage.settle_flow(command_id=command_id, owner="wrong", status="failed")
    with pytest.raises(ValueError, match="does not exist"):
        storage.flow_status(command_id + 100)
    with pytest.raises(IdempotencyConflictError):
        storage.enqueue_flow(
            entity_type="Order",
            entity_id="one",
            flow="different",
            idempotency_key="key",
            inputs={},
            owner="other",
        )
    storage.resolve_interrupted_flow(
        command_id=command_id, actor="oncall", reason="submitter exited"
    )
    assert storage.flow_status(command_id)[0] == "failed"


def test_duplicate_of_manually_failed_command_reports_status(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    entity_type = f"{QueueEntity.__module__}.{QueueEntity.__qualname__}"
    command_id, _ = storage.enqueue_flow(
        entity_type=entity_type,
        entity_id="one",
        flow="create",
        idempotency_key="key",
        inputs={},
        owner="old",
    )
    storage.resolve_interrupted_flow(
        command_id=command_id, actor="oncall", reason="checked"
    )
    with pytest.raises(FlowError, match="failed: no details"):
        asyncio.run(
            dispatch_and_wait(
                FastLifecycle(storage),
                QueueEntity.create,
                entity_id="one",
                idempotency_key="key",
            )
        )


def test_rejects_invalid_dispatch_and_missing_committed_result(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    with pytest.raises(FlowInputError, match="Pass a flow"):
        asyncio.run(
            dispatch_and_wait(
                lifecycle, cast(Any, None), entity_id="one", idempotency_key="key"
            )
        )
    with pytest.raises(FlowInputError, match="entity_id"):
        asyncio.run(
            dispatch_and_wait(
                lifecycle, QueueEntity.create, entity_id="", idempotency_key="key"
            )
        )
    entity_type = f"{QueueEntity.__module__}.{QueueEntity.__qualname__}"
    command_id, _ = storage.enqueue_flow(
        entity_type=entity_type,
        entity_id="one",
        flow="create",
        idempotency_key="key",
        inputs={},
        owner="original",
    )
    storage.settle_flow(command_id=command_id, owner="original", status="completed")
    with pytest.raises(FlowError, match="has no result"):
        asyncio.run(
            dispatch_and_wait(
                lifecycle, QueueEntity.create, entity_id="one", idempotency_key="key"
            )
        )


def test_cancelled_wait_leaves_flow_command_pending(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)

    async def scenario() -> None:
        command = await lifecycle.dispatch(
            QueueEntity.create, entity_id="one", idempotency_key="create"
        )
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(command.wait(), 0.05)
        assert await command.status() == ("pending", None)
        async with serving(lifecycle):
            assert (await asyncio.wait_for(command.wait(), 2)).outcome == "created"

    asyncio.run(scenario())


def test_resolve_running_after_commit_returns_committed_result(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    asyncio.run(
        dispatch_and_wait(
            lifecycle, QueueEntity.create, entity_id="one", idempotency_key="create"
        )
    )
    entity_type = f"{QueueEntity.__module__}.{QueueEntity.__qualname__}"
    command = storage.flows_for_entity(entity_type=entity_type, entity_id="one")[0]
    with sqlite3.connect(storage.path) as connection:
        connection.execute(
            "UPDATE fastlifecycle_flow_queue SET status = 'running' WHERE id = ?",
            (command.id,),
        )
    storage.resolve_interrupted_flow(
        command_id=command.id, actor="oncall", reason="executor stopped"
    )
    assert storage.flow_status(command.id)[0] == "completed"
    duplicate = asyncio.run(
        dispatch_and_wait(
            lifecycle, QueueEntity.create, entity_id="one", idempotency_key="create"
        )
    )
    assert duplicate.duplicate


def test_legacy_committed_command_returns_original_result(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "queue.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    first = asyncio.run(
        dispatch_and_wait(
            lifecycle, QueueEntity.create, entity_id="one", idempotency_key="key"
        )
    )
    with sqlite3.connect(storage.path) as connection:
        connection.execute("DELETE FROM fastlifecycle_flow_invocations")
        connection.execute("DELETE FROM fastlifecycle_flow_queue")
    result = asyncio.run(
        dispatch_and_wait(
            lifecycle, QueueEntity.create, entity_id="one", idempotency_key="key"
        )
    )
    assert result.duplicate and result.version == first.version


def test_cli_migration_creates_flow_queue(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "cli.db"
    monkeypatch.setattr(sys, "argv", ["fastlifecycle-migrate", str(path)])
    monkeypatch.delitem(sys.modules, "fastlifecycle.cli", raising=False)
    with pytest.raises(SystemExit) as result:
        runpy.run_module("fastlifecycle.cli", run_name="__main__")
    assert result.value.code == 0
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT name FROM sqlite_master WHERE name = 'fastlifecycle_flow_queue'"
        ).fetchone() == ("fastlifecycle_flow_queue",)


def test_close_before_service_task_runs_prevents_claiming(tmp_path: Path) -> None:
    async def check() -> None:
        storage = SQLiteStorage(tmp_path / "queue.db")
        storage.migrate()
        lifecycle = FastLifecycle(storage)
        command = await lifecycle.dispatch(
            QueueEntity.create, entity_id="one", idempotency_key="create"
        )
        service = asyncio.create_task(lifecycle.serve())
        await lifecycle.aclose()
        await asyncio.wait_for(service, 2)
        assert await command.status() == ("pending", None)
        async with serving(FastLifecycle(storage)):
            assert (await asyncio.wait_for(command.wait(), 2)).outcome == "created"

    asyncio.run(check())
