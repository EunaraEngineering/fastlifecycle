"""Standalone process scheduling and lease recovery."""

import asyncio
import sqlite3
import time
from pathlib import Path
from typing import Any, Literal, TypedDict

import pytest

from fastlifecycle import (
    LeaseLostError,
    ProcessFailedError,
    Scheduler,
    Worker,
    job,
    parallel,
    sequence,
)
from fastlifecycle.domain.entity import JobDefinition
from fastlifecycle.execution.process import Group
from fastlifecycle.persistence.sqlite import SQLiteStorage


@job(name="increment")
def increment(value: int) -> int:
    return value + 1


@job(name="double")
async def double(value: int) -> int:
    await asyncio.sleep(0)
    return value * 2


@job(name="sum")
def total(values: list[int]) -> int:
    return sum(values)


@job(name="fail")
def fail(value: int) -> int:
    raise ValueError(f"bad {value}")


@job(name="slow")
def slow(value: int) -> int:
    time.sleep(0.16)
    return value


@job(name="bad_result")
def bad_result(value: int) -> object:
    return object()


def setup(path: Path) -> Scheduler:
    storage = SQLiteStorage(path)
    storage.migrate()
    scheduler = Scheduler(storage)
    scheduler.register(increment, double, total, fail, slow, bad_result)
    return scheduler


def test_process_composition_and_duplicate_command(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        worker = Worker(scheduler)
        process = sequence(parallel(increment, double), total)
        execution = await scheduler.schedule(process, input=4, idempotency_key="order")
        duplicate = await scheduler.schedule(process, input=4, idempotency_key="order")
        assert execution.id == duplicate.id
        with pytest.raises(ValueError, match="different process"):
            await scheduler.schedule(process, input=5, idempotency_key="order")
        assert await worker.run_one()
        assert await worker.run_one()
        assert await worker.run_one()
        assert not await worker.run_one()
        assert await execution.wait() == 13
        assert await scheduler.get_execution(execution.id).status() == (
            "succeeded",
            13,
            None,
        )

    asyncio.run(check())


def test_named_parallel_idempotency_and_results(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "jobs.db"
        scheduler = setup(path)
        execution = await scheduler.schedule(
            parallel(next=increment, twice=double), input=4, idempotency_key="named"
        )
        reopened = setup(path)
        duplicate = await reopened.schedule(
            parallel(twice=double, next=increment), input=4, idempotency_key="named"
        )
        assert duplicate.id == execution.id
        with pytest.raises(ValueError, match="different process"):
            await reopened.schedule(
                parallel(next=double, twice=increment), input=4, idempotency_key="named"
            )
        assert all(
            await asyncio.gather(
                Worker(scheduler).run_one(), Worker(reopened).run_one()
            )
        )
        assert await duplicate.wait() == {"next": 5, "twice": 8}
        assert [job.attempts[0].number for job in await duplicate.jobs()] == [1, 1]

    asyncio.run(check())


def test_process_job_inspection(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(
            sequence(parallel(increment, double), total), input=4
        )
        jobs = await execution.jobs()
        assert [item.status for item in jobs] == ["pending"] * 3
        assert [item.dependencies for item in jobs] == [(), (), (0, 1)]
        assert all(not item.attempts for item in jobs)
        worker = Worker(scheduler)
        assert await worker.run_one()
        assert await worker.run_one()
        assert await worker.run_one()
        jobs = await scheduler.get_execution(execution.id).jobs()
        assert [item.result for item in jobs] == [5, 8, 13]
        assert [item.attempts[0].status for item in jobs] == ["succeeded"] * 3
        assert all(item.attempts[0].finished_at is not None for item in jobs)
        with pytest.raises(KeyError):
            await scheduler.get_execution("missing").jobs()

    asyncio.run(check())


@pytest.mark.parametrize("action", ["retry", "result"])
def test_manual_recovery_of_uncertain_job(tmp_path: Path, action: str) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(
            increment, input=4, recovery_policy="manual"
        )
        claim = scheduler._storage.claim({("increment", "1")}, 0.02)
        assert claim is not None
        await asyncio.sleep(0.03)
        assert scheduler._storage.claim({("increment", "1")}, 1) is None
        assert (await execution.status())[0] == "uncertain"
        assert (await execution.jobs())[0].status == "uncertain"
        await execution.resolve_uncertain(
            claim.id, actor="operator", reason="reconciled", action=action, result=5
        )
        if action == "retry":
            assert await Worker(scheduler).run_one()
        assert await execution.wait() == 5
        with sqlite3.connect(tmp_path / "jobs.db") as db:
            assert db.execute(
                "SELECT actor, reason, action FROM fastlifecycle_process_resolutions"
            ).fetchall() == [("operator", "reconciled", action)]

    asyncio.run(check())


def test_failure_and_serialization_failure(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        worker = Worker(scheduler)
        execution = await scheduler.schedule(sequence(fail, increment), input=1)
        assert await worker.run_one()
        assert not await worker.run_one()
        with pytest.raises(ProcessFailedError, match="bad 1"):
            await execution.wait()
        invalid = await scheduler.schedule(bad_result, input=1)
        assert await worker.run_one()
        with pytest.raises(ProcessFailedError, match="JSON"):
            await invalid.wait()

    asyncio.run(check())


def test_sequence_rejects_disjoint_annotations_before_scheduling(
    tmp_path: Path,
) -> None:
    class Count(TypedDict):
        value: int

    @job
    async def maybe_count(value: int) -> int | None:
        return value if value >= 0 else None

    @job
    def label(value: Literal["positive", "negative"]) -> str:
        return value

    @job
    def read_count(value: Count) -> int:
        return value["value"]

    async def check() -> None:
        path = tmp_path / "jobs.db"
        scheduler = setup(path)
        scheduler.register(maybe_count, label, read_count)
        checks: list[tuple[JobDefinition[..., Any], str]] = [
            (label, "Literal"),
            (read_count, "Count"),
        ]
        for consumer, expected in checks:
            invalid: Group[Any, Any] = Group(
                "sequence", (increment, increment, sequence(maybe_count), consumer)
            )
            with pytest.raises(
                TypeError,
                match=rf"maybe_count.*returns int \| None.*{consumer.name}"
                rf".*expects .*{expected}",
            ):
                await scheduler.schedule(invalid, input=1)
        with sqlite3.connect(path) as db:
            assert db.execute(
                "SELECT COUNT(*) FROM fastlifecycle_processes"
            ).fetchone() == (0,)

        compatible_values: Group[Any, Any] = Group("sequence", (maybe_count, increment))
        execution = await scheduler.schedule(compatible_values, input=-1)
        worker = Worker(scheduler)
        assert await worker.run_one()
        assert await worker.run_one()
        with pytest.raises(ProcessFailedError, match="Invalid value for job argument"):
            await execution.wait()
        assert [entry.status for entry in await execution.jobs()] == [
            "succeeded",
            "failed",
        ]
        accepted = await scheduler.schedule(compatible_values, input=1)
        assert await worker.run_one()
        assert await worker.run_one()
        assert await accepted.wait() == 2

    asyncio.run(check())


def test_validation_and_inspection(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        with pytest.raises(ValueError, match="Duplicate"):
            scheduler.register(increment)
        other = Scheduler(SQLiteStorage(tmp_path / "jobs.db"))
        with pytest.raises(ValueError, match="Unregistered"):
            await other.schedule(increment, input=1)
        with pytest.raises(TypeError):
            await scheduler.schedule(increment, input="wrong")
        with pytest.raises(ValueError, match="idempotency"):
            await scheduler.schedule(increment, input=1, idempotency_key="")
        with pytest.raises(KeyError):
            await scheduler.get_execution("missing").status()
        execution = await scheduler.schedule(increment, input=1)
        with pytest.raises(ValueError):
            await execution.wait(poll_interval=0)
        with pytest.raises(ValueError):
            Worker(scheduler, lease_seconds=1, heartbeat_seconds=1)
        with pytest.raises(ValueError):
            await Worker(scheduler).run(poll_interval=0)

    asyncio.run(check())


def test_claims_expire_and_stale_attempt_is_fenced(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(increment, input=4)
        store = scheduler._storage
        first = store.claim({("increment", "1")}, 0.04)
        assert first is not None
        assert store.claim({("increment", "1")}, 1) is None
        await asyncio.sleep(0.07)
        second = store.claim({("increment", "1")}, 1)
        assert second is not None and second.attempt == 2
        assert not store.renew(first, 1)
        assert not store.settle(first, 999, None)
        assert store.settle(second, 5, None)
        assert await execution.wait() == 5
        with sqlite3.connect(tmp_path / "jobs.db") as db:
            states = db.execute(
                "SELECT status FROM fastlifecycle_process_attempts ORDER BY number"
            ).fetchall()
        assert states == [("abandoned",), ("succeeded",)]

    asyncio.run(check())


def test_heartbeat_keeps_sync_handler_lease_alive(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        other = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(slow, input=2)
        worker = Worker(scheduler, lease_seconds=0.09, heartbeat_seconds=0.02)
        task = asyncio.create_task(worker.run_one())
        await asyncio.sleep(0.12)
        assert not await Worker(other).run_one()
        assert await task
        assert await execution.wait() == 2

    asyncio.run(check())


def test_competing_workers_claim_different_jobs(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(parallel(slow, slow), input=7)
        a = Worker(scheduler, lease_seconds=1, heartbeat_seconds=0.1)
        b = Worker(scheduler, lease_seconds=1, heartbeat_seconds=0.1)
        results = await asyncio.gather(a.run_one(), b.run_one())
        assert all(results)
        assert await execution.wait() == [7, 7]

    asyncio.run(check())


def test_heartbeat_failure_fences_result(tmp_path: Path, monkeypatch: Any) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(slow, input=2)
        monkeypatch.setattr(scheduler._storage, "renew", lambda *_: False)
        with pytest.raises(LeaseLostError):
            await Worker(scheduler, lease_seconds=0.1, heartbeat_seconds=0.02).run_one()
        assert (await execution.status())[0] == "running"

    asyncio.run(check())


def test_failed_parallel_branch_does_not_recover_expired_sibling(
    tmp_path: Path,
) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(parallel(fail, increment), input=3)
        store = scheduler._storage
        crashed = store.claim({("increment", "1")}, 0.03)
        assert crashed is not None
        assert await Worker(scheduler).run_one()
        assert (await execution.status())[0] == "failed"
        await asyncio.sleep(0.05)
        assert store.claim({("increment", "1")}, 1) is None
        with sqlite3.connect(tmp_path / "jobs.db") as db:
            assert db.execute(
                "SELECT status FROM fastlifecycle_process_jobs WHERE id=?",
                (crashed.id,),
            ).fetchone() == ("blocked",)
            assert db.execute(
                "SELECT status FROM fastlifecycle_process_attempts WHERE job_id=?",
                (crashed.id,),
            ).fetchone() == ("abandoned",)

    asyncio.run(check())


def test_worker_loop_processes_and_stops(tmp_path: Path) -> None:
    async def check() -> None:
        scheduler = setup(tmp_path / "jobs.db")
        execution = await scheduler.schedule(increment, input=6)
        task = asyncio.create_task(Worker(scheduler).run(poll_interval=0.01))
        try:
            assert await asyncio.wait_for(execution.wait(poll_interval=0.01), 2) == 7
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    asyncio.run(check())
