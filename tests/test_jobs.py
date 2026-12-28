"""Integration tests for the experimental local job runner."""

import asyncio
import sqlite3
from enum import Enum
from pathlib import Path
from typing import Any, cast

import pytest
from flow_support import dispatch_and_wait

from fastlifecycle import (
    DirectJobExecutionError,
    Entity,
    FastLifecycle,
    FlowError,
    SQLiteStorage,
    State,
    flow,
    job,
    stay,
)
from fastlifecycle.application.models import ClaimedJob, PendingJob
from fastlifecycle.domain.entity import Job
from fastlifecycle.execution.jobs import JobContractError, LocalJobRunner


class OrderState(State):
    NEW = "new"


@job(name="order.notify", version="1")
async def notify_order(order: str, *, urgent: bool = False) -> str:
    return f"{order}:{urgent}"


class DecoratedOrder(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def receive(self, order: str) -> object:
        return stay(
            outcome="received", jobs=(notify_order.enqueue(order, urgent=True),)
        )


class JobStatus(str, Enum):
    READY = "ready"


@job(name="order.tuple")
def tuple_job(values: tuple[int, ...]) -> None:
    pass


@job(name="order.enum")
def enum_job(status: JobStatus) -> None:
    pass


@job(name="order.list")
def list_job(values: list[int]) -> int:
    return sum(values)


class PayloadOrder(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def tuple_payload(self) -> object:
        return stay(outcome="accepted", jobs=(tuple_job.enqueue((1, 2)),))

    @flow(is_creation=True)
    def list_payload(self) -> object:
        return stay(outcome="accepted", jobs=(list_job.enqueue([1, 2]),))


class Order(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def receive(self) -> object:
        return stay(outcome="received", jobs=(Job("notify", "1", {"order": "one"}),))


def test_jobs_survive_restart_and_duplicates(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    for _ in range(2):
        asyncio.run(
            dispatch_and_wait(
                lifecycle, Order.receive, entity_id="one", idempotency_key="a"
            )
        )
    seen: list[str] = []

    def notify(order: str) -> str:
        seen.append(order)
        return "sent"

    runner = LocalJobRunner(SQLiteStorage(path), {("notify", "1"): notify})
    assert asyncio.run(runner.run_one())
    assert not asyncio.run(runner.run_one())
    assert seen == ["one"]
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, attempts, result_json FROM fastlifecycle_jobs"
        ).fetchall() == [("completed", 1, '"sent"')]


def test_failure_and_expired_lease_are_retried(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-113",
        )
    )

    def fail(order: str) -> str:
        raise RuntimeError("unavailable")

    runner = LocalJobRunner(storage, {("notify", "1"): fail})
    assert asyncio.run(runner.run_one())
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, attempts, error FROM fastlifecycle_jobs"
        ).fetchone()[0:2] == ("pending", 1)
        connection.execute(
            "UPDATE fastlifecycle_jobs SET status='running', lease_until=0"
        )

    async def notify(order: str) -> str:
        return order

    assert asyncio.run(LocalJobRunner(storage, {("notify", "1"): notify}).run_one())
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("completed", 2)
    with pytest.raises(ValueError):
        LocalJobRunner(storage, {}, lease_seconds=0)
    with pytest.raises(ValueError):
        Job("", "1", {})


def test_competing_runners_claim_only_once(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-145",
        )
    )

    async def exercise() -> None:
        started = asyncio.Event()
        release = asyncio.Event()

        async def notify(order: str) -> str:
            started.set()
            await release.wait()
            return order

        runner = LocalJobRunner(storage, {("notify", "1"): notify})
        first = asyncio.create_task(runner.run_one())
        await started.wait()
        assert not await runner.run_one()
        release.set()
        assert await first

    asyncio.run(exercise())


def test_invalid_job_payload_does_not_commit(tmp_path: Path) -> None:
    class Invalid(Entity):
        state: OrderState = OrderState.NEW

        @flow(is_creation=True)
        def receive(self) -> object:
            return stay(outcome="ok", jobs=(Job("bad", "1", {"x": object()}),))

    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    with pytest.raises(FlowError, match="JSON-compatible"):
        asyncio.run(
            dispatch_and_wait(
                lifecycle,
                Invalid.receive,
                entity_id="one",
                idempotency_key="test-test_jobs-178",
            )
        )
    assert lifecycle.get(Invalid, "one") is None
    assert lifecycle.history(Invalid, "one") == []


def test_runner_uses_storage_contract_without_sqlite() -> None:
    class MemoryJobs:
        def __init__(self) -> None:
            self.result: object = None

        def pending_jobs(self) -> list[PendingJob]:
            return []

        def claim_job(self, *, lease_seconds: float) -> ClaimedJob | None:
            assert lease_seconds == 60
            return ClaimedJob(1, "notify", "1", {"order": "one"}, "token")

        def start_attempt(self, job: ClaimedJob) -> bool:
            return job.token == "token"

        def complete_job(self, job: ClaimedJob, result: object) -> bool:
            assert job.token == "token"
            self.result = result
            return True

        def fail_job(self, job: ClaimedJob, error: str) -> bool:
            raise AssertionError(error)

        def release_job(self, job: ClaimedJob) -> None:
            raise AssertionError("unexpected release")

    storage = MemoryJobs()
    runner = LocalJobRunner(storage, {("notify", "1"): lambda order: order})
    assert asyncio.run(runner.run_one())
    assert storage.result == "one"


def test_expired_attempt_cannot_settle_reclaimed_job(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-219",
        )
    )
    old = storage.claim_job(lease_seconds=60)
    assert old is not None
    assert storage.start_attempt(old)
    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE fastlifecycle_jobs SET lease_until=0")
    current = storage.claim_job(lease_seconds=60)
    assert current is not None
    assert storage.start_attempt(current)
    assert not storage.complete_job(old, "stale")
    assert not storage.fail_job(old, "stale")
    assert storage.complete_job(current, "current")
    assert [a.status for a in storage.attempts_for_job(job_id=old.id)] == [
        "abandoned",
        "succeeded",
    ]
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, result_json, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("completed", '"current"', 2)


def test_start_rejects_missing_and_incompatible_contracts(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-245",
        )
    )
    with pytest.raises(JobContractError, match="handler is not registered"):
        LocalJobRunner(storage, {}).start()
    with pytest.raises(JobContractError, match="signature"):
        LocalJobRunner(storage, {("notify", "1"): lambda other: other}).start()
    with pytest.raises(JobContractError, match="invalid type"):
        LocalJobRunner(storage, {("notify", "1"): takes_int}).start()
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("pending", 0)


def takes_int(order: int) -> int:
    return order


def test_job_added_after_start_is_validated_and_released(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    runner = LocalJobRunner(storage, {})
    runner.start()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-268",
        )
    )
    with pytest.raises(JobContractError, match="handler is not registered"):
        asyncio.run(runner.run_one())
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, attempts, lease_token FROM fastlifecycle_jobs"
        ).fetchone() == ("pending", 0, None)
    compatible = LocalJobRunner(storage, {("notify", "1"): lambda order: order})
    assert asyncio.run(compatible.run_one())


def test_decorated_job_dispatch_duplicate_and_restart(tmp_path: Path) -> None:
    path = tmp_path / "decorated.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    for _ in range(2):
        asyncio.run(
            dispatch_and_wait(
                lifecycle,
                DecoratedOrder.receive,
                entity_id="one",
                order="one",
                idempotency_key="key",
            )
        )
    runner = LocalJobRunner(SQLiteStorage(path), jobs=[notify_order])
    runner.start()
    assert asyncio.run(runner.run_one())
    assert not asyncio.run(runner.run_one())
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT name, definition_version, status, result_json "
            "FROM fastlifecycle_jobs"
        ).fetchall() == [("order.notify", "1", "completed", '"one:True"')]


def test_decorated_job_rejects_invalid_inputs_and_registrations() -> None:
    with pytest.raises(TypeError, match="order"):
        cast(Any, notify_order).enqueue(123)
    with pytest.raises(ValueError, match="Duplicate job"):
        LocalJobRunner(SQLiteStorage("unused.db"), jobs=[notify_order, notify_order])
    with pytest.raises(ValueError, match="Duplicate job"):
        LocalJobRunner(
            SQLiteStorage("unused.db"),
            {("order.notify", "1"): lambda: None},
            jobs=[notify_order],
        )
    with pytest.raises(ValueError, match="non-empty"):
        job(name="")(lambda: None)
    with pytest.raises(TypeError, match="positional-only"):
        job(lambda value, /: value)


def test_decorated_contract_check_after_start(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()

    @job(name="order.notify", version="1")
    def incompatible(order: int, *, urgent: bool = False) -> None:
        raise AssertionError("must not execute")

    runner = LocalJobRunner(storage, jobs=[incompatible])
    runner.start()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            DecoratedOrder.receive,
            entity_id="one",
            order="one",
            idempotency_key="test-test_jobs-332",
        )
    )
    with pytest.raises(JobContractError, match="invalid type"):
        asyncio.run(runner.run_one())
    assert asyncio.run(LocalJobRunner(storage, jobs=[notify_order]).run_one())


def test_decorated_versions_and_default_identity(tmp_path: Path) -> None:
    @job
    def add(value: int, *, increment: int = 1) -> int:
        return value + increment

    @job(name="order.notify", version="2")
    def notify_v2(order: str) -> str:
        return order

    with pytest.raises(DirectJobExecutionError, match="enqueue"):
        add(2)
    described = add.enqueue(2, increment=3)
    assert described.name.endswith(".add")
    assert described.definition_version == "1"
    assert described.payload == {"value": 2, "increment": 3}
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()

    class VersionedOrder(Entity):
        state: OrderState = OrderState.NEW

        @flow(is_creation=True)
        def receive(self) -> object:
            return stay(
                outcome="received",
                jobs=(notify_order.enqueue("one"), notify_v2.enqueue("two")),
            )

    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            VersionedOrder.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-370",
        )
    )
    runner = LocalJobRunner(storage, jobs=[notify_order, notify_v2])
    assert asyncio.run(runner.run_one())
    assert asyncio.run(runner.run_one())
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT definition_version, status FROM fastlifecycle_jobs ORDER BY id"
        ).fetchall() == [("1", "completed"), ("2", "completed")]


def test_jobs_cannot_be_called_directly_but_can_be_enqueued_outside_flow(
    tmp_path: Path,
) -> None:
    calls: list[str] = []

    @job(name="test.sync")
    def sync_job(value: str) -> str:
        calls.append(f"sync:{value}")
        return value

    @job(name="test.async")
    async def async_job(value: str) -> str:
        calls.append(f"async:{value}")
        return value

    with pytest.raises(DirectJobExecutionError, match=r"test\.sync"):
        sync_job("one")
    with pytest.raises(DirectJobExecutionError, match=r"test\.async"):
        async_job("two")
    pending_sync = sync_job.enqueue("one")
    pending_async = async_job.enqueue("two")
    assert calls == []

    class Example(Entity):
        state: OrderState = OrderState.NEW

        @flow(is_creation=True)
        def receive(self) -> object:
            return stay(outcome="ok", jobs=(pending_sync, pending_async))

    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Example.receive,
            entity_id="one",
            idempotency_key="test-test_jobs-413",
        )
    )
    runner = LocalJobRunner(storage, jobs=[sync_job, async_job])
    assert asyncio.run(runner.run_one())
    assert asyncio.run(runner.run_one())
    assert calls == ["sync:one", "async:two"]


def test_decorated_missing_handler_is_detected_at_restart(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            DecoratedOrder.receive,
            entity_id="one",
            order="one",
            idempotency_key="test-test_jobs-424",
        )
    )
    with pytest.raises(JobContractError, match="handler is not registered"):
        LocalJobRunner(storage, jobs=[]).start()
    assert asyncio.run(LocalJobRunner(storage, jobs=[notify_order]).run_one())


def test_enqueue_rejects_payload_incompatible_after_json_roundtrip(
    tmp_path: Path,
) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    with pytest.raises(FlowError, match=r"values.*after JSON serialization"):
        asyncio.run(
            dispatch_and_wait(
                lifecycle,
                PayloadOrder.tuple_payload,
                entity_id="one",
                idempotency_key="key",
            )
        )
    assert lifecycle.get(PayloadOrder, "one") is None
    assert lifecycle.history(PayloadOrder, "one") == []
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT COUNT(*) FROM fastlifecycle_jobs"
        ).fetchone() == (0,)
        assert connection.execute(
            "SELECT COUNT(*) FROM fastlifecycle_commands"
        ).fetchone() == (0,)
    with pytest.raises(TypeError, match=r"status.*after JSON serialization"):
        enum_job.enqueue(JobStatus.READY)
    assert not asyncio.run(LocalJobRunner(storage, jobs=[tuple_job]).run_one())
    result = asyncio.run(
        dispatch_and_wait(
            lifecycle, PayloadOrder.list_payload, entity_id="two", idempotency_key="key"
        )
    )
    assert not result.duplicate


def test_json_compatible_payload_executes_after_restart(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    for _ in range(2):
        asyncio.run(
            dispatch_and_wait(
                lifecycle,
                PayloadOrder.list_payload,
                entity_id="one",
                idempotency_key="key",
            )
        )
    runner = LocalJobRunner(SQLiteStorage(path), jobs=[list_job])
    runner.start()
    assert asyncio.run(runner.run_one())
    assert not asyncio.run(runner.run_one())
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT status, result_json FROM fastlifecycle_jobs"
        ).fetchall() == [("completed", "3")]
