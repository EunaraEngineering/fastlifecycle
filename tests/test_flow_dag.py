"""Queued DAG flows on shared SQLite databases."""

from __future__ import annotations

import asyncio
import sqlite3
import subprocess
import sys
import time
from pathlib import Path
from typing import TypedDict, cast

import pytest
from flow_support import dispatch_and_wait

from fastlifecycle import (
    Entity,
    FastLifecycle,
    FlowCoordinator,
    FlowDecision,
    FlowError,
    FlowPlan,
    IdempotencyConflictError,
    Scheduler,
    State,
    Worker,
    flow,
    invariant,
    job,
    parallel,
    sequence,
    stay,
    transition_to,
)
from fastlifecycle.execution.process import Executable, Group
from fastlifecycle.persistence.sqlite import SQLiteStorage


class Status(State):
    READY = "ready"
    DONE = "done"


class Checks(TypedDict):
    quantity: int
    label: str


@job
def increment(value: int) -> int:
    return value + 1


@job
async def double(value: int) -> int:
    await asyncio.sleep(0)
    return 2 * value


@job
def adapt(values: list[int]) -> dict[str, int]:
    return {"quantity": values[0] * 10 + values[1]}


@job
def finish(value: dict[str, int]) -> FlowDecision:
    return transition_to(
        Status.DONE,
        outcome="done",
        result=value,
        changes={"quantity": value["quantity"]},
    )


@job
def label(value: int) -> str:
    return f"Order {value}"


@job
def finish_named(checks: Checks) -> FlowDecision:
    return transition_to(
        Status.DONE,
        outcome="checked",
        result=checks,
        changes={"quantity": checks["quantity"]},
    )


@job
def keep(value: int) -> FlowDecision:
    return stay(outcome="kept", changes={"quantity": value})


@job
def fail(value: int) -> int:
    raise ValueError(f"known failure {value}")


@job
def invalid_patch(value: int) -> FlowDecision:
    return stay(outcome="invalid", changes={"quantity": str(value)})


@job
def invalid_output(value: int) -> int:
    return cast(int, {"value": value})


@job
def dynamic_output(value: int) -> object | None:
    return value


@job
def nonserializable(value: int) -> object:
    return {value}


@job
def invalid_decision(value: int) -> int:
    return value


class Order(Entity):
    state: Status = Status.READY
    quantity: int = 0

    @invariant
    def positive_quantity(self) -> bool:
        return self.quantity >= 0

    @flow(is_creation=True)
    def create(self) -> FlowDecision:
        return stay(outcome="created")

    @flow(from_states=(Status.READY,))
    async def fulfill(self, quantity: int) -> FlowPlan:
        return FlowPlan(sequence(parallel(increment, double), adapt, finish), quantity)

    @flow
    def update(self, quantity: int, kind: str = "keep") -> FlowPlan:
        swapped: dict[str, Executable] = {"quantity": label, "label": double}
        plans: dict[str, Executable] = {
            "keep": keep,
            "named": sequence(parallel(quantity=double, label=label), finish_named),
            "named_mismatched": sequence(parallel(**swapped), finish_named),
            "fail": sequence(
                parallel(
                    sequence(fail, increment, double),
                    sequence(increment, double, increment),
                ),
                adapt,
                finish,
            ),
            "contract": Group("sequence", (increment, finish)),
            "dynamic_contract": Group("sequence", (dynamic_output, finish)),
            "output": sequence(invalid_output, keep),
            "serialization": Group("sequence", (nonserializable, keep)),
            "patch": invalid_patch,
            "decision": invalid_decision,
            "parallel": parallel(increment, double),
            "retry": sequence(increment, keep),
        }
        return FlowPlan(plans[kind], quantity)

    @flow
    def note(self) -> FlowDecision:
        return stay(outcome="noted")


def setup(path: Path) -> tuple[FastLifecycle, Scheduler, FlowCoordinator]:
    storage = SQLiteStorage(path)
    scheduler = Scheduler(storage)
    scheduler.register(
        increment,
        double,
        adapt,
        finish,
        label,
        finish_named,
        keep,
        fail,
        invalid_patch,
        invalid_output,
        dynamic_output,
        nonserializable,
        invalid_decision,
    )
    manager = FlowCoordinator(scheduler)
    manager.register(Order.fulfill, Order.update)
    return FastLifecycle(storage), scheduler, manager


def database(path: Path) -> SQLiteStorage:
    storage = SQLiteStorage(path)
    storage.migrate()
    return storage


async def create(lifecycle: FastLifecycle, entity_id: str = "order") -> None:
    await dispatch_and_wait(
        lifecycle, Order.create, entity_id=entity_id, idempotency_key="create"
    )


def client_for(coordinator: FlowCoordinator) -> FastLifecycle:
    return FastLifecycle(coordinator._store.storage, flow_coordinator=coordinator)


async def submit(manager: FlowCoordinator, kind: str, *, quantity: int = 5) -> int:
    return (
        await client_for(manager).dispatch(
            Order.update,
            entity_id="order",
            idempotency_key=kind,
            quantity=quantity,
            kind=kind,
        )
    ).id


def test_dag_flow_dispatch_and_finalization_after_restart(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        storage = database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = await client_for(coordinator).dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="run",
            quantity=4,
            expected_version=1,
        )
        duplicate = await client_for(coordinator).dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="run",
            quantity=4,
            expected_version=1,
        )
        assert duplicate.id == execution.id
        assert await execution.status() == ("pending", None)
        assert await execution.process() is None
        with pytest.raises(IdempotencyConflictError):
            await client_for(coordinator).dispatch(
                Order.fulfill,
                entity_id="order",
                idempotency_key="run",
                quantity=5,
                expected_version=1,
            )

        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(execution.wait(), 0.01)
        _, other_scheduler, other = setup(path)
        assert sorted(await asyncio.gather(coordinator.run_one(), other.run_one())) == [
            False,
            True,
        ]
        process = await execution.process()
        assert process is not None
        assert [item.dependencies for item in await process.jobs()] == [
            (),
            (),
            (0, 1),
            (2,),
        ]

        assert all(
            await asyncio.gather(
                Worker(scheduler).run_one(), Worker(other_scheduler).run_one()
            )
        )
        assert await Worker(other_scheduler).run_one()
        assert await Worker(other_scheduler).run_one()
        assert not await Worker(scheduler).run_one()
        assert (await execution.status())[0] == "running"
        assert [item.version for item in lifecycle.history(Order, "order")] == [1]

        # New instances can perform the final commit using the stored decision.
        _, _, restarted = setup(path)
        await asyncio.gather(restarted.run_one(), other.run_one())
        result = await restarted.get_execution(execution.id).wait()
        assert (result.outcome, result.version, result.result) == (
            "done",
            2,
            {"quantity": 58},
        )
        assert (await duplicate.wait()).duplicate
        entity = lifecycle.get(Order, "order")
        assert entity is not None
        assert (entity[0].state, entity[0].quantity, entity[1]) == (Status.DONE, 58, 2)
        assert len(lifecycle.history(Order, "order")) == 2
        assert all(len(item.attempts) == 1 for item in await process.jobs())
        name = f"{Order.__module__}.{Order.__qualname__}"
        assert (
            storage.flows_for_entity(entity_type=name, entity_id="order")[
                -1
            ].dag_process_id
            == process.id
        )

    asyncio.run(check())


def test_named_parallel_feeds_one_flow_decision(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = coordinator.get_execution(await submit(coordinator, "named"))
        assert await coordinator.run_one()
        process = await execution.process()
        assert process is not None
        assert [item.dependencies for item in await process.jobs()] == [(), (), (0, 1)]
        worker = Worker(scheduler)
        for _ in range(3):
            assert await worker.run_one()
        assert len(lifecycle.history(Order, "order")) == 1
        assert await coordinator.run_one()
        result = await execution.wait()
        assert result.result == {"quantity": 10, "label": "Order 5"}
        assert result.target_state == Status.DONE
        assert result.version == 2

    asyncio.run(check())


@pytest.mark.parametrize(
    ("kind", "quantity", "error"),
    [
        ("contract", 1, "Incompatible sequence: .*increment.*returns int.*finish"),
        ("dynamic_contract", 1, "Invalid value for job argument"),
        ("named_mismatched", 1, "Invalid value for job argument"),
        ("output", 1, "Invalid output"),
        ("serialization", 1, "JSON"),
        ("patch", 1, "invalid value for field"),
        ("keep", -1, "Invariant"),
        ("decision", 1, "final DAG job must return"),
        ("parallel", 1, "single job"),
    ],
)
def test_rejected_flow_does_not_change_entity(
    tmp_path: Path, kind: str, quantity: int, error: str
) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = coordinator.get_execution(
            await submit(coordinator, kind, quantity=quantity)
        )
        assert await coordinator.run_one()
        assert (await execution.process() is None) == (kind in {"contract", "parallel"})
        worker = Worker(scheduler)
        while await worker.run_one():
            pass
        await coordinator.run_one()
        with pytest.raises(FlowError, match=error):
            await execution.wait()
        assert len(lifecycle.history(Order, "order")) == 1
        assert (
            await dispatch_and_wait(
                lifecycle, Order.note, entity_id="order", idempotency_key="next"
            )
        ).version == 2

    asyncio.run(check())


@pytest.mark.parametrize("action", ["result", "retry"])
def test_interrupted_linked_job_blocks_until_resolved(
    tmp_path: Path, action: str
) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        storage = database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = coordinator.get_execution(await submit(coordinator, "retry"))
        assert await coordinator.run_one()
        process = await execution.process()
        assert process is not None
        assert await Worker(scheduler).run_one()
        claim = scheduler._storage.claim({(keep.name, keep.definition_version)}, 0.01)
        assert claim is not None
        await asyncio.sleep(0.03)
        following = await submit(coordinator, "keep")
        assert not await coordinator.run_one()
        assert not await Worker(scheduler).run_one()
        assert (await execution.status())[0] == "uncertain"
        assert (await coordinator.get_execution(following).status())[0] == "pending"
        with pytest.raises(ValueError, match="linked DAG"):
            storage.resolve_interrupted_flow(
                command_id=execution.id, actor="operator", reason="checked"
            )
        with pytest.raises(FlowError, match="uncertain"):
            await execution.wait()
        assert not scheduler._storage.settle(claim, {}, None)
        await process.resolve_uncertain(
            claim.id,
            actor="operator",
            reason="effects reconciled",
            action=action,
            result=stay(outcome="kept", changes={"quantity": 6}),
        )
        if action == "retry":
            assert await Worker(scheduler).run_one()
        assert await coordinator.run_one()
        assert (await execution.wait()).version == 2
        jobs = await process.jobs()
        assert len(jobs[0].attempts) == 1
        assert jobs[1].attempts[0].status == "uncertain"
        assert [(r.actor, r.action) for r in jobs[1].resolutions] == [
            ("operator", action)
        ]
        assert await coordinator.run_one()
        assert await coordinator.get_execution(following).process() is not None

    asyncio.run(check())


def test_independent_branch_starts_after_failure(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = coordinator.get_execution(await submit(coordinator, "fail"))
        assert await coordinator.run_one()
        assert await Worker(scheduler).run_one()
        process = await execution.process()
        assert process is not None
        assert (await process.status())[0] == "draining"
        assert [item.status for item in await process.jobs()] == [
            "failed",
            "blocked",
            "blocked",
            "pending",
            "pending",
            "pending",
            "blocked",
            "blocked",
        ]

        _, restarted_scheduler, restarted = setup(path)
        assert await submit(restarted, "fail") == execution.id
        following = restarted.get_execution(await submit(restarted, "keep"))
        worker = Worker(restarted_scheduler)
        for _ in range(2):
            assert (await following.status())[0] == "pending"
            assert (await execution.status())[0] == "draining"
            advanced, worked = await asyncio.gather(
                restarted.run_one(), worker.run_one()
            )
            assert not advanced
            assert worked
        assert not await restarted.run_one()
        assert await worker.run_one()
        assert not await worker.run_one()
        jobs = await process.jobs()
        assert [(item.status, item.result) for item in jobs[3:6]] == [
            ("succeeded", 6),
            ("succeeded", 12),
            ("succeeded", 13),
        ]
        assert [len(item.attempts) for item in jobs] == [1, 0, 0, 1, 1, 1, 0, 0]
        assert (await process.status())[0] == "failed"
        assert await restarted.run_one()
        assert await following.process() is not None
        with pytest.raises(FlowError, match="known failure"):
            await execution.wait()
        snapshot = lifecycle.get(Order, "order")
        assert snapshot is not None
        entity, version = snapshot
        assert (entity.state, version) == (Status.READY, 1)
        assert len(lifecycle.history(Order, "order")) == 1

    asyncio.run(check())


@pytest.mark.parametrize("resolution", [None, "result", "retry"])
def test_failed_dag_waits_for_parallel_sibling(
    tmp_path: Path, resolution: str | None
) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = coordinator.get_execution(await submit(coordinator, "fail"))
        assert await coordinator.run_one()
        process = await execution.process()
        assert process is not None
        claim = scheduler._storage.claim(
            {(increment.name, increment.definition_version)},
            0.05 if resolution is not None else 5,
        )
        assert claim is not None
        worker = Worker(scheduler)
        assert await worker.run_one()
        assert (await execution.status())[0] == "draining"
        assert not await coordinator.run_one()
        if resolution is not None:
            await asyncio.sleep(0.07)
            assert not await coordinator.run_one()
            assert not await worker.run_one()
            assert (await process.jobs())[3].status == "uncertain"
            await process.resolve_uncertain(
                claim.id,
                actor="oncall",
                reason="worker stopped",
                action=resolution,
                result=6 if resolution == "result" else None,
            )
            if resolution == "retry":
                assert await worker.run_one()
        else:
            assert scheduler._storage.settle(claim, 6, None)
        assert await worker.run_one()
        assert await worker.run_one()
        assert not await worker.run_one()
        await coordinator.run_one()
        with pytest.raises(FlowError, match="known failure"):
            await execution.wait()
        assert len(lifecycle.history(Order, "order")) == 1

    asyncio.run(check())


def test_version_eight_upgrade_keeps_standalone_process(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    storage = database(path)
    lifecycle = FastLifecycle(storage)
    asyncio.run(create(lifecycle))
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE fastlifecycle_flow_dags")
        db.execute("DROP INDEX fastlifecycle_flow_dag_queue_idx")
        db.execute("ALTER TABLE fastlifecycle_flow_queue DROP COLUMN flow_version")
        db.execute("ALTER TABLE fastlifecycle_flow_queue DROP COLUMN expected_version")
        db.execute("DROP TABLE fastlifecycle_process_resolutions")
        db.execute("ALTER TABLE fastlifecycle_processes DROP COLUMN recovery_policy")
        db.execute("UPDATE fastlifecycle_schema_version SET version=8")
        db.execute(
            "INSERT INTO fastlifecycle_processes "
            "(id,input_json,graph_json,output_expr,status,result_json) "
            "VALUES ('old','2','[]','{}','succeeded','3')"
        )
    storage.migrate()
    assert asyncio.run(Scheduler(storage).get_execution("old").wait()) == 3
    snapshot = lifecycle.get(Order, "order")
    assert snapshot is not None
    assert snapshot[0].state is Status.READY
    assert snapshot[1] == 1


@job
async def mark_branch(value: dict[str, str]) -> int:
    branch = Path(value["directory"]) / value["branch"]
    branch.write_text("started")
    peer = Path(value["directory"]) / value["peer"]
    deadline = time.monotonic() + 8
    while not peer.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError("Parallel branch did not start on another worker.")
        await asyncio.sleep(0.01)
    return 1


@job
def left(value: str) -> dict[str, str]:
    return {"directory": value, "branch": "left", "peer": "right"}


@job
def right(value: str) -> dict[str, str]:
    return {"directory": value, "branch": "right", "peer": "left"}


class ConcurrentOrder(Entity):
    state: Status = Status.READY
    quantity: int = 0

    @flow(is_creation=True)
    def create(self, directory: str) -> FlowPlan:
        return FlowPlan(
            sequence(
                parallel(sequence(left, mark_branch), sequence(right, mark_branch)),
                adapt,
                finish,
            ),
            directory,
        )

    @flow
    def follow(self, quantity: int) -> FlowDecision:
        return stay(outcome="kept", changes={"quantity": quantity})


def test_database_coordinates_dag_across_processes(tmp_path: Path) -> None:
    script = """
import asyncio
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
import test_flow_dag
from fastlifecycle import FastLifecycle, SQLiteStorage

asyncio.run(FastLifecycle(SQLiteStorage(Path(sys.argv[2]))).serve())
"""

    async def check() -> None:
        path = tmp_path / "shared.db"
        storage = database(path)
        lifecycle = FastLifecycle(storage)
        run = await lifecycle.dispatch(
            ConcurrentOrder.create,
            entity_id="a",
            idempotency_key="create",
            directory=str(tmp_path),
        )
        second = await lifecycle.dispatch(
            ConcurrentOrder.follow,
            entity_id="a",
            idempotency_key="next",
            quantity=99,
        )
        another_dir = tmp_path / "another"
        another_dir.mkdir()
        other = await lifecycle.dispatch(
            ConcurrentOrder.create,
            entity_id="b",
            idempotency_key="create",
            directory=str(another_dir),
        )
        args = [sys.executable, "-c", script, str(Path(__file__).parent), str(path)]
        with subprocess.Popen(args) as first, subprocess.Popen(args) as second_instance:
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(run.wait(), second.wait(), other.wait()), 15
                )
                assert [result.version for result in results] == [1, 2, 1]
                assert results[0].outcome == "done"
                assert results[1].outcome == "kept"
                assert len(lifecycle.history(ConcurrentOrder, "a")) == 2
                assert len(lifecycle.history(ConcurrentOrder, "b")) == 1
                process = await run.process()
                assert process is not None
                assert all(len(job.attempts) == 1 for job in await process.jobs())
                name = f"{ConcurrentOrder.__module__}.{ConcurrentOrder.__qualname__}"
                records = storage.flows_for_entity(entity_type=name, entity_id="a")
                assert {record.process_id for record in records} <= {
                    first.pid,
                    second_instance.pid,
                }
                assert records[0].finished_at is not None
                assert records[1].started_at is not None
                assert records[0].finished_at <= records[1].started_at
            finally:
                first.terminate()
                second_instance.terminate()

    asyncio.run(check())


@job
async def interruptible(path: str) -> int:
    Path(path).write_text("effect happened")
    await asyncio.Event().wait()
    return 7


class RecoverableOrder(Entity):
    state: Status = Status.READY
    quantity: int = 0

    @flow(is_creation=True)
    def create(self, marker: str) -> FlowPlan:
        return FlowPlan(sequence(interruptible, keep), marker)

    @flow
    def follow(self) -> FlowDecision:
        return stay(outcome="after")


def recoverable_scheduler(path: Path) -> tuple[Scheduler, FlowCoordinator]:
    scheduler = Scheduler(SQLiteStorage(path))
    scheduler.register(interruptible, keep)
    coordinator = FlowCoordinator(scheduler)
    coordinator.register(RecoverableOrder.create, RecoverableOrder.follow)
    return scheduler, coordinator


def test_worker_crash_blocks_inline_flow_until_verified_result(tmp_path: Path) -> None:
    script = """
import asyncio
import sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from test_flow_dag import recoverable_scheduler, Worker
scheduler, _ = recoverable_scheduler(Path(sys.argv[2]))
asyncio.run(Worker(scheduler, lease_seconds=0.2, heartbeat_seconds=0.02).run_one())
"""

    async def check() -> None:
        path = tmp_path / "shared.db"
        storage = database(path)
        lifecycle = FastLifecycle(storage)
        _, coordinator = recoverable_scheduler(path)
        marker = tmp_path / "effect"
        handle = await client_for(coordinator).dispatch(
            RecoverableOrder.create,
            entity_id="order",
            idempotency_key="create",
            marker=str(marker),
        )
        assert await coordinator.run_one()

        async def wait_for_effect() -> None:
            while not marker.exists():
                await asyncio.sleep(0.01)

        args = [sys.executable, "-c", script, str(Path(__file__).parent), str(path)]
        with subprocess.Popen(args) as child:
            try:
                await asyncio.wait_for(wait_for_effect(), 5)
            finally:
                child.kill()

        scheduler, restarted = recoverable_scheduler(path)
        handle = restarted.get_execution(handle.id)
        worker = Worker(scheduler)
        following = await lifecycle.dispatch(
            RecoverableOrder.follow, entity_id="order", idempotency_key="next"
        )
        try:

            async def wait_for_uncertainty() -> None:
                while (await handle.status())[0] == "running":
                    assert not await restarted.run_one()
                    await asyncio.sleep(0.02)

            await asyncio.wait_for(wait_for_uncertainty(), 5)
            assert (await handle.status())[0] == "uncertain"
            assert (await following.status())[0] == "pending"
            assert not await worker.run_one()
            process = await handle.process()
            assert process is not None
            interrupted = (await process.jobs())[0]
            assert len(interrupted.attempts) == 1
            with pytest.raises(TypeError, match="Invalid output"):
                await process.resolve_uncertain(
                    interrupted.id,
                    actor="operator",
                    reason="checked",
                    action="result",
                    result="wrong",
                )
            await process.resolve_uncertain(
                interrupted.id,
                actor="operator",
                reason="confirmed by provider",
                action="result",
                result=7,
            )
            assert await worker.run_one()
            assert await restarted.run_one()
            assert (await handle.wait()).version == 1
            assert await restarted.run_one()
            assert (await asyncio.wait_for(following.wait(), 2)).version == 2
            assert (await process.jobs())[0].attempts == interrupted.attempts
        finally:
            await lifecycle.aclose()

    asyncio.run(check())


def test_dag_flow_uses_registered_version_and_preserves_fifo(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        other = FlowCoordinator(scheduler)
        other.register(Order.update, version="2")
        ahead = await client_for(other).dispatch(
            Order.update,
            entity_id="order",
            idempotency_key="v2",
            quantity=1,
            expected_version=1,
        )
        behind = await client_for(coordinator).dispatch(
            Order.update,
            entity_id="order",
            idempotency_key="v1",
            quantity=2,
            expected_version=1,
        )
        assert not await coordinator.run_one()
        with pytest.raises(IdempotencyConflictError):
            await client_for(coordinator).dispatch(
                Order.update,
                entity_id="order",
                idempotency_key="v2",
                quantity=1,
                expected_version=1,
            )
        coordinator.register(Order.update, version="2")
        assert await coordinator.run_one()
        assert await Worker(scheduler).run_one()
        assert await coordinator.run_one()
        assert await coordinator.run_one()
        assert (await ahead.wait()).version == 2
        with pytest.raises(FlowError, match="expected version 1"):
            await behind.wait()
        assert await behind.process() is None
        assert not await Worker(scheduler).run_one()

    asyncio.run(check())


def test_dispatch_routes_registered_dag_and_waits_for_entity_commit(
    tmp_path: Path,
) -> None:
    async def check() -> None:
        path = tmp_path / "shared.db"
        storage = database(path)
        submitter = FlowCoordinator(Scheduler(storage))
        submitter.register(Order.fulfill, version="2")
        lifecycle = FastLifecycle(storage, flow_coordinator=submitter)
        await create(FastLifecycle(storage))

        _, scheduler, remote = setup(path)
        remote.register(Order.fulfill, version="2")
        original = await lifecycle.dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="confirm",
            expected_version=1,
            quantity=2,
        )
        assert await remote.run_one()
        assert len(lifecycle.history(Order, "order")) == 1
        equivalent = await lifecycle.dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="confirm",
            expected_version=1,
            quantity=2,
        )
        assert original.id == equivalent.id
        worker = Worker(scheduler)
        while await worker.run_one():
            pass
        assert (await original.status())[0] == "running"
        assert await remote.run_one()
        result, duplicate = await asyncio.wait_for(
            asyncio.gather(original.wait(), equivalent.wait()), 3
        )
        assert (result.outcome, result.result, result.version) == (
            "done",
            {"quantity": 34},
            2,
        )
        assert not result.duplicate
        assert duplicate.duplicate
        assert len(lifecycle.history(Order, "order")) == 2

    asyncio.run(check())


def test_dispatch_coordinator_uses_lifecycle_storage(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "entities.db")
    different = SQLiteStorage(tmp_path / "other.db")
    with pytest.raises(ValueError, match="same storage"):
        FastLifecycle(storage, flow_coordinator=FlowCoordinator(Scheduler(different)))


def test_service_uses_the_return_value_to_select_dag_execution(tmp_path: Path) -> None:
    class Dynamic(Order):
        @flow(is_creation=True)
        def create_plan(self, value: int) -> object:
            return FlowPlan(keep, value)

    async def check() -> None:
        lifecycle = FastLifecycle(database(tmp_path / "flow.db"))
        result = await dispatch_and_wait(
            lifecycle,
            Dynamic.create_plan,
            entity_id="order",
            idempotency_key="create",
            value=2,
        )
        assert result.outcome == "kept"
        assert result.version == 1

    asyncio.run(check())


def test_dispatch_waits_for_an_explicit_service(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "flow.db"
        storage = database(path)
        client = FastLifecycle(storage)
        await create(client)

        standalone = Scheduler(storage)
        standalone.register(increment)
        independent = await standalone.schedule(increment, input=3)
        command = await client.dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="confirm",
            expected_version=1,
            quantity=2,
        )
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(command.wait(), 0.25)
        duplicate = await client.dispatch(
            Order.fulfill,
            entity_id="order",
            idempotency_key="confirm",
            expected_version=1,
            quantity=2,
        )
        assert duplicate.id == command.id
        assert await duplicate.status() == ("pending", None)
        assert await duplicate.process() is None

        server = FastLifecycle(SQLiteStorage(path))
        service = asyncio.create_task(server.serve())
        try:
            result = await asyncio.wait_for(command.wait(), 5)
            assert result.version == 2
            assert result.outcome == "done"
            assert result.result == {"quantity": 34}
            assert (await independent.status())[0] == "pending"
            assert (await duplicate.wait()).duplicate
            process = await client.get_execution(duplicate.id).process()
            assert process is not None
            assert [job.status for job in await process.jobs()] == ["succeeded"] * 4
        finally:
            await server.aclose()
            await service

    asyncio.run(check())


class VersionedOrder(Entity):
    state: Status = Status.READY

    @flow(is_creation=True, version="2")
    def create(self, quantity: int) -> FlowPlan:
        return FlowPlan(stay_final, quantity)


@job
def stay_final(quantity: int) -> FlowDecision:
    return stay(outcome="created", result=quantity)


def test_automatic_runtime_resumes_configured_flow_version(tmp_path: Path) -> None:
    async def check() -> None:
        storage = database(tmp_path / "flow.db")
        submitter = FastLifecycle(storage)
        execution = await submitter.dispatch(
            VersionedOrder.create,
            entity_id="order",
            idempotency_key="create",
            quantity=7,
        )
        lifecycle = FastLifecycle(storage)
        service = asyncio.create_task(lifecycle.serve())
        try:
            result = await asyncio.wait_for(
                lifecycle.get_execution(execution.id).wait(), 5
            )
            assert (result.outcome, result.result, result.version) == ("created", 7, 1)
            with pytest.raises(FlowError, match="service is already running"):
                await lifecycle.serve()
        finally:
            await lifecycle.aclose()
            await service

    asyncio.run(check())


def test_cancelling_automatic_dispatch_leaves_dag_running(tmp_path: Path) -> None:
    async def check() -> None:
        storage = database(tmp_path / "flow.db")
        started, release = asyncio.Event(), asyncio.Event()

        @job
        async def paused(value: int) -> FlowDecision:
            started.set()
            await release.wait()
            return stay(outcome="finished", result=value)

        class PausedOrder(Entity):
            state: Status = Status.READY

            @flow(is_creation=True)
            def create(self, quantity: int) -> FlowPlan:
                return FlowPlan(paused, quantity)

        lifecycle = FastLifecycle(storage)
        service = asyncio.create_task(lifecycle.serve())
        try:
            command = await lifecycle.dispatch(
                PausedOrder.create,
                entity_id="order",
                idempotency_key="create",
                quantity=5,
            )
            dispatch = asyncio.create_task(command.wait())
            try:
                await asyncio.wait_for(started.wait(), 5)
                dispatch.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await dispatch
                release.set()
                result = await asyncio.wait_for(
                    lifecycle.get_execution(command.id).wait(), 5
                )
                assert (result.outcome, result.result) == ("finished", 5)
            finally:
                dispatch.cancel()
                release.set()
                await asyncio.gather(dispatch, return_exceptions=True)
        finally:
            await lifecycle.aclose()
            await service

    asyncio.run(check())


def test_service_surfaces_unexpected_daemon_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fail_polling(worker: Worker) -> bool:
        raise RuntimeError("worker stopped")

    monkeypatch.setattr(Worker, "run_one", fail_polling)
    lifecycle = FastLifecycle(database(tmp_path / "flow.db"))
    with pytest.raises(RuntimeError, match="worker stopped"):
        asyncio.run(lifecycle.serve())


def test_v9_upgrade_resumes_a_queued_dag_without_repeating_jobs(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "upgrade.db"
        storage = database(path)
        lifecycle, scheduler, coordinator = setup(path)
        await create(lifecycle)
        execution = await lifecycle.dispatch(
            Order.update,
            entity_id="order",
            idempotency_key="dag",
            quantity=5,
            kind="retry",
        )
        assert await coordinator.run_one()
        assert await Worker(scheduler).run_one()
        with sqlite3.connect(path) as db:
            db.execute(
                "ALTER TABLE fastlifecycle_flow_queue "
                "RENAME COLUMN flow_version TO dag_version"
            )
            db.execute("UPDATE fastlifecycle_schema_version SET version=9")
        storage.migrate()
        assert await Worker(scheduler).run_one()
        assert await coordinator.run_one()
        process = await lifecycle.get_execution(execution.id).process()
        assert process is not None
        assert [len(job.attempts) for job in await process.jobs()] == [1, 1]
        assert (await execution.wait()).version == 2

    asyncio.run(check())


def test_ordinary_flow_rolls_back_if_queue_completion_fails(tmp_path: Path) -> None:
    async def check() -> None:
        path = tmp_path / "ordinary.db"
        storage = database(path)
        lifecycle = FastLifecycle(storage)
        with sqlite3.connect(path) as db:
            db.execute(
                "CREATE TRIGGER fail_completion BEFORE UPDATE OF status "
                "ON fastlifecycle_flow_queue WHEN NEW.status='completed' "
                "BEGIN SELECT RAISE(ABORT, 'cannot close command'); END"
            )
        execution = await lifecycle.dispatch(
            Order.create, entity_id="order", idempotency_key="create"
        )
        service = asyncio.create_task(lifecycle.serve())
        try:
            with pytest.raises(FlowError, match=r"uncertain.*cannot close command"):
                await asyncio.wait_for(execution.wait(), 5)
            assert lifecycle.get(Order, "order") is None
            assert lifecycle.history(Order, "order") == []
        finally:
            await lifecycle.aclose()
            with pytest.raises(sqlite3.IntegrityError, match="cannot close command"):
                await service

    asyncio.run(check())
