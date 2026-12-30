"""Version DAGs across deployments sharing a real SQLite database."""

import asyncio
import json
import sqlite3
from pathlib import Path
from typing import TypedDict

import pytest

from fastlifecycle import (
    Entity,
    FastLifecycle,
    Flow,
    FlowCoordinator,
    FlowDecision,
    FlowInputError,
    Scheduler,
    State,
    Worker,
    flow,
    job,
    sequence,
    stay,
    transition_to,
)
from fastlifecycle.application import flow_runtime
from fastlifecycle.execution.process import Executable
from fastlifecycle.persistence.sqlite import SQLiteStorage


class Status(State):
    NEW = "new"
    DONE = "done"


def order_for(dag: Executable) -> Flow:
    class Order(Entity):
        state: Status = Status.NEW

        @flow(is_creation=True, dag=dag)
        def create(self, value: int) -> int:
            return value

    return Order.create


def test_rolling_deploy_keeps_running_and_queued_dag_revisions(tmp_path: Path) -> None:
    async def check() -> None:
        running = asyncio.Event()
        release = asyncio.Event()

        @job(name="orders.amount")
        async def old_amount(value: int) -> int:
            running.set()
            await release.wait()
            return value + 1

        @job(name="orders.amount", version="2")
        def new_amount(value: int) -> int:
            return value + 100

        @job
        def finish(value: int) -> FlowDecision:
            return stay(outcome="created", result=value)

        @job
        def normalize(value: int) -> int:
            return value + 10

        path = tmp_path / "deploy.db"
        old_storage, new_storage = SQLiteStorage(path), SQLiteStorage(path)
        old_storage.migrate()
        old_scheduler, new_scheduler = Scheduler(old_storage), Scheduler(new_storage)
        old_scheduler.register(old_amount, finish)
        new_scheduler.register(new_amount, normalize, finish)
        old_flow = order_for(sequence(old_amount, finish))
        new_flow = order_for(sequence(new_amount, normalize, finish))
        old_coordinator = FlowCoordinator(old_scheduler)
        old_coordinator.register(old_flow)
        new_coordinator = FlowCoordinator(new_scheduler)
        new_coordinator.register(new_flow)
        old_app = FastLifecycle(old_storage, flow_coordinator=old_coordinator)
        new_app = FastLifecycle(new_storage, flow_coordinator=new_coordinator)

        old = await old_app.dispatch(
            old_flow, entity_id="old", idempotency_key="key", value=5
        )
        assert await old_coordinator.run_one()
        old_worker, new_worker = Worker(old_scheduler), Worker(new_scheduler)
        executing = asyncio.create_task(old_worker.run_one())
        try:
            await asyncio.wait_for(running.wait(), 5)
            queued = await old_app.dispatch(
                old_flow, entity_id="queued", idempotency_key="key", value=7
            )
            new = await new_app.dispatch(
                new_flow, entity_id="new", idempotency_key="key", value=5
            )
            replay = await new_app.dispatch(
                new_flow, entity_id="old", idempotency_key="key", value=5
            )
            assert replay.id == old.id
            assert await new_coordinator.run_one()
            assert not await new_coordinator.run_one()
            assert await queued.status() == ("pending", None)
            assert await new_worker.run_one()
            assert await new_worker.run_one()
            assert await new_worker.run_one()
            assert await new_coordinator.run_one()
            assert (await new.wait()).result == 115
        finally:
            release.set()
            assert await executing

        assert await new_worker.run_one()
        assert await new_coordinator.run_one()
        assert (await old.wait()).result == 6
        assert (await replay.wait()).duplicate
        assert await old_coordinator.run_one()
        assert await old_worker.run_one()
        assert await new_worker.run_one()
        assert await new_coordinator.run_one()
        assert (await queued.wait()).result == 8

        with sqlite3.connect(path) as db:
            revisions = db.execute(
                "SELECT id,graph_json FROM fastlifecycle_dag_revisions ORDER BY id"
            ).fetchall()
            prior_id, latest_id = (row[0] for row in revisions)
            assert [len(json.loads(row[1])) for row in revisions] == [2, 3]
            assert [json.loads(row[1])[0][:2] for row in revisions] == [
                ["orders.amount", "1"],
                ["orders.amount", "2"],
            ]
            assert db.execute(
                "SELECT q.entity_id,q.dag_revision_id,p.dag_revision_id "
                "FROM fastlifecycle_flow_queue q JOIN fastlifecycle_flow_dags l "
                "ON l.command_id=q.id JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "ORDER BY q.id"
            ).fetchall() == [
                ("old", prior_id, prior_id),
                ("queued", prior_id, prior_id),
                ("new", latest_id, latest_id),
            ]
            assert db.execute(
                "SELECT COUNT(*) FROM fastlifecycle_definition_migrations"
            ).fetchone() == (2,)
        previous_owner = old_flow.owner
        assert previous_owner is not None
        entity_type = f"{previous_owner.__module__}.{previous_owner.__qualname__}"
        [record] = old_storage.flows_for_entity(
            entity_type=entity_type, entity_id="old"
        )
        assert record.dag_revision_id == prior_id

    asyncio.run(check())


class PriorResult(TypedDict):
    amounts: list[int]


class ChangedResult(TypedDict):
    amounts: list[str]


def test_incompatible_job_contract_aborts_entire_startup_migration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @job(name="orders.check")
    def old_check(value: int) -> PriorResult:
        return {"amounts": [value]}

    @job(name="orders.check", version="2")
    def changed_check(value: int) -> ChangedResult:
        return {"amounts": [str(value)]}

    @job
    def added(value: int) -> int:
        return value

    @job
    def finish(value: object) -> FlowDecision:
        return stay(outcome="checked", result=value)

    path = tmp_path / "conflict.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    scheduler = Scheduler(storage)
    scheduler.register(old_check, finish)
    execution = asyncio.run(scheduler.schedule(sequence(old_check, finish), input=12))

    async def unexpected(worker: Worker) -> bool:
        raise AssertionError("No worker may poll after a failed definition migration.")

    current = order_for(sequence(added, changed_check, finish))
    monkeypatch.setattr(flow_runtime, "_loaded_flows", lambda: [current])
    monkeypatch.setattr(
        flow_runtime, "_loaded_jobs", lambda: [added, changed_check, finish]
    )
    monkeypatch.setattr(Worker, "run_one", unexpected)
    with pytest.raises(
        FlowInputError, match=r"orders.check.*Give the changed job a new name"
    ):
        asyncio.run(FastLifecycle(storage).serve())

    with sqlite3.connect(path) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM fastlifecycle_definition_migrations"
        ).fetchone() == (1,)
        assert db.execute(
            "SELECT COUNT(*) FROM fastlifecycle_dag_revisions"
        ).fetchone() == (1,)
        (contract,) = db.execute(
            "SELECT contract_json FROM fastlifecycle_job_contracts WHERE name=?",
            ("orders.check",),
        ).fetchone()
        assert json.loads(contract)["return"]["typed_dict"]["amounts"]["type"][
            "arguments"
        ] == [{"type": "builtins.int"}]
        assert db.execute(
            "SELECT COUNT(*) FROM fastlifecycle_job_contracts"
        ).fetchone() == (2,)
    assert asyncio.run(execution.status()) == ("pending", None, None)


def test_concurrent_schedulers_publish_one_revision_and_migration(
    tmp_path: Path,
) -> None:
    @job
    def amount(value: int) -> int:
        return value

    async def check() -> None:
        path = tmp_path / "concurrent.db"
        first, second = SQLiteStorage(path), SQLiteStorage(path)
        await asyncio.gather(
            asyncio.to_thread(first.migrate), asyncio.to_thread(second.migrate)
        )
        left, right = Scheduler(first), Scheduler(second)
        left.register(amount)
        right.register(amount)
        a, b = await asyncio.gather(
            left.schedule(amount, input=1, idempotency_key="same"),
            right.schedule(amount, input=1, idempotency_key="same"),
        )
        assert a.id == b.id
        with sqlite3.connect(path) as db:
            assert db.execute(
                "SELECT COUNT(*) FROM fastlifecycle_definition_migrations"
            ).fetchone() == (1,)
            assert db.execute(
                "SELECT COUNT(*) FROM fastlifecycle_dag_revisions"
            ).fetchone() == (1,)
            assert db.execute(
                "SELECT COUNT(*) FROM fastlifecycle_processes"
            ).fetchone() == (1,)

    asyncio.run(check())


def test_v10_upgrade_resumes_an_attached_declared_dag(tmp_path: Path) -> None:
    @job
    def amount(value: int) -> int:
        return value + 1

    @job
    def finish(value: int) -> FlowDecision:
        return transition_to(Status.DONE, outcome="finished", result=value)

    class LegacyOrder(Entity):
        state: Status = Status.NEW

        @flow(is_creation=True)
        def create(self) -> FlowDecision:
            return stay(outcome="created")

        @flow(dag=sequence(amount, finish), from_states=(Status.NEW,))
        def update(self, value: int) -> int:
            return value

    async def check() -> None:
        path = tmp_path / "v10.db"
        storage = SQLiteStorage(path)
        storage.migrate()

        def release() -> tuple[FastLifecycle, FlowCoordinator, Worker]:
            scheduler = Scheduler(storage)
            scheduler.register(amount, finish)
            coordinator = FlowCoordinator(scheduler)
            coordinator.register(LegacyOrder.create, LegacyOrder.update)
            return (
                FastLifecycle(storage, flow_coordinator=coordinator),
                coordinator,
                Worker(scheduler),
            )

        app, before, worker = release()
        creation = await app.dispatch(
            LegacyOrder.create, entity_id="legacy", idempotency_key="create"
        )
        assert await before.run_one()
        assert (await creation.wait()).version == 1
        execution = await app.dispatch(
            LegacyOrder.update, entity_id="legacy", idempotency_key="update", value=5
        )
        assert await before.run_one()
        assert await worker.run_one()
        with sqlite3.connect(path) as db:
            db.execute(
                "ALTER TABLE fastlifecycle_flow_queue DROP COLUMN dag_revision_id"
            )
            db.execute(
                "ALTER TABLE fastlifecycle_processes DROP COLUMN dag_revision_id"
            )
            db.execute("DROP TABLE fastlifecycle_dag_revisions")
            db.execute("DROP TABLE fastlifecycle_job_contracts")
            db.execute("DROP TABLE fastlifecycle_definition_migrations")
            db.execute("UPDATE fastlifecycle_schema_version SET version=10")

        storage.migrate()
        app, upgraded, worker = release()
        assert not await upgraded.run_one()
        assert await worker.run_one()
        assert await upgraded.run_one()
        resumed = app.get_execution(execution.id)
        result = await resumed.wait()
        assert (result.result, result.version, result.target_state) == (
            6,
            2,
            Status.DONE,
        )
        with sqlite3.connect(path) as db:
            state, payload, version = db.execute(
                "SELECT state, data_json, version FROM fastlifecycle_entities"
            ).fetchone()
        assert (state, json.loads(payload)["state"], version) == ("done", "done", 2)
        process = await resumed.process()
        assert process is not None
        assert [len(item.attempts) for item in await process.jobs()] == [1, 1]

    asyncio.run(check())
