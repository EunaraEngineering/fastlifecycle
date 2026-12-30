"""Version DAGs across deployments sharing a real SQLite database."""

import asyncio
import json
import sqlite3
import time
from pathlib import Path
from threading import Event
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
    parallel,
    sequence,
    stay,
    transition_to,
)
from fastlifecycle.application import flow_runtime
from fastlifecycle.execution.process import Executable
from fastlifecycle.persistence import definition_sqlite
from fastlifecycle.persistence.sqlite import SQLiteSettings, SQLiteStorage


class Status(State):
    NEW = "new"
    DONE = "done"


def order_for(
    dag: Executable, *, renamed: bool = False, other: Executable | None = None
) -> Flow:
    def build(self: Entity, value: int) -> int:
        return value

    class Order(Entity):
        state: Status = Status.NEW

        if renamed:
            receive = flow(is_creation=True, dag=dag)(build)
        else:
            create = flow(is_creation=True, dag=dag)(build)
        if other is not None:
            report = flow(is_creation=True, dag=other)(build)

    return Order.receive if renamed else Order.create


def test_deployed_revisions_keep_running_and_queued_work(tmp_path: Path) -> None:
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
        await old_coordinator._prepare_declared_dags()
        await new_coordinator._prepare_declared_dags()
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


def test_deployment_only_waits_for_and_pauses_affected_flows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @job
    def normalize(value: int) -> int:
        return value + 1

    async def check() -> None:
        original_started = asyncio.Event()
        release_original = asyncio.Event()
        report_started = asyncio.Event()
        release_report = asyncio.Event()

        @job
        async def original_step(value: int) -> int:
            original_started.set()
            await release_original.wait()
            return value

        @job
        def finish(value: int) -> FlowDecision:
            return stay(outcome="created", result=value)

        @job
        def combine(values: list[int]) -> FlowDecision:
            return stay(outcome="created", result=sum(values))

        @job
        async def run_report(value: int) -> FlowDecision:
            report_started.set()
            await release_report.wait()
            return stay(outcome="reported", result=value)

        path = tmp_path / "graph-change.db"
        old_storage, new_storage = SQLiteStorage(path), SQLiteStorage(path)
        old_storage.migrate()
        old_flow = order_for(sequence(original_step, finish), other=run_report)
        assert old_flow.owner is not None
        old_report = old_flow.owner.__dict__["report"]
        old_scheduler = Scheduler(old_storage)
        old_scheduler.register(original_step, finish, normalize, run_report)
        old_coordinator = FlowCoordinator(old_scheduler)
        old_coordinator.register(old_flow, old_report)
        old_app = FastLifecycle(old_storage, flow_coordinator=old_coordinator)
        old = await old_app.dispatch(
            old_flow, entity_id="old", idempotency_key="create", value=3
        )
        assert await old_coordinator.run_one()
        worker = Worker(old_scheduler)
        running = asyncio.create_task(worker.run_one())
        standalone = await old_scheduler.schedule(normalize, input=4)

        updated_flow = order_for(
            sequence(parallel(normalize, normalize), combine),
            other=run_report,
        )
        assert updated_flow.owner is not None
        updated_report = updated_flow.owner.__dict__["report"]
        monkeypatch.setattr(
            flow_runtime, "_loaded_flows", lambda: [updated_flow, updated_report]
        )
        monkeypatch.setattr(
            flow_runtime, "_loaded_jobs", lambda: [normalize, combine, run_report]
        )
        new_app = FastLifecycle(new_storage)
        report = await asyncio.wait_for(
            new_app.dispatch(
                updated_report,
                entity_id="unrelated",
                idempotency_key="report",
                value=10,
            ),
            5,
        )
        service = asyncio.create_task(new_app.serve())
        try:
            await asyncio.wait_for(original_started.wait(), 5)
            await asyncio.wait_for(wait_for_drain(new_storage), 5)
            assert not service.done()
            queued = await old_app.dispatch(
                old_flow, entity_id="queued", idempotency_key="create", value=7
            )
            same_entity = await new_app.dispatch(
                updated_report, entity_id="queued", idempotency_key="report", value=9
            )
            await asyncio.wait_for(report_started.wait(), 5)
            assert await report.status() == ("running", None)
            assert not await old_coordinator.run_one()
            assert await queued.status() == ("pending", None)
            assert await same_entity.status() == ("pending", None)
            with sqlite3.connect(path) as db:
                assert db.execute(
                    "SELECT flow FROM fastlifecycle_dag_revisions "
                    "WHERE entity_type != ''"
                ).fetchall() == [("create",), ("report",)]
                assert {
                    row[0]
                    for row in db.execute(
                        "SELECT flow FROM fastlifecycle_definition_drains"
                    )
                } == {"create"}
            assert await worker.run_one()
            assert await standalone.wait() == 5
            release_original.set()
            assert await running
            assert await worker.run_one()
            await old_coordinator.run_one()
            assert (await asyncio.wait_for(old.wait(), 5)).result == 3

            new = await new_app.dispatch(
                updated_flow, entity_id="new", idempotency_key="updated", value=3
            )
            assert (await asyncio.wait_for(new.wait(), 5)).result == 8
            assert await report.status() == ("running", None)
            release_report.set()
            assert (await asyncio.wait_for(report.wait(), 5)).result == 10
            assert await old_coordinator.run_one()
            assert await worker.run_one()
            assert await worker.run_one()
            await old_coordinator.run_one()
            assert (await asyncio.wait_for(queued.wait(), 5)).result == 7
        finally:
            release_original.set()
            release_report.set()
            await running
            await new_app.aclose()
            await service
        with sqlite3.connect(path) as db:
            assert db.execute(
                "SELECT flow FROM fastlifecycle_dag_revisions "
                "WHERE entity_type != '' ORDER BY id"
            ).fetchall() == [("create",), ("report",), ("create",)]

    asyncio.run(check())


def test_new_flow_name_runs_while_original_name_drains(tmp_path: Path) -> None:
    @job
    def finish(value: int) -> FlowDecision:
        return stay(outcome="created", result=value)

    @job
    def receive(value: int) -> FlowDecision:
        return stay(outcome="received", result=value * 2)

    async def check() -> None:
        path = tmp_path / "new-name.db"
        original_storage, new_storage = SQLiteStorage(path), SQLiteStorage(path)
        original_storage.migrate()
        old_scheduler, new_scheduler = (
            Scheduler(original_storage),
            Scheduler(new_storage),
        )
        old_scheduler.register(finish)
        new_scheduler.register(receive)
        original = order_for(finish)
        named_flow = order_for(receive, renamed=True)
        old_coordinator = FlowCoordinator(old_scheduler)
        old_coordinator.register(original)
        new_coordinator = FlowCoordinator(new_scheduler)
        new_coordinator.register(named_flow)
        old_app = FastLifecycle(original_storage, flow_coordinator=old_coordinator)
        new_app = FastLifecycle(new_storage, flow_coordinator=new_coordinator)

        active = await old_app.dispatch(
            original, entity_id="active", idempotency_key="create", value=2
        )
        assert await old_coordinator.run_one()
        pending = await old_app.dispatch(
            original, entity_id="pending", idempotency_key="create", value=3
        )

        new = await asyncio.wait_for(
            new_app.dispatch(
                named_flow, entity_id="new", idempotency_key="receive", value=4
            ),
            5,
        )
        assert await new_coordinator.run_one()
        assert await Worker(new_scheduler).run_one()
        assert await new_coordinator.run_one()
        assert (await new.wait()).result == 8
        assert await active.status() == ("running", None)
        assert await pending.status() == ("pending", None)

        old_worker = Worker(old_scheduler)
        assert await old_worker.run_one()
        assert await old_coordinator.run_one()
        assert (await active.wait()).result == 2
        assert await old_coordinator.run_one()
        assert await old_worker.run_one()
        assert await old_coordinator.run_one()
        assert (await pending.wait()).result == 3

        with sqlite3.connect(path) as db:
            assert db.execute(
                "SELECT flow FROM fastlifecycle_dag_revisions ORDER BY id"
            ).fetchall() == [("create",), ("receive",)]
            assert db.execute(
                "SELECT flow,status FROM fastlifecycle_flow_queue ORDER BY id"
            ).fetchall() == [
                ("create", "completed"),
                ("create", "completed"),
                ("receive", "completed"),
            ]
            assert (
                db.execute("SELECT 1 FROM fastlifecycle_definition_drains").fetchone()
                is None
            )

    asyncio.run(check())


async def wait_for_drain(storage: SQLiteStorage) -> None:
    while True:
        with storage._connect() as db:
            if db.execute(
                "SELECT 1 FROM fastlifecycle_definition_drains WHERE expires_at>?",
                (time.time(),),
            ).fetchone():
                return
        await asyncio.sleep(0.01)


def test_stopping_waiting_service_releases_its_drain(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @job
    def finish(value: int) -> FlowDecision:
        return stay(outcome="created", result=value)

    @job
    def replacement_finish(value: int) -> FlowDecision:
        return stay(outcome="created", result=value)

    async def check() -> None:
        storage = SQLiteStorage(tmp_path / "cancel.db")
        storage.migrate()
        scheduler = Scheduler(storage)
        scheduler.register(finish)
        original = order_for(finish)
        coordinator = FlowCoordinator(scheduler)
        coordinator.register(original)
        old_service = FastLifecycle(storage, flow_coordinator=coordinator)
        active = await old_service.dispatch(
            original, entity_id="active", idempotency_key="create", value=1
        )
        assert await coordinator.run_one()
        pending = await old_service.dispatch(
            original, entity_id="pending", idempotency_key="create", value=2
        )

        updated = order_for(replacement_finish)
        monkeypatch.setattr(flow_runtime, "_loaded_flows", lambda: [updated])
        monkeypatch.setattr(flow_runtime, "_loaded_jobs", lambda: [replacement_finish])
        app = FastLifecycle(SQLiteStorage(storage.path))
        service = asyncio.create_task(app.serve())
        try:
            await asyncio.wait_for(wait_for_drain(storage), 5)
            assert not await coordinator.run_one()
        finally:
            await asyncio.wait_for(app.aclose(), 5)
            await service

        with storage._connect() as db:
            assert (
                db.execute("SELECT 1 FROM fastlifecycle_definition_drains").fetchone()
                is None
            )
            assert (
                db.execute("SELECT flow FROM fastlifecycle_dag_revisions").fetchall()[
                    0
                ]["flow"]
                == "create"
            )
            scope = coordinator._key(original, "1")[:2]
            db.execute(
                "INSERT INTO fastlifecycle_definition_drains "
                "VALUES ('exited', ?, ?, 0)",
                scope,
            )
        assert await active.status() == ("running", None)
        assert await coordinator.run_one()
        assert await pending.status() == ("running", None)

    asyncio.run(check())


def test_v12_upgrade_replaces_global_deployment_leases(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "v12.db")
    storage.migrate()
    with storage._connect() as db:
        db.execute("DROP TABLE fastlifecycle_definition_drains")
        db.execute(
            "CREATE TABLE fastlifecycle_definition_drains "
            "(token TEXT PRIMARY KEY, expires_at REAL NOT NULL)"
        )
        db.execute(
            "INSERT INTO fastlifecycle_definition_drains VALUES ('old', ?)",
            (time.time() + 60,),
        )
        db.execute("UPDATE fastlifecycle_schema_version SET version=12")

    storage.migrate()
    storage.check_compatible()
    with storage._connect() as db:
        assert (
            db.execute("SELECT 1 FROM fastlifecycle_definition_drains").fetchone()
            is None
        )
        assert {
            row["name"]
            for row in db.execute("PRAGMA table_info(fastlifecycle_definition_drains)")
        } == {"token", "entity_type", "flow", "expires_at"}


def test_deployment_writer_lock_blocks_dispatch_from_another_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    @job
    def finish(value: int) -> FlowDecision:
        return stay(outcome="created", result=value)

    @job
    def updated_finish(value: int) -> FlowDecision:
        return stay(outcome="created", result=value + 1)

    entered, release = Event(), Event()
    in_progress = definition_sqlite._executions_in_progress

    def hold_lock(db: sqlite3.Connection, affected: set[tuple[str, str]]) -> bool:
        active = in_progress(db, affected)
        entered.set()
        assert release.wait(5)
        return active

    async def check() -> None:
        path = tmp_path / "locked.db"
        store = SQLiteStorage(SQLiteSettings(path, timeout_seconds=0.05))
        store.migrate()
        scheduler = Scheduler(store)
        scheduler.register(finish)
        original = order_for(finish)
        old = FlowCoordinator(scheduler)
        old.register(original)
        await old._prepare_declared_dags()
        app = FastLifecycle(store, flow_coordinator=old)

        other_scheduler = Scheduler(SQLiteStorage(path))
        other_scheduler.register(updated_finish)
        new = FlowCoordinator(other_scheduler)
        new.register(order_for(updated_finish))
        monkeypatch.setattr(definition_sqlite, "_executions_in_progress", hold_lock)

        publication = asyncio.create_task(new._prepare_declared_dags())
        try:
            assert await asyncio.to_thread(entered.wait, 5)
            with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                await app.dispatch(
                    original, entity_id="order", idempotency_key="create", value=1
                )
            with pytest.raises(sqlite3.OperationalError, match="database is locked"):
                await Worker(scheduler).run_one()
            with sqlite3.connect(path) as db:
                assert db.execute(
                    "SELECT flow FROM fastlifecycle_dag_revisions"
                ).fetchall() == [("create",)]
        finally:
            release.set()
            await publication
        execution = await app.dispatch(
            original, entity_id="order", idempotency_key="create", value=1
        )
        assert await execution.status() == ("pending", None)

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
            db.execute("DROP TABLE fastlifecycle_definition_drains")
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
