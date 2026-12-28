"""SQLite job origin migration and experimental entity inspection."""

import asyncio
import sqlite3
from pathlib import Path
from typing import TypedDict

import pytest
from flow_support import dispatch_and_wait

from fastlifecycle import Entity, FastLifecycle, SchemaNotReadyError, State, flow, stay
from fastlifecycle.domain.entity import Job
from fastlifecycle.persistence.sqlite import SQLiteStorage


class OrderState(State):
    NEW = "new"


class Order(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def receive(self) -> object:
        return stay(outcome="received", jobs=(Job("a", "1", {}), Job("b", "1", {})))

    @flow
    def receive_more(self) -> object:
        return stay(outcome="received", jobs=(Job("a", "1", {}), Job("b", "1", {})))


def make_v3(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        SQLiteStorage._apply_v1(connection)
        SQLiteStorage._apply_v2(connection)
        connection.execute(
            "CREATE TABLE fastlifecycle_schema_version (version INTEGER)"
        )
        connection.execute("INSERT INTO fastlifecycle_schema_version VALUES (3)")
        connection.execute(
            "CREATE TABLE fastlifecycle_jobs (id INTEGER PRIMARY KEY, "
            "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
            "entity_version INTEGER NOT NULL, name TEXT NOT NULL, "
            "definition_version TEXT NOT NULL, payload_json TEXT NOT NULL, "
            "status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, "
            "lease_token TEXT, lease_until REAL, result_json TEXT, error TEXT)"
        )
        connection.execute("CREATE TABLE application_data (value TEXT)")
        connection.execute("INSERT INTO application_data VALUES ('keep')")
        connection.execute(
            "INSERT INTO fastlifecycle_history "
            "(entity_type, entity_id, transition_name, source_state_json, "
            "target_state_json, version, inputs_json, result_json, occurred_at, "
            "trigger_name, outcome, state_changed) "
            "VALUES ('Order', 'one', 'receive', '\"new\"', '\"new\"', 1, '{}', "
            "'null', '2026-01-01', 'receive', 'received', 0)"
        )
        connection.execute(
            "INSERT INTO fastlifecycle_jobs VALUES "
            "(9, 'Order', 'one', 1, 'notify', '1', '{}', 'running', 2, "
            "'lease', 100.0, NULL, 'previous error')"
        )


def test_jobs_for_entity_is_bounded_and_links_each_history(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    for entity_id, key in [
        ("one", "key"),
        ("one", "key"),
        ("one", "other"),
        ("two", "key"),
    ]:
        asyncio.run(
            dispatch_and_wait(
                lifecycle,
                Order.receive_more if key == "other" else Order.receive,
                entity_id=entity_id,
                idempotency_key=key,
            )
        )
    history = lifecycle.history(Order, "one")
    entity_type = history[0].entity_type
    page = storage.jobs_for_entity(entity_type=entity_type, entity_id="one", limit=3)
    assert [j.entity_version for j in page] == [1, 1, 2]
    assert [j.history_id for j in page] == [history[0].id, history[0].id, history[1].id]
    assert [j.name for j in page] == ["a", "b", "a"]
    assert page[0].status == "pending" and page[0].attempts == 0
    rest = storage.jobs_for_entity(
        entity_type=entity_type, entity_id="one", after_id=page[-1].id
    )
    assert len(rest) == 1 and rest[0].name == "b"
    version_two = storage.jobs_for_entity(
        entity_type=entity_type, entity_id="one", entity_version=2
    )
    assert len(version_two) == 2 and all(
        j.history_id == history[1].id for j in version_two
    )
    assert storage.jobs_for_entity(entity_type=entity_type, entity_id="missing") == []
    assert storage.jobs_for_entity(entity_type="other", entity_id="one") == []
    with sqlite3.connect(storage.path) as connection:
        connection.execute("PRAGMA foreign_keys = ON")
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "UPDATE fastlifecycle_jobs SET entity_version = 99 WHERE id = ?",
                (page[0].id,),
            )
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute(
                "DELETE FROM fastlifecycle_history WHERE id = ?", (history[0].id,)
            )


class InspectionArguments(TypedDict, total=False):
    entity_type: str
    entity_id: str
    entity_version: int
    after_id: int
    limit: int


def test_inspection_validates_inputs_and_schema(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "jobs.db")
    with pytest.raises(SchemaNotReadyError):
        storage.jobs_for_entity(entity_type="Order", entity_id="one")
    cases: list[InspectionArguments] = [
        dict(entity_type="", entity_id="one"),
        dict(entity_type="Order", entity_id=""),
        dict(entity_type="Order", entity_id="one", entity_version=0),
        dict(entity_type="Order", entity_id="one", after_id=-1),
        dict(entity_type="Order", entity_id="one", limit=0),
        dict(entity_type="Order", entity_id="one", limit=1001),
    ]
    for args in cases:
        with pytest.raises(ValueError):
            storage.jobs_for_entity(**args)


def test_migrate_v3_preserves_job_and_unrelated_tables(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    make_v3(path)
    storage = SQLiteStorage(path)
    storage.migrate()
    storage.migrate()
    job = storage.jobs_for_entity(entity_type="Order", entity_id="one")[0]
    assert (job.id, job.history_id, job.status, job.attempts, job.error) == (
        9,
        1,
        "running",
        2,
        "previous error",
    )
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT lease_token, lease_until, payload_json FROM fastlifecycle_jobs"
        ).fetchone() == ("lease", 100.0, "{}")
        assert connection.execute("SELECT value FROM application_data").fetchone() == (
            "keep",
        )


@pytest.mark.parametrize("corruption", ["orphan", "duplicate"])
def test_migration_rejects_ambiguous_origins_without_changes(
    tmp_path: Path, corruption: str
) -> None:
    path = tmp_path / "old.db"
    make_v3(path)
    with sqlite3.connect(path) as connection:
        if corruption == "orphan":
            connection.execute("UPDATE fastlifecycle_jobs SET entity_version = 99")
        else:
            connection.execute(
                "INSERT INTO fastlifecycle_history "
                "(entity_type, entity_id, transition_name, source_state_json, "
                "target_state_json, "
                "version, inputs_json, result_json, occurred_at) "
                "SELECT entity_type, entity_id, transition_name, source_state_json, "
                "target_state_json, "
                "version, inputs_json, result_json, occurred_at "
                "FROM fastlifecycle_history"
            )
    with pytest.raises(
        SchemaNotReadyError,
        match="missing history" if corruption == "orphan" else "duplicate history",
    ):
        SQLiteStorage(path).migrate()
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT version FROM fastlifecycle_schema_version"
        ).fetchone() == (3,)
        assert connection.execute(
            "SELECT id, status FROM fastlifecycle_jobs"
        ).fetchone() == (9, "running")
        assert connection.execute("SELECT value FROM application_data").fetchone() == (
            "keep",
        )
        assert (
            connection.execute(
                "SELECT name FROM sqlite_master WHERE "
                "name = 'fastlifecycle_history_origin_idx'"
            ).fetchone()
            is None
        )
