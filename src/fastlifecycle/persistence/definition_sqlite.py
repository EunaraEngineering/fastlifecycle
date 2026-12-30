"""Install and run the append-only definition migration on shared SQLite."""

from __future__ import annotations

import asyncio
import time
import uuid
from typing import TYPE_CHECKING, Any

from fastlifecycle.domain.errors import FlowInputError
from fastlifecycle.execution.definitions import JobContract

from .sqlite import _timestamp

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable
    from sqlite3 import Connection

    from fastlifecycle.domain.entity import JobDefinition
    from fastlifecycle.execution.definitions import DagRevision

    from .sqlite import SQLiteStorage

_POLL_INTERVAL = 0.1
_DRAIN_LEASE_SECONDS = 30.0
_FLOW_DRAIN = (
    "SELECT 1 FROM fastlifecycle_definition_drains d "
    "WHERE d.entity_type=q.entity_type AND d.flow=q.flow AND d.expires_at>?"
)


def migrate_definition_schema(db: Connection) -> None:
    db.execute(
        "CREATE TABLE IF NOT EXISTS fastlifecycle_definition_migrations ("
        "id INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS fastlifecycle_job_contracts ("
        "name TEXT PRIMARY KEY, first_version TEXT NOT NULL, "
        "contract_json TEXT NOT NULL, migration_id INTEGER NOT NULL "
        "REFERENCES fastlifecycle_definition_migrations(id))"
    )
    db.execute(
        "CREATE TABLE IF NOT EXISTS fastlifecycle_dag_revisions ("
        "id INTEGER PRIMARY KEY, entity_type TEXT NOT NULL, flow TEXT NOT NULL, "
        "flow_version TEXT NOT NULL, graph_json TEXT NOT NULL, "
        "output_json TEXT NOT NULL, flow_contract_json TEXT NOT NULL, "
        "migration_id INTEGER NOT NULL "
        "REFERENCES fastlifecycle_definition_migrations(id), "
        "UNIQUE(entity_type,flow,flow_version,graph_json,output_json,flow_contract_json))"
    )
    for table in ("fastlifecycle_flow_queue", "fastlifecycle_processes"):
        columns = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
        if "dag_revision_id" not in columns:
            db.execute(
                f"ALTER TABLE {table} ADD COLUMN dag_revision_id INTEGER "
                "REFERENCES fastlifecycle_dag_revisions(id)"
            )


def migrate_definition_drain_schema(db: Connection) -> None:
    db.execute(
        "CREATE TABLE IF NOT EXISTS fastlifecycle_definition_drains ("
        "token TEXT PRIMARY KEY, expires_at REAL NOT NULL)"
    )


def migrate_scoped_definition_drains(db: Connection) -> None:
    db.execute("DROP TABLE fastlifecycle_definition_drains")
    db.execute(
        "CREATE TABLE fastlifecycle_definition_drains ("
        "token TEXT NOT NULL, entity_type TEXT NOT NULL, flow TEXT NOT NULL, "
        "expires_at REAL NOT NULL, PRIMARY KEY(entity_type,flow,token))"
    )
    db.execute(
        "CREATE INDEX IF NOT EXISTS fastlifecycle_running_flow_scope_idx "
        "ON fastlifecycle_flow_queue(entity_type,flow) "
        "WHERE status IN ('running','uncertain')"
    )


async def deploy_definitions(
    storage: SQLiteStorage,
    jobs: tuple[JobDefinition[..., Any], ...],
    revisions: tuple[DagRevision, ...],
    *,
    new_job_names: set[str] | None = None,
    stop: asyncio.Event | None = None,
    requested: DagRevision | None = None,
    on_wait: Callable[[dict[DagRevision, int]], None] | None = None,
) -> dict[DagRevision, int] | None:
    """Wait for running work to settle before publishing a definition change."""
    await asyncio.to_thread(storage.check_compatible)
    token = uuid.uuid4().hex
    complete = False
    try:
        while stop is None or not stop.is_set():
            attempt = asyncio.create_task(
                asyncio.to_thread(
                    _deploy_step,
                    storage,
                    jobs,
                    revisions,
                    new_job_names,
                    token,
                    requested,
                )
            )
            try:
                ids, complete = await asyncio.shield(attempt)
            except asyncio.CancelledError:
                # Finish a possible lease write before removing this deployment's row.
                await asyncio.gather(attempt, return_exceptions=True)
                raise
            if complete:
                return ids
            if on_wait is not None:
                on_wait(ids)
            await asyncio.sleep(_POLL_INTERVAL)
        return None
    finally:
        if not complete:
            await asyncio.to_thread(_release_drain, storage, token)


def _release_drain(storage: SQLiteStorage, token: str) -> None:
    with storage._connect() as db:
        db.execute(
            "DELETE FROM fastlifecycle_definition_drains WHERE token=?", (token,)
        )


def _deploy_step(
    storage: SQLiteStorage,
    jobs: Iterable[JobDefinition[..., Any]],
    revisions: tuple[DagRevision, ...],
    new_job_names: set[str] | None,
    token: str,
    requested: DagRevision | None,
) -> tuple[dict[DagRevision, int], bool]:
    with storage._connect() as db:
        db.execute("BEGIN IMMEDIATE")
        if new_job_names is not None:
            known = {
                row["name"]
                for row in db.execute("SELECT name FROM fastlifecycle_job_contracts")
            }
            names = known | new_job_names
            jobs = (job for job in jobs if job.name in names)
        pending_jobs = _new_job_contracts(db, map(JobContract.describe, jobs))
        existing = _revision_ids(db, revisions)
        affected = _affected_flows(db, existing)
        now = time.time()
        if affected and _executions_in_progress(db, affected):
            available = {
                revision: revision_id
                for revision, revision_id in existing.items()
                if revision_id is not None
            }
            if requested in available:
                db.execute(
                    "DELETE FROM fastlifecycle_definition_drains WHERE token=?",
                    (token,),
                )
                return available, True
            db.execute(
                "DELETE FROM fastlifecycle_definition_drains WHERE token=?", (token,)
            )
            db.executemany(
                "INSERT INTO fastlifecycle_definition_drains "
                "(token,entity_type,flow,expires_at) VALUES (?,?,?,?)",
                [
                    (token, entity_type, flow, now + _DRAIN_LEASE_SECONDS)
                    for entity_type, flow in affected
                ],
            )
            return available, False
        ids = _write_definitions(db, pending_jobs, existing)
        db.execute(
            "DELETE FROM fastlifecycle_definition_drains "
            "WHERE token=? OR expires_at<=?",
            (token, now),
        )
        return ids, True


def _affected_flows(
    db: Connection, revisions: dict[DagRevision, int | None]
) -> set[tuple[str, str]]:
    affected: set[tuple[str, str]] = set()
    for revision, existing_id in revisions.items():
        if existing_id is not None:
            continue
        key = (revision.entity_type, revision.flow)
        registered = db.execute(
            "SELECT 1 FROM fastlifecycle_dag_revisions "
            "WHERE entity_type=? AND flow=? LIMIT 1",
            key,
        ).fetchone()
        if registered is not None:
            affected.add(key)
        elif revision.replaces is not None:
            affected.add((revision.entity_type, revision.replaces))
            affected.add(key)
    return affected


def _executions_in_progress(db: Connection, affected: set[tuple[str, str]]) -> bool:
    return any(
        db.execute(
            "SELECT 1 FROM fastlifecycle_flow_queue "
            "WHERE entity_type=? AND flow=? "
            "AND status IN ('running','uncertain') LIMIT 1",
            key,
        ).fetchone()
        is not None
        for key in affected
    )


def publish_definitions(
    db: Connection,
    jobs: Iterable[JobContract],
    revisions: Iterable[DagRevision],
) -> dict[DagRevision, int]:
    """Register definitions within an existing SQLite write transaction."""
    return _write_definitions(
        db, _new_job_contracts(db, jobs), _revision_ids(db, revisions)
    )


def _new_job_contracts(
    db: Connection, jobs: Iterable[JobContract]
) -> list[JobContract]:
    pending: dict[str, JobContract] = {}
    for job in dict.fromkeys(jobs):
        first = pending.get(job.name)
        row = db.execute(
            "SELECT first_version,contract_json FROM fastlifecycle_job_contracts "
            "WHERE name=?",
            (job.name,),
        ).fetchone()
        if row is None and first is None:
            pending[job.name] = job
            continue
        version, contract = (
            (first.version, first.contract_json) if first is not None else row
        )
        if contract != job.contract_json:
            raise FlowInputError(
                f"Job {job.name!r} version {job.version!r} changes the stored contract "
                f"from version {version!r}. Give the changed job a new "
                "name and keep the previous job available for unfinished executions."
            )
    return list(pending.values())


def _revision_values(revision: DagRevision) -> tuple[str, ...]:
    return (
        revision.entity_type,
        revision.flow,
        revision.flow_version,
        revision.graph_json,
        revision.output_json,
        revision.flow_contract_json,
    )


def _revision_ids(
    db: Connection, revisions: Iterable[DagRevision]
) -> dict[DagRevision, int | None]:
    ids: dict[DagRevision, int | None] = {}
    for revision in dict.fromkeys(revisions):
        row = db.execute(
            "SELECT id FROM fastlifecycle_dag_revisions WHERE entity_type=? AND flow=? "
            "AND flow_version=? AND graph_json=? AND output_json=? "
            "AND flow_contract_json=?",
            _revision_values(revision),
        ).fetchone()
        ids[revision] = None if row is None else int(row["id"])
    return ids


def _write_definitions(
    db: Connection, jobs: list[JobContract], revisions: dict[DagRevision, int | None]
) -> dict[DagRevision, int]:
    migration_id: int | None = None

    def migration() -> int:
        nonlocal migration_id
        if migration_id is None:
            migration_id = db.execute(
                "INSERT INTO fastlifecycle_definition_migrations(applied_at) "
                "VALUES (?)",
                (_timestamp(),),
            ).lastrowid
            assert migration_id is not None
        return migration_id

    for job in jobs:
        db.execute(
            "INSERT INTO fastlifecycle_job_contracts VALUES (?,?,?,?)",
            (job.name, job.version, job.contract_json, migration()),
        )
    ids: dict[DagRevision, int] = {}
    for revision, revision_id in revisions.items():
        if revision_id is None:
            revision_id = db.execute(
                "INSERT INTO fastlifecycle_dag_revisions(entity_type,flow,flow_version,"
                "graph_json,output_json,flow_contract_json,migration_id) "
                "VALUES (?,?,?,?,?,?,?)",
                (*_revision_values(revision), migration()),
            ).lastrowid
            assert revision_id is not None
        ids[revision] = revision_id
    return ids
