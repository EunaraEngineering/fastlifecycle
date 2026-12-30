"""Install and run the append-only definition migration on shared SQLite."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from fastlifecycle.domain.errors import FlowError, FlowInputError
from fastlifecycle.execution.definitions import JobContract

from .sqlite import _timestamp

if TYPE_CHECKING:
    from collections.abc import Iterable
    from sqlite3 import Connection

    from fastlifecycle.domain.entity import JobDefinition
    from fastlifecycle.execution.definitions import DagRevision

    from .sqlite import SQLiteStorage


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


def deploy_definitions(
    storage: SQLiteStorage,
    jobs: Iterable[JobDefinition[..., Any]],
    revisions: Iterable[DagRevision],
    *,
    new_job_names: set[str] | None = None,
) -> dict[DagRevision, int]:
    """Run a definition migration to completion before exposing this deployment."""
    storage.check_compatible()
    with storage._connect() as db:
        db.execute("BEGIN IMMEDIATE")
        if new_job_names is not None:
            known = {
                row["name"]
                for row in db.execute("SELECT name FROM fastlifecycle_job_contracts")
            }
            names = known | new_job_names
            jobs = (job for job in jobs if job.name in names)
        return publish_definitions(
            db, map(JobContract.describe, jobs), revisions, deploying=True
        )


def _require_idle(db: Connection) -> None:
    # The caller holds SQLite's writer lock before checking for accepted work.
    unfinished = db.execute(
        "SELECT 'flow command' AS kind,id,status FROM fastlifecycle_flow_queue "
        "WHERE status IN ('pending','running','uncertain') "
        "UNION ALL SELECT 'process',id,status FROM fastlifecycle_processes "
        "WHERE status IN ('pending','running','draining','uncertain') "
        "UNION ALL SELECT 'process job',id,status FROM fastlifecycle_process_jobs "
        "WHERE status IN ('running','uncertain') LIMIT 1"
    ).fetchone()
    if unfinished is not None:
        raise FlowError(
            "Cannot deploy DAG changes while the database has unfinished work: "
            f"{unfinished['kind']} {unfinished['id']} is {unfinished['status']!r}. "
            "Drain queued work or resolve uncertain attempts, "
            "then retry the deployment."
        )


def publish_definitions(
    db: Connection,
    jobs: Iterable[JobContract],
    revisions: Iterable[DagRevision],
    *,
    deploying: bool = False,
) -> dict[DagRevision, int]:
    """Register definitions within an existing SQLite write transaction."""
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

    for job in dict.fromkeys(jobs):
        row = db.execute(
            "SELECT first_version,contract_json FROM fastlifecycle_job_contracts "
            "WHERE name=?",
            (job.name,),
        ).fetchone()
        if row is None:
            db.execute(
                "INSERT INTO fastlifecycle_job_contracts VALUES (?,?,?,?)",
                (job.name, job.version, job.contract_json, migration()),
            )
        elif row["contract_json"] != job.contract_json:
            raise FlowInputError(
                f"Job {job.name!r} version {job.version!r} changes the stored contract "
                f"from version {row['first_version']!r}. Give the changed job a new "
                "name and keep the previous job available for unfinished executions."
            )
    proposed = dict.fromkeys(revisions)
    previously_registered = (
        {
            row["entity_type"]
            for row in db.execute(
                "SELECT DISTINCT entity_type FROM fastlifecycle_dag_revisions "
                "WHERE entity_type != ''"
            )
        }
        if deploying and proposed
        else set()
    )
    ids: dict[DagRevision, int] = {}
    for revision in proposed:
        values = (
            revision.entity_type,
            revision.flow,
            revision.flow_version,
            revision.graph_json,
            revision.output_json,
            revision.flow_contract_json,
        )
        row = db.execute(
            "SELECT id FROM fastlifecycle_dag_revisions WHERE entity_type=? AND flow=? "
            "AND flow_version=? AND graph_json=? AND output_json=? "
            "AND flow_contract_json=?",
            values,
        ).fetchone()
        if row is None:
            if revision.entity_type in previously_registered:
                _require_idle(db)
                # The writer lock keeps the database idle for the remaining writes.
                previously_registered.clear()
            revision_id = db.execute(
                "INSERT INTO fastlifecycle_dag_revisions(entity_type,flow,flow_version,"
                "graph_json,output_json,flow_contract_json,migration_id) "
                "VALUES (?,?,?,?,?,?,?)",
                (*values, migration()),
            ).lastrowid
            assert revision_id is not None
        else:
            revision_id = int(row["id"])
        ids[revision] = revision_id
    return ids
