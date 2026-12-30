"""SQLite coordination for queued flow declarations and linked processes."""

from __future__ import annotations

import os
import socket
import sqlite3
import time
from typing import TYPE_CHECKING, cast

from fastlifecycle.domain.errors import FlowError

from .definition_sqlite import _FLOW_DRAIN, publish_definitions
from .process_sqlite import SQLiteProcessStorage
from .sqlite import _timestamp

if TYPE_CHECKING:
    from fastlifecycle.execution.definitions import DagRevision, JobContract
    from fastlifecycle.execution.planning import Plan

    from .sqlite import SQLiteStorage


def migrate_flow_dag_schema(db: sqlite3.Connection) -> None:
    db.execute(
        "ALTER TABLE fastlifecycle_processes ADD COLUMN "
        "recovery_policy TEXT NOT NULL DEFAULT 'retry'"
    )
    db.execute(
        "CREATE TABLE fastlifecycle_process_resolutions ("
        "id INTEGER PRIMARY KEY, job_id INTEGER NOT NULL "
        "REFERENCES fastlifecycle_process_jobs(id), "
        "actor TEXT NOT NULL, reason TEXT NOT NULL, "
        "action TEXT NOT NULL, result_json TEXT, created_at REAL NOT NULL)"
    )
    db.execute("ALTER TABLE fastlifecycle_flow_queue ADD COLUMN dag_version TEXT")
    db.execute(
        "ALTER TABLE fastlifecycle_flow_queue ADD COLUMN expected_version INTEGER"
    )
    db.execute(
        "CREATE TABLE fastlifecycle_flow_dags ("
        "command_id INTEGER PRIMARY KEY REFERENCES fastlifecycle_flow_queue(id), "
        "dag_id TEXT NOT NULL UNIQUE REFERENCES fastlifecycle_processes(id), "
        "base_version INTEGER NOT NULL)"
    )
    db.execute(
        "CREATE INDEX fastlifecycle_flow_dag_queue_idx ON "
        "fastlifecycle_flow_queue(status,entity_type,flow,dag_version,id) "
        "WHERE dag_version IS NOT NULL"
    )


class SQLiteFlowDagStorage:
    def __init__(self, storage: SQLiteStorage) -> None:
        self.storage = storage

    def command(self, command_id: int) -> sqlite3.Row:
        with self.storage._connect() as db:
            row = db.execute(
                "SELECT q.*,l.dag_id,p.status AS dag_status,p.error AS dag_error "
                "FROM fastlifecycle_flow_queue q "
                "LEFT JOIN fastlifecycle_flow_dags l ON l.command_id=q.id "
                "LEFT JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "WHERE q.id=?",
                (command_id,),
            ).fetchone()
        if row is None:
            raise KeyError(command_id)
        return cast(sqlite3.Row, row)

    def claim(
        self, compatible: set[tuple[str, str, str, int | None]], owner: str
    ) -> sqlite3.Row | None:
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT q.* FROM fastlifecycle_flow_queue q "
                "WHERE q.status='pending' AND q.flow_version IS NOT NULL "
                f"AND NOT EXISTS ({_FLOW_DRAIN}) "
                "AND NOT EXISTS (SELECT 1 FROM fastlifecycle_flow_queue p "
                "WHERE p.entity_type=q.entity_type AND p.entity_id=q.entity_id "
                "AND p.id<q.id AND p.status IN ('pending','running','uncertain')) "
                "ORDER BY q.id",
                (time.time(),),
            )
            for row in rows:
                if (
                    row["entity_type"],
                    row["flow"],
                    row["flow_version"],
                    row["dag_revision_id"],
                ) in compatible:
                    db.execute(
                        "UPDATE fastlifecycle_flow_queue SET status='running', "
                        "owner=?, process_id=?, hostname=?, started_at=? WHERE id=?",
                        (
                            owner,
                            os.getpid(),
                            socket.gethostname(),
                            _timestamp(),
                            row["id"],
                        ),
                    )
                    return cast(sqlite3.Row, row)
        return None

    def attach(
        self,
        command_id: int,
        owner: str,
        version: int,
        plan: Plan,
        value: object,
        revision: DagRevision | None,
        jobs: tuple[JobContract, ...],
    ) -> None:
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            held = db.execute(
                "SELECT dag_revision_id FROM fastlifecycle_flow_queue "
                "WHERE id=? AND status='running' AND owner=?",
                (command_id, owner),
            ).fetchone()
            if held is None:
                raise FlowError(f"Flow command {command_id} is no longer owned.")
            revision_id = held["dag_revision_id"]
            if revision is not None:
                revision_id = publish_definitions(db, jobs, (revision,))[revision]
            assert isinstance(revision_id, int)
            dag_id = SQLiteProcessStorage._insert(
                db, plan, value, None, "manual", revision_id
            )
            db.execute(
                "INSERT INTO fastlifecycle_flow_dags(command_id,dag_id,base_version) "
                "VALUES (?,?,?)",
                (command_id, dag_id, version),
            )

    def ready(self) -> list[sqlite3.Row]:
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            SQLiteProcessStorage._expire_manual_jobs(db, linked_only=True)
            # A failed run keeps its queue position until all remaining work settles.
            db.execute(
                "UPDATE fastlifecycle_flow_queue AS q SET status='failed', "
                "finished_at=?, error=(SELECT p.error FROM fastlifecycle_flow_dags l "
                "JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "WHERE l.command_id=q.id) "
                "WHERE q.status='running' AND q.id IN ("
                "SELECT l.command_id FROM fastlifecycle_flow_dags l "
                "JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "WHERE p.status='failed' "
                "AND NOT EXISTS (SELECT 1 FROM fastlifecycle_process_jobs j "
                "WHERE j.process_id=p.id "
                "AND j.status IN ('pending','running','uncertain')))",
                (_timestamp(),),
            )
            return db.execute(
                "SELECT q.*,l.base_version,p.result_json,p.graph_json,p.output_expr, "
                "d.flow_contract_json AS recorded_flow_contract "
                "FROM fastlifecycle_flow_queue q "
                "JOIN fastlifecycle_flow_dags l ON l.command_id=q.id "
                "JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "LEFT JOIN fastlifecycle_dag_revisions d ON d.id=p.dag_revision_id "
                "WHERE q.status='running' AND p.status='succeeded' ORDER BY q.id"
            ).fetchall()

    def reject_decision(self, command_id: int, error: str) -> None:
        with self.storage._connect() as db:
            db.execute(
                "UPDATE fastlifecycle_flow_queue "
                "SET status='failed',finished_at=?,error=? "
                "WHERE id=? AND status='running'",
                (_timestamp(), error, command_id),
            )
