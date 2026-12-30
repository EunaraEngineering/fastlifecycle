"""SQLite adapter and explicit framework-owned schema migrations."""

from __future__ import annotations

import os
import socket
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastlifecycle.application.models import (
    ClaimedJob,
    HistoryRecord,
    PendingJob,
    StoredCommand,
    StoredEntity,
)
from fastlifecycle.domain.entity import Job
from fastlifecycle.domain.errors import (
    ConcurrentFlowError,
    FlowError,
    IdempotencyConflictError,
    SchemaNotReadyError,
    StorageError,
    UnsupportedSchemaError,
)
from fastlifecycle.domain.serialization import decode_json as _decode
from fastlifecycle.domain.serialization import encode_json as _encode

SCHEMA_VERSION = 13


def _timestamp() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass(frozen=True, slots=True)
class JobRecord:
    """Experimental inspection summary for a job and its originating history."""

    id: int
    entity_type: str
    entity_id: str
    entity_version: int
    history_id: int
    name: str
    definition_version: str
    status: str
    attempts: int
    legacy_attempts: int
    error: str | None


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """Experimental inspection record for one authorized job invocation."""

    job_id: int
    number: int
    status: str
    started_at: datetime
    finished_at: datetime | None
    error: str | None


@dataclass(frozen=True, slots=True)
class FlowQueueRecord:
    """A command's durable queue status for operator inspection."""

    id: int
    flow: str
    idempotency_key: str
    inputs: dict[str, Any]
    status: str
    owner: str
    process_id: int
    hostname: str
    created_at: str
    started_at: str | None
    finished_at: str | None
    error: str | None
    dag_process_id: str | None = None
    dag_revision_id: int | None = None


@dataclass(frozen=True, slots=True)
class SQLiteSettings:
    """Explicit configuration for the supported SQLite storage adapter."""

    path: str | Path
    timeout_seconds: float = 5.0

    def __post_init__(self) -> None:
        if not str(self.path):
            raise ValueError("SQLite path must not be empty.")
        if self.timeout_seconds <= 0:
            raise ValueError("SQLite timeout_seconds must be greater than zero.")


class SQLiteStorage:
    """SQLite persistence for the local single-application MVP.

    ``migrate`` is deliberately explicit. Constructing this adapter or checking
    compatibility never creates tables or applies DDL.
    """

    def __init__(self, settings: SQLiteSettings | str | Path) -> None:
        self.settings = (
            settings
            if isinstance(settings, SQLiteSettings)
            else SQLiteSettings(settings)
        )

    @property
    def path(self) -> str:
        return str(self.settings.path)

    def enqueue_flow(
        self,
        *,
        entity_type: str,
        entity_id: str,
        flow: str,
        idempotency_key: str,
        inputs: dict[str, Any],
        owner: str,
        flow_version: str | None = None,
        expected_version: int | None = None,
        dag_revision_id: int | None = None,
    ) -> tuple[int, bool]:
        """Persist a command before its handler is invoked."""
        inputs_json = _encode(inputs)
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT id, flow, inputs_json, flow_version, expected_version "
                    "FROM fastlifecycle_flow_queue "
                    "WHERE entity_type = ? AND entity_id = ? AND idempotency_key = ?",
                    (entity_type, entity_id, idempotency_key),
                ).fetchone()
                if row is not None:
                    same_input = (row["flow"], row["inputs_json"]) == (
                        flow,
                        inputs_json,
                    )
                    same_version = row["flow_version"] is None or (
                        row["flow_version"],
                        row["expected_version"],
                    ) == (flow_version, expected_version)
                    if not same_input or not same_version:
                        raise IdempotencyConflictError(
                            f"Idempotency key {idempotency_key!r} for "
                            f"{entity_type} {entity_id!r} was already used "
                            "for a different flow or inputs."
                        )
                    connection.execute(
                        "INSERT INTO fastlifecycle_flow_invocations "
                        "(command_id, created_at, duplicate) VALUES (?, ?, 1)",
                        (row["id"], _timestamp()),
                    )
                    connection.execute("COMMIT")
                    return int(row["id"]), False
                committed = self._existing_command(
                    connection,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    idempotency_key=idempotency_key,
                    trigger=flow,
                    inputs_json=inputs_json,
                )
                now = _timestamp()
                status = "completed" if committed is not None else "pending"
                cursor = connection.execute(
                    "INSERT INTO fastlifecycle_flow_queue "
                    "(entity_type, entity_id, flow, idempotency_key, inputs_json, "
                    "status, owner, process_id, hostname, created_at, flow_version, "
                    "expected_version, finished_at, dag_revision_id) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        entity_type,
                        entity_id,
                        flow,
                        idempotency_key,
                        inputs_json,
                        status,
                        owner,
                        os.getpid(),
                        socket.gethostname(),
                        now,
                        flow_version,
                        expected_version,
                        now if committed is not None else None,
                        dag_revision_id,
                    ),
                )
                assert cursor.lastrowid is not None
                command_id = cursor.lastrowid
                connection.execute(
                    "INSERT INTO fastlifecycle_flow_invocations "
                    "(command_id, created_at, duplicate) VALUES (?, ?, ?)",
                    (command_id, now, int(committed is not None)),
                )
                connection.execute("COMMIT")
                return command_id, committed is None
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    def claim_flow(self, *, command_id: int, owner: str) -> bool:
        """Claim the first pending flow with no earlier unfinished work."""
        from .definition_sqlite import _FLOW_DRAIN

        with self._connect() as connection:
            updated = connection.execute(
                "UPDATE fastlifecycle_flow_queue AS q "
                "SET status = 'running', started_at = ? "
                "WHERE q.id = ? AND q.owner = ? AND q.status = 'pending' "
                "AND q.flow_version IS NULL "
                f"AND NOT EXISTS ({_FLOW_DRAIN}) "
                "AND NOT EXISTS (SELECT 1 FROM fastlifecycle_flow_queue AS p "
                "WHERE p.entity_type = q.entity_type AND p.entity_id = q.entity_id "
                "AND p.id < q.id AND p.status IN ('pending', 'running', 'uncertain'))",
                (_timestamp(), command_id, owner, time.time()),
            ).rowcount
            return updated == 1

    def flow_status(self, command_id: int) -> tuple[str, str | None]:
        """Read one queued command's status."""
        with self._connect() as connection:
            row = connection.execute(
                "SELECT status, error FROM fastlifecycle_flow_queue WHERE id = ?",
                (command_id,),
            ).fetchone()
            if row is None:
                raise ValueError(f"Flow command {command_id} does not exist.")
            return str(row["status"]), row["error"]

    def flows_for_entity(
        self, *, entity_type: str, entity_id: str
    ) -> list[FlowQueueRecord]:
        """Read queued commands in database acceptance order."""
        self.check_compatible()
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT q.*, l.dag_id, COALESCE(q.dag_revision_id, p.dag_revision_id) "
                "AS execution_revision_id FROM fastlifecycle_flow_queue q "
                "LEFT JOIN fastlifecycle_flow_dags l ON l.command_id=q.id "
                "LEFT JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                "WHERE q.entity_type = ? AND q.entity_id = ? ORDER BY q.id",
                (entity_type, entity_id),
            ).fetchall()
        return [
            FlowQueueRecord(
                id=int(row["id"]),
                flow=str(row["flow"]),
                idempotency_key=str(row["idempotency_key"]),
                inputs=_decode(row["inputs_json"]),
                status=str(row["status"]),
                owner=str(row["owner"]),
                process_id=int(row["process_id"]),
                hostname=str(row["hostname"]),
                created_at=str(row["created_at"]),
                started_at=row["started_at"],
                finished_at=row["finished_at"],
                error=row["error"],
                dag_process_id=row["dag_id"],
                dag_revision_id=row["execution_revision_id"],
            )
            for row in rows
        ]

    def settle_flow(
        self,
        *,
        command_id: int,
        owner: str,
        status: str,
        error: str | None = None,
        strict: bool = True,
    ) -> None:
        """Record an owned command's terminal or uncertain state."""
        with self._connect() as connection:
            updated = connection.execute(
                "UPDATE fastlifecycle_flow_queue SET status = ?, finished_at = ?, "
                "error = ? WHERE id = ? AND owner = ? "
                "AND status IN ('pending', 'running')",
                (status, _timestamp(), error, command_id, owner),
            ).rowcount
            if updated != 1 and strict:
                raise RuntimeError(f"Flow command {command_id} is no longer owned.")

    def resolve_interrupted_flow(
        self, *, command_id: int, actor: str, reason: str
    ) -> None:
        """Mark an interrupted flow failed after manual verification.

        The operator must first confirm that the old executor has stopped and
        reconcile every possible external effect. This method cannot verify those
        facts, and must not be used while the original handler can still run.
        """
        if not actor.strip() or not reason.strip():
            raise ValueError("An actor and reason are required for flow resolution.")
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT entity_type, entity_id, idempotency_key, status "
                    "FROM fastlifecycle_flow_queue WHERE id = ?",
                    (command_id,),
                ).fetchone()
                if row is None or row["status"] not in (
                    "pending",
                    "running",
                    "uncertain",
                ):
                    raise ValueError(f"Flow command {command_id} is not interrupted.")
                if (
                    connection.execute(
                        "SELECT 1 FROM fastlifecycle_flow_dags WHERE command_id=?",
                        (command_id,),
                    ).fetchone()
                    is not None
                ):
                    raise ValueError("Resolve the linked DAG jobs through the process.")
                committed = connection.execute(
                    "SELECT 1 FROM fastlifecycle_commands WHERE entity_type = ? "
                    "AND entity_id = ? AND idempotency_key = ?",
                    (row["entity_type"], row["entity_id"], row["idempotency_key"]),
                ).fetchone()
                resolution = "completed" if committed is not None else "failed"
                now = _timestamp()
                connection.execute(
                    "UPDATE fastlifecycle_flow_queue SET status = ?, finished_at = ? "
                    "WHERE id = ?",
                    (resolution, now, command_id),
                )
                connection.execute(
                    "INSERT INTO fastlifecycle_flow_resolutions "
                    "(command_id, actor, reason, resolution, created_at) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (command_id, actor, reason, resolution, now),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=self.settings.timeout_seconds,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute(
            f"PRAGMA busy_timeout = {int(self.settings.timeout_seconds * 1000)}"
        )
        return connection

    def migrate(self) -> None:
        """Apply the current forward-only FastLifecycle schema migration."""
        parent = Path(self.path).parent
        if self.path != ":memory:" and not parent.exists():
            raise ValueError(f"SQLite parent directory does not exist: {parent}")
        with self._connect() as connection:
            connection.execute("BEGIN EXCLUSIVE")
            try:
                exists = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' "
                    "AND name = 'fastlifecycle_schema_version'"
                ).fetchone()
                if exists is None:
                    connection.execute(
                        "CREATE TABLE fastlifecycle_schema_version ("
                        "version INTEGER NOT NULL)"
                    )
                    version = 0
                else:
                    row = connection.execute(
                        "SELECT version FROM fastlifecycle_schema_version"
                    ).fetchone()
                    version = 0 if row is None else int(row["version"])
                if version > SCHEMA_VERSION:
                    raise UnsupportedSchemaError(
                        f"FastLifecycle SQLite schema version {version} is newer than "
                        f"this package supports ({SCHEMA_VERSION})."
                    )
                if version < 1:
                    self._apply_v1(connection)
                    version = 1
                if version < 2:
                    self._apply_v2(connection)
                    version = 2
                if version < 3:
                    connection.execute(
                        "CREATE TABLE fastlifecycle_jobs (id INTEGER PRIMARY KEY, "
                        "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
                        "entity_version INTEGER NOT NULL, name TEXT NOT NULL, "
                        "definition_version TEXT NOT NULL, payload_json TEXT NOT NULL, "
                        "status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, "
                        "lease_token TEXT, lease_until REAL, result_json TEXT, "
                        "error TEXT)"
                    )
                    version = 3
                if version < 4:
                    self._apply_v4(connection)
                    version = 4
                if version < 5:
                    self._apply_v5(connection)
                    version = 5
                if version < 6:
                    from .process_sqlite import migrate_process_schema

                    migrate_process_schema(connection)
                    version = 6
                if version < 7:
                    connection.execute(
                        "CREATE TABLE fastlifecycle_flow_queue ("
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
                        "flow TEXT NOT NULL, idempotency_key TEXT NOT NULL, "
                        "inputs_json TEXT NOT NULL, status TEXT NOT NULL, "
                        "owner TEXT NOT NULL, process_id INTEGER NOT NULL, "
                        "hostname TEXT NOT NULL, created_at TEXT NOT NULL, "
                        "started_at TEXT, finished_at TEXT, error TEXT, "
                        "UNIQUE(entity_type, entity_id, idempotency_key))"
                    )
                    connection.execute(
                        "CREATE INDEX fastlifecycle_flow_queue_entity_idx "
                        "ON fastlifecycle_flow_queue(entity_type, entity_id, id)"
                    )
                    connection.execute(
                        "CREATE TABLE fastlifecycle_flow_resolutions ("
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        "command_id INTEGER NOT NULL "
                        "REFERENCES fastlifecycle_flow_queue(id), "
                        "actor TEXT NOT NULL, reason TEXT NOT NULL, "
                        "resolution TEXT NOT NULL, created_at TEXT NOT NULL)"
                    )
                    connection.execute(
                        "CREATE TABLE fastlifecycle_flow_invocations ("
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
                        "command_id INTEGER NOT NULL "
                        "REFERENCES fastlifecycle_flow_queue(id), "
                        "created_at TEXT NOT NULL, duplicate INTEGER NOT NULL)"
                    )
                    version = 7
                if version < 8:
                    self._apply_v8(connection)
                    version = 8
                if version < 9:
                    from .flow_dag_sqlite import migrate_flow_dag_schema

                    migrate_flow_dag_schema(connection)
                    version = 9
                if version < 10:
                    connection.execute(
                        "ALTER TABLE fastlifecycle_flow_queue "
                        "RENAME COLUMN dag_version TO flow_version"
                    )
                    version = 10
                if version < 11:
                    from .definition_sqlite import migrate_definition_schema

                    migrate_definition_schema(connection)
                    version = 11
                if version < 12:
                    from .definition_sqlite import migrate_definition_drain_schema

                    migrate_definition_drain_schema(connection)
                    version = 12
                if version < 13:
                    from .definition_sqlite import migrate_scoped_definition_drains

                    migrate_scoped_definition_drains(connection)
                    version = 13
                connection.execute("DELETE FROM fastlifecycle_schema_version")
                connection.execute(
                    "INSERT INTO fastlifecycle_schema_version(version) VALUES (?)",
                    (version,),
                )
                connection.execute("COMMIT")
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    @staticmethod
    def _apply_v1(connection: sqlite3.Connection) -> None:
        connection.execute(
            "CREATE TABLE fastlifecycle_entities ("
            "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
            "state_json TEXT NOT NULL, data_json TEXT NOT NULL, "
            "version INTEGER NOT NULL, updated_at TEXT NOT NULL, "
            "PRIMARY KEY(entity_type, entity_id))"
        )
        connection.execute(
            "CREATE TABLE fastlifecycle_history ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, entity_type TEXT NOT NULL, "
            "entity_id TEXT NOT NULL, transition_name TEXT NOT NULL, "
            "source_state_json TEXT NOT NULL, target_state_json TEXT NOT NULL, "
            "version INTEGER NOT NULL, inputs_json TEXT NOT NULL, "
            "result_json TEXT NOT NULL, "
            "occurred_at TEXT NOT NULL)"
        )
        connection.execute(
            "CREATE INDEX fastlifecycle_history_entity_idx ON fastlifecycle_history "
            "(entity_type, entity_id, id)"
        )
        connection.execute(
            "CREATE TABLE fastlifecycle_commands ("
            "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
            "idempotency_key TEXT NOT NULL, transition_name TEXT NOT NULL, "
            "inputs_json TEXT NOT NULL, result_json TEXT NOT NULL, "
            "version INTEGER NOT NULL, created_at TEXT NOT NULL, "
            "PRIMARY KEY(entity_type, entity_id, idempotency_key))"
        )

    @staticmethod
    def _apply_v2(connection: sqlite3.Connection) -> None:
        """Upgrade v1 transition records into trigger records without data loss."""
        connection.execute(
            "ALTER TABLE fastlifecycle_history ADD COLUMN trigger_name TEXT"
        )
        connection.execute("ALTER TABLE fastlifecycle_history ADD COLUMN outcome TEXT")
        connection.execute(
            "ALTER TABLE fastlifecycle_history ADD COLUMN state_changed INTEGER "
            "NOT NULL DEFAULT 1"
        )
        connection.execute(
            "UPDATE fastlifecycle_history SET trigger_name = transition_name, "
            "outcome = 'transition'"
        )
        connection.execute(
            "ALTER TABLE fastlifecycle_commands ADD COLUMN trigger_name TEXT"
        )
        connection.execute("ALTER TABLE fastlifecycle_commands ADD COLUMN outcome TEXT")
        connection.execute(
            "ALTER TABLE fastlifecycle_commands ADD COLUMN source_state_json TEXT"
        )
        connection.execute(
            "ALTER TABLE fastlifecycle_commands ADD COLUMN target_state_json TEXT"
        )
        connection.execute(
            "ALTER TABLE fastlifecycle_commands ADD COLUMN state_changed INTEGER"
        )
        connection.execute(
            "UPDATE fastlifecycle_commands SET trigger_name = transition_name, "
            "outcome = 'transition', source_state_json = ("
            "SELECT source_state_json FROM fastlifecycle_history history "
            "WHERE history.entity_type = fastlifecycle_commands.entity_type "
            "AND history.entity_id = fastlifecycle_commands.entity_id "
            "AND history.transition_name = fastlifecycle_commands.transition_name "
            "AND history.version = fastlifecycle_commands.version), "
            "target_state_json = (SELECT target_state_json FROM fastlifecycle_history "
            "history WHERE history.entity_type = fastlifecycle_commands.entity_type "
            "AND history.entity_id = fastlifecycle_commands.entity_id "
            "AND history.transition_name = fastlifecycle_commands.transition_name "
            "AND history.version = fastlifecycle_commands.version), state_changed = 1"
        )

    @staticmethod
    def _apply_v4(connection: sqlite3.Connection) -> None:
        """Enforce an unambiguous history origin for every persisted job."""
        duplicate = connection.execute(
            "SELECT entity_type, entity_id, version FROM fastlifecycle_history "
            "GROUP BY entity_type, entity_id, version HAVING COUNT(*) > 1 LIMIT 1"
        ).fetchone()
        if duplicate is not None:
            raise SchemaNotReadyError(
                "Cannot migrate SQLite jobs: duplicate history for "
                f"entity {duplicate['entity_type']!r}/{duplicate['entity_id']!r} "
                f"at version {duplicate['version']}. "
                "Resolve the history before migration."
            )
        orphan = connection.execute(
            "SELECT j.id, j.entity_type, j.entity_id, j.entity_version "
            "FROM fastlifecycle_jobs j LEFT JOIN fastlifecycle_history h "
            "ON h.entity_type = j.entity_type AND h.entity_id = j.entity_id "
            "AND h.version = j.entity_version WHERE h.id IS NULL LIMIT 1"
        ).fetchone()
        if orphan is not None:
            raise SchemaNotReadyError(
                f"Cannot migrate SQLite job {orphan['id']}: missing history for "
                f"entity {orphan['entity_type']!r}/{orphan['entity_id']!r} "
                f"at version {orphan['entity_version']}. "
                "Resolve the origin before migration."
            )
        connection.execute(
            "CREATE UNIQUE INDEX fastlifecycle_history_origin_idx "
            "ON fastlifecycle_history (entity_type, entity_id, version)"
        )
        connection.execute(
            "CREATE TABLE fastlifecycle_jobs_v4 (id INTEGER PRIMARY KEY, "
            "entity_type TEXT NOT NULL, entity_id TEXT NOT NULL, "
            "entity_version INTEGER NOT NULL, name TEXT NOT NULL, "
            "definition_version TEXT NOT NULL, payload_json TEXT NOT NULL, "
            "status TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, "
            "lease_token TEXT, lease_until REAL, result_json TEXT, error TEXT, "
            "FOREIGN KEY (entity_type, entity_id, entity_version) REFERENCES "
            "fastlifecycle_history (entity_type, entity_id, version))"
        )
        connection.execute(
            "INSERT INTO fastlifecycle_jobs_v4 SELECT * FROM fastlifecycle_jobs"
        )
        connection.execute("DROP TABLE fastlifecycle_jobs")
        connection.execute(
            "ALTER TABLE fastlifecycle_jobs_v4 RENAME TO fastlifecycle_jobs"
        )
        connection.execute(
            "CREATE INDEX fastlifecycle_jobs_entity_idx ON fastlifecycle_jobs "
            "(entity_type, entity_id, id)"
        )
        connection.execute(
            "CREATE INDEX fastlifecycle_jobs_entity_version_idx ON fastlifecycle_jobs "
            "(entity_type, entity_id, entity_version, id)"
        )

    @staticmethod
    def _apply_v5(connection: sqlite3.Connection) -> None:
        """Preserve the aggregate baseline without fabricating old attempts."""
        connection.execute(
            "ALTER TABLE fastlifecycle_jobs ADD COLUMN legacy_attempts "
            "INTEGER NOT NULL DEFAULT 0"
        )
        connection.execute("UPDATE fastlifecycle_jobs SET legacy_attempts = attempts")
        connection.execute(
            "CREATE TABLE fastlifecycle_job_attempts ("
            "job_id INTEGER NOT NULL REFERENCES fastlifecycle_jobs(id), "
            "number INTEGER NOT NULL CHECK(number > 0), "
            "status TEXT NOT NULL CHECK(status IN "
            "('running', 'succeeded', 'failed', 'abandoned')), "
            "started_at TEXT NOT NULL, finished_at TEXT, error TEXT, "
            "PRIMARY KEY(job_id, number))"
        )

    @staticmethod
    def _apply_v8(connection: sqlite3.Connection) -> None:
        """Convert current state to text while preserving validated snapshots."""
        rows = connection.execute(
            "SELECT entity_type, entity_id, state_json, data_json "
            "FROM fastlifecycle_entities"
        ).fetchall()
        for row in rows:
            try:
                state = _decode(row["state_json"])
                values = _decode(row["data_json"])
                if not isinstance(state, str) or not isinstance(values, dict):
                    raise ValueError("invalid state or snapshot")
                if values.get("state") != state:
                    raise ValueError("state does not match snapshot")
            except (TypeError, ValueError) as error:
                raise SchemaNotReadyError(
                    "Cannot migrate SQLite entity "
                    f"{row['entity_type']!r}/{row['entity_id']!r}: "
                    "invalid or inconsistent state and snapshot."
                ) from error
        connection.execute(
            "ALTER TABLE fastlifecycle_entities RENAME COLUMN state_json TO state"
        )
        for row in rows:
            connection.execute(
                "UPDATE fastlifecycle_entities SET state = ? "
                "WHERE entity_type = ? AND entity_id = ?",
                (_decode(row["state_json"]), row["entity_type"], row["entity_id"]),
            )

    def attempts_for_job(
        self, *, job_id: int, after_number: int = 0, limit: int = 100
    ) -> list[AttemptRecord]:
        """Return an experimental page of recorded attempts ordered by number."""
        if job_id < 1 or after_number < 0 or not 1 <= limit <= 1000:
            raise ValueError(
                "job_id must be positive, after_number non-negative, "
                "and limit between 1 and 1000"
            )
        self.check_compatible()
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT job_id, number, status, started_at, finished_at, error "
                "FROM fastlifecycle_job_attempts WHERE job_id = ? AND number > ? "
                "ORDER BY number LIMIT ?",
                (job_id, after_number, limit),
            ).fetchall()
        return [
            AttemptRecord(
                job_id=int(row["job_id"]),
                number=int(row["number"]),
                status=str(row["status"]),
                started_at=datetime.fromisoformat(str(row["started_at"])),
                finished_at=(
                    datetime.fromisoformat(str(row["finished_at"]))
                    if row["finished_at"] is not None
                    else None
                ),
                error=str(row["error"]) if row["error"] is not None else None,
            )
            for row in rows
        ]

    def jobs_for_entity(
        self,
        *,
        entity_type: str,
        entity_id: str,
        entity_version: int | None = None,
        after_id: int = 0,
        limit: int = 100,
    ) -> list[JobRecord]:
        """Return an experimental, ID-ordered page of job summaries for an entity."""
        if not entity_type or not entity_id:
            raise ValueError("entity_type and entity_id must be non-empty")
        if entity_version is not None and entity_version < 1:
            raise ValueError("entity_version must be positive")
        if after_id < 0 or not 1 <= limit <= 1000:
            raise ValueError(
                "after_id must be non-negative and limit between 1 and 1000"
            )
        self.check_compatible()
        sql = (
            "SELECT j.id, j.entity_type, j.entity_id, j.entity_version, "
            "h.id AS history_id, j.name, j.definition_version, j.status, "
            "j.attempts, j.legacy_attempts, j.error FROM fastlifecycle_jobs j "
            "JOIN fastlifecycle_history h ON h.entity_type = j.entity_type "
            "AND h.entity_id = j.entity_id AND h.version = j.entity_version "
            "WHERE j.entity_type = ? AND j.entity_id = ? AND j.id > ?"
        )
        params: list[object] = [entity_type, entity_id, after_id]
        if entity_version is not None:
            sql += " AND j.entity_version = ?"
            params.append(entity_version)
        sql += " ORDER BY j.id LIMIT ?"
        params.append(limit)
        with self._connect() as connection:
            rows = connection.execute(sql, params).fetchall()
        return [
            JobRecord(
                id=int(row["id"]),
                entity_type=str(row["entity_type"]),
                entity_id=str(row["entity_id"]),
                entity_version=int(row["entity_version"]),
                history_id=int(row["history_id"]),
                name=str(row["name"]),
                definition_version=str(row["definition_version"]),
                status=str(row["status"]),
                attempts=int(row["attempts"]),
                legacy_attempts=int(row["legacy_attempts"]),
                error=str(row["error"]) if row["error"] is not None else None,
            )
            for row in rows
        ]

    def check_compatible(self) -> None:
        try:
            with self._connect() as connection:
                table = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type = 'table' "
                    "AND name = 'fastlifecycle_schema_version'"
                ).fetchone()
                if table is None:
                    raise SchemaNotReadyError(
                        "FastLifecycle SQLite schema is not installed. "
                        "Run storage.migrate() "
                        "or the fastlifecycle-migrate command before accepting work."
                    )
                row = connection.execute(
                    "SELECT version FROM fastlifecycle_schema_version"
                ).fetchone()
                if row is None or int(row["version"]) < SCHEMA_VERSION:
                    raise SchemaNotReadyError(
                        "FastLifecycle SQLite schema needs migration. "
                        "Run storage.migrate() "
                        "before accepting work."
                    )
                if int(row["version"]) > SCHEMA_VERSION:
                    raise UnsupportedSchemaError(
                        "FastLifecycle SQLite schema was created by a newer "
                        "package version."
                    )
        except sqlite3.OperationalError as error:
            raise SchemaNotReadyError(
                "FastLifecycle could not inspect the SQLite schema. "
                "Run storage.migrate() "
                "against an accessible SQLite database first."
            ) from error

    def load(self, *, entity_type: str, entity_id: str) -> StoredEntity | None:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT state, data_json, version FROM fastlifecycle_entities "
                "WHERE entity_type = ? AND entity_id = ?",
                (entity_type, entity_id),
            ).fetchone()
        if row is None:
            return None
        values = _decode(str(row["data_json"]))
        if not isinstance(values, dict) or values.get("state") != row["state"]:
            raise StorageError(
                f"Inconsistent state and snapshot for entity "
                f"{entity_type!r}/{entity_id!r}."
            )
        return StoredEntity(
            entity_id=entity_id,
            entity_type=entity_type,
            values=values,
            version=int(row["version"]),
        )

    def pending_jobs(self) -> list[PendingJob]:
        """Inspect pending and running jobs without claiming them."""
        self.check_compatible()
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, name, definition_version, payload_json "
                "FROM fastlifecycle_jobs WHERE status IN ('pending', 'running') "
                "ORDER BY id"
            ).fetchall()
        return [
            PendingJob(
                id=int(row["id"]),
                name=str(row["name"]),
                definition_version=str(row["definition_version"]),
                payload=_decode(str(row["payload_json"])),
            )
            for row in rows
        ]

    def claim_job(self, *, lease_seconds: float) -> ClaimedJob | None:
        """Claim one pending or expired job in a SQLite write transaction."""
        self.check_compatible()
        token = uuid.uuid4().hex
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                now = time.time()
                row = connection.execute(
                    "SELECT * FROM fastlifecycle_jobs WHERE status = 'pending' OR "
                    "(status = 'running' AND lease_until <= ?) ORDER BY id LIMIT 1",
                    (now,),
                ).fetchone()
                if row is None:
                    connection.execute("COMMIT")
                    return None
                connection.execute(
                    "UPDATE fastlifecycle_job_attempts SET status = 'abandoned', "
                    "finished_at = ? WHERE job_id = ? AND status = 'running'",
                    (_timestamp(), row["id"]),
                )
                connection.execute(
                    "UPDATE fastlifecycle_jobs SET status = 'running', "
                    "lease_token = ?, lease_until = ? "
                    "WHERE id = ?",
                    (token, now + lease_seconds, row["id"]),
                )
                job = ClaimedJob(
                    id=int(row["id"]),
                    token=token,
                    name=str(row["name"]),
                    definition_version=str(row["definition_version"]),
                    payload=_decode(str(row["payload_json"])),
                )
                connection.execute("COMMIT")
                return job
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    def start_attempt(self, job: ClaimedJob) -> bool:
        """Authorize an invocation only while the worker owns a live lease."""
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                updated = connection.execute(
                    "UPDATE fastlifecycle_jobs SET attempts = attempts + 1 "
                    "WHERE id = ? AND status = 'running' AND lease_token = ? "
                    "AND lease_until > ? AND NOT EXISTS (SELECT 1 FROM "
                    "fastlifecycle_job_attempts WHERE job_id = ? "
                    "AND status = 'running')",
                    (job.id, job.token, time.time(), job.id),
                )
                if updated.rowcount == 0:
                    connection.execute("COMMIT")
                    return False
                connection.execute(
                    "INSERT INTO fastlifecycle_job_attempts "
                    "(job_id, number, status, started_at) "
                    "SELECT id, attempts, 'running', ? FROM fastlifecycle_jobs "
                    "WHERE id = ?",
                    (_timestamp(), job.id),
                )
                connection.execute("COMMIT")
                return True
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    def _settle_job(
        self, job: ClaimedJob, *, status: str, result: str | None, error: str | None
    ) -> bool:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                updated = connection.execute(
                    "UPDATE fastlifecycle_jobs SET status = ?, result_json = ?, "
                    "error = ?, lease_token = NULL, lease_until = NULL "
                    "WHERE id = ? AND status = 'running' AND lease_token = ? "
                    "AND lease_until > ? AND EXISTS (SELECT 1 FROM "
                    "fastlifecycle_job_attempts WHERE job_id = ? "
                    "AND status = 'running')",
                    (
                        "completed" if status == "succeeded" else "pending",
                        result,
                        error,
                        job.id,
                        job.token,
                        time.time(),
                        job.id,
                    ),
                )
                if updated.rowcount == 0:
                    connection.execute("COMMIT")
                    return False
                connection.execute(
                    "UPDATE fastlifecycle_job_attempts SET status = ?, "
                    "finished_at = ?, "
                    "error = ? WHERE job_id = ? AND status = 'running'",
                    (status, _timestamp(), error, job.id),
                )
                connection.execute("COMMIT")
                return True
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    def complete_job(self, job: ClaimedJob, result: object) -> bool:
        """Complete the job and attempt atomically if the lease is still valid."""
        try:
            encoded = _encode(result)
        except TypeError as error:
            return self.fail_job(job, f"{type(error).__name__}: {error}")
        return self._settle_job(job, status="succeeded", result=encoded, error=None)

    def fail_job(self, job: ClaimedJob, error: str) -> bool:
        """Record failure and return to pending if the lease is still valid."""
        return self._settle_job(job, status="failed", result=None, error=error)

    def release_job(self, job: ClaimedJob) -> None:
        """Release a claim that has not started an attempt."""
        with self._connect() as connection:
            connection.execute(
                "UPDATE fastlifecycle_jobs SET status = 'pending', "
                "lease_token = NULL, lease_until = NULL "
                "WHERE id = ? AND status = 'running' AND lease_token = ? "
                "AND NOT EXISTS (SELECT 1 FROM fastlifecycle_job_attempts "
                "WHERE job_id = ? AND status = 'running')",
                (job.id, job.token, job.id),
            )

    def find_command(
        self,
        *,
        entity_type: str,
        entity_id: str,
        idempotency_key: str | None,
        trigger: str,
        inputs: dict[str, Any],
    ) -> StoredCommand | None:
        """Return an existing equivalent command before flow code is invoked."""
        inputs_json = _encode(inputs)
        with self._connect() as connection:
            return self._existing_command(
                connection,
                entity_type=entity_type,
                entity_id=entity_id,
                idempotency_key=idempotency_key,
                trigger=trigger,
                inputs_json=inputs_json,
            )

    def commit(
        self,
        *,
        entity_type: str,
        entity_id: str,
        trigger: str,
        outcome: str,
        source_state: Any,
        target_state: Any,
        state_changed: bool,
        expected_version: int,
        entity_values: dict[str, Any],
        inputs: dict[str, Any],
        result: Any,
        idempotency_key: str | None,
        jobs: tuple[Job, ...],
        dag_command_id: int | None = None,
        flow_command_id: int | None = None,
        flow_owner: str | None = None,
    ) -> StoredCommand:
        """Atomically store state, audit history, and a successful flow record."""
        inputs_json = _encode(inputs)
        result_json = _encode(result)
        values_json = _encode(entity_values)
        source_json = _encode(source_state)
        target_json = _encode(target_state)
        target_text = _decode(target_json)
        snapshot = _decode(values_json)
        if not isinstance(target_text, str) or snapshot.get("state") != target_text:
            raise StorageError(
                f"Inconsistent state and snapshot for entity "
                f"{entity_type!r}/{entity_id!r}."
            )
        encoded_jobs = [
            (job.name, job.definition_version, _encode(job.payload)) for job in jobs
        ]
        now = _timestamp()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                duplicate = self._existing_command(
                    connection,
                    entity_type=entity_type,
                    entity_id=entity_id,
                    idempotency_key=idempotency_key,
                    trigger=trigger,
                    inputs_json=inputs_json,
                )
                if duplicate is not None:
                    connection.execute("COMMIT")
                    return duplicate
                if flow_command_id is not None:
                    claimed = connection.execute(
                        "SELECT 1 FROM fastlifecycle_flow_queue q "
                        "WHERE q.id=? AND q.status='running' AND q.owner=? "
                        "AND q.entity_type=? AND q.entity_id=? AND q.flow=? "
                        "AND q.idempotency_key=? AND NOT EXISTS ("
                        "SELECT 1 FROM fastlifecycle_flow_dags l "
                        "WHERE l.command_id=q.id)",
                        (
                            flow_command_id,
                            flow_owner,
                            entity_type,
                            entity_id,
                            trigger,
                            idempotency_key,
                        ),
                    ).fetchone()
                    if claimed is None:
                        raise FlowError(
                            f"Flow command {flow_command_id} is no longer owned."
                        )
                if dag_command_id is not None:
                    ready = connection.execute(
                        "SELECT 1 FROM fastlifecycle_flow_dags l "
                        "JOIN fastlifecycle_flow_queue q ON q.id=l.command_id "
                        "JOIN fastlifecycle_processes p ON p.id=l.dag_id "
                        "WHERE q.id=? AND q.status='running' AND p.status='succeeded' "
                        "AND q.entity_type=? AND q.entity_id=? AND q.flow=? "
                        "AND q.idempotency_key=? AND l.base_version=?",
                        (
                            dag_command_id,
                            entity_type,
                            entity_id,
                            trigger,
                            idempotency_key,
                            expected_version,
                        ),
                    ).fetchone()
                    if ready is None:
                        raise FlowError(
                            f"DAG flow command {dag_command_id} is no longer ready."
                        )
                row = connection.execute(
                    "SELECT version FROM fastlifecycle_entities "
                    "WHERE entity_type = ? AND entity_id = ?",
                    (entity_type, entity_id),
                ).fetchone()
                actual_version = 0 if row is None else int(row["version"])
                if actual_version != expected_version:
                    raise ConcurrentFlowError(
                        entity_type=entity_type,
                        entity_id=entity_id,
                        expected=expected_version,
                        actual=actual_version,
                    )
                version = actual_version + 1
                if row is None:
                    connection.execute(
                        "INSERT INTO fastlifecycle_entities("
                        "entity_type, entity_id, state, data_json, "
                        "version, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            entity_type,
                            entity_id,
                            target_text,
                            values_json,
                            version,
                            now,
                        ),
                    )
                else:
                    connection.execute(
                        "UPDATE fastlifecycle_entities SET state = ?, "
                        "data_json = ?, version = ?, updated_at = ? "
                        "WHERE entity_type = ? AND entity_id = ? "
                        "AND version = ?",
                        (
                            target_text,
                            values_json,
                            version,
                            now,
                            entity_type,
                            entity_id,
                            expected_version,
                        ),
                    )
                connection.execute(
                    "INSERT INTO fastlifecycle_history("
                    "entity_type, entity_id, transition_name, trigger_name, outcome, "
                    "source_state_json, target_state_json, state_changed, "
                    "version, inputs_json, result_json, "
                    "occurred_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        entity_type,
                        entity_id,
                        trigger,
                        trigger,
                        outcome,
                        source_json,
                        target_json,
                        int(state_changed),
                        version,
                        inputs_json,
                        result_json,
                        now,
                    ),
                )
                for name, definition_version, payload in encoded_jobs:
                    connection.execute(
                        "INSERT INTO fastlifecycle_jobs (entity_type, entity_id, "
                        "entity_version, name, definition_version, payload_json, "
                        "status) "
                        "VALUES (?, ?, ?, ?, ?, ?, 'pending')",
                        (
                            entity_type,
                            entity_id,
                            version,
                            name,
                            definition_version,
                            payload,
                        ),
                    )
                if idempotency_key is not None:
                    connection.execute(
                        "INSERT INTO fastlifecycle_commands("
                        "entity_type, entity_id, idempotency_key, transition_name, "
                        "trigger_name, "
                        "outcome, source_state_json, target_state_json, "
                        "state_changed, inputs_json, result_json, version, "
                        "created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (
                            entity_type,
                            entity_id,
                            idempotency_key,
                            trigger,
                            trigger,
                            outcome,
                            source_json,
                            target_json,
                            int(state_changed),
                            inputs_json,
                            result_json,
                            version,
                            now,
                        ),
                    )
                command_id = (
                    flow_command_id if dag_command_id is None else dag_command_id
                )
                if command_id is not None:
                    connection.execute(
                        "UPDATE fastlifecycle_flow_queue "
                        "SET status='completed',finished_at=? WHERE id=?",
                        (now, command_id),
                    )
                connection.execute("COMMIT")
                return StoredCommand(
                    entity_id=entity_id,
                    entity_type=entity_type,
                    trigger=trigger,
                    outcome=outcome,
                    source_state=source_state,
                    target_state=target_state,
                    state_changed=state_changed,
                    version=version,
                    result=result,
                    duplicate=False,
                )
            except BaseException:
                connection.execute("ROLLBACK")
                raise

    @staticmethod
    def _existing_command(
        connection: sqlite3.Connection,
        *,
        entity_type: str,
        entity_id: str,
        idempotency_key: str | None,
        trigger: str,
        inputs_json: str,
    ) -> StoredCommand | None:
        if idempotency_key is None:
            return None
        row = connection.execute(
            "SELECT trigger_name, outcome, source_state_json, target_state_json, "
            "state_changed, inputs_json, result_json, version "
            "FROM fastlifecycle_commands WHERE entity_type = ? AND entity_id = ? "
            "AND idempotency_key = ?",
            (entity_type, entity_id, idempotency_key),
        ).fetchone()
        if row is None:
            return None
        if row["trigger_name"] != trigger or row["inputs_json"] != inputs_json:
            raise IdempotencyConflictError(
                f"Idempotency key {idempotency_key!r} for {entity_type} {entity_id!r} "
                "was already used for a different flow."
            )
        return StoredCommand(
            entity_id=entity_id,
            entity_type=entity_type,
            trigger=trigger,
            outcome=str(row["outcome"]),
            source_state=_decode(str(row["source_state_json"])),
            target_state=_decode(str(row["target_state_json"])),
            state_changed=bool(row["state_changed"]),
            version=int(row["version"]),
            result=_decode(str(row["result_json"])),
            duplicate=True,
        )

    def history(self, *, entity_type: str, entity_id: str) -> list[HistoryRecord]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT id, trigger_name, outcome, source_state_json, "
                "target_state_json, state_changed, version, "
                "inputs_json, result_json, occurred_at FROM fastlifecycle_history "
                "WHERE entity_type = ? AND entity_id = ? ORDER BY id",
                (entity_type, entity_id),
            ).fetchall()
        return [
            HistoryRecord(
                id=int(row["id"]),
                entity_id=entity_id,
                entity_type=entity_type,
                flow=str(row["trigger_name"]),
                outcome=str(row["outcome"]),
                source_state=_decode(str(row["source_state_json"])),
                target_state=_decode(str(row["target_state_json"])),
                state_changed=bool(row["state_changed"]),
                version=int(row["version"]),
                inputs=_decode(str(row["inputs_json"])),
                result=_decode(str(row["result_json"])),
                occurred_at=datetime.fromisoformat(str(row["occurred_at"])),
            )
            for row in rows
        ]
