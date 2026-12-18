"""SQLite adapter and explicit framework-owned schema migrations."""

from __future__ import annotations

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
    ConcurrentTriggerError,
    IdempotencyConflictError,
    SchemaNotReadyError,
    UnsupportedSchemaError,
)
from fastlifecycle.domain.serialization import decode_json as _decode
from fastlifecycle.domain.serialization import encode_json as _encode

SCHEMA_VERSION = 4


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
    error: str | None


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
            "j.attempts, j.error FROM fastlifecycle_jobs j "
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
                "SELECT data_json, version FROM fastlifecycle_entities "
                "WHERE entity_type = ? AND entity_id = ?",
                (entity_type, entity_id),
            ).fetchone()
        if row is None:
            return None
        return StoredEntity(
            entity_id=entity_id,
            entity_type=entity_type,
            values=_decode(str(row["data_json"])),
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
        now = time.time()
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                row = connection.execute(
                    "SELECT * FROM fastlifecycle_jobs WHERE status = 'pending' OR "
                    "(status = 'running' AND lease_until <= ?) ORDER BY id LIMIT 1",
                    (now,),
                ).fetchone()
                if row is None:
                    connection.execute("COMMIT")
                    return None
                connection.execute(
                    "UPDATE fastlifecycle_jobs SET status = 'running', "
                    "attempts = attempts + 1, lease_token = ?, lease_until = ? "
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

    def complete_job(self, job: ClaimedJob, result: object) -> None:
        """Store the result if the attempt still owns the lease."""
        result_json = _encode(result)
        with self._connect() as connection:
            connection.execute(
                "UPDATE fastlifecycle_jobs SET status = 'completed', result_json = ?, "
                "error = NULL, lease_token = NULL, lease_until = NULL "
                "WHERE id = ? AND lease_token = ?",
                (result_json, job.id, job.token),
            )

    def fail_job(self, job: ClaimedJob, error: str) -> None:
        """Return a failed attempt to pending if it still owns the lease."""
        with self._connect() as connection:
            connection.execute(
                "UPDATE fastlifecycle_jobs SET status = 'pending', error = ?, "
                "lease_token = NULL, lease_until = NULL "
                "WHERE id = ? AND lease_token = ?",
                (error, job.id, job.token),
            )

    def release_job(self, job: ClaimedJob) -> None:
        """Release a claim without changing its prior execution history."""
        with self._connect() as connection:
            connection.execute(
                "UPDATE fastlifecycle_jobs SET status = 'pending', "
                "attempts = attempts - 1, lease_token = NULL, lease_until = NULL "
                "WHERE id = ? AND lease_token = ?",
                (job.id, job.token),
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
        """Return an existing equivalent command before trigger code is invoked."""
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
    ) -> StoredCommand:
        """Atomically store state, audit history, and a successful trigger record."""
        inputs_json = _encode(inputs)
        result_json = _encode(result)
        values_json = _encode(entity_values)
        source_json = _encode(source_state)
        target_json = _encode(target_state)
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
                row = connection.execute(
                    "SELECT version FROM fastlifecycle_entities "
                    "WHERE entity_type = ? AND entity_id = ?",
                    (entity_type, entity_id),
                ).fetchone()
                actual_version = 0 if row is None else int(row["version"])
                if actual_version != expected_version:
                    raise ConcurrentTriggerError(
                        entity_type=entity_type,
                        entity_id=entity_id,
                        expected=expected_version,
                        actual=actual_version,
                    )
                version = actual_version + 1
                if row is None:
                    connection.execute(
                        "INSERT INTO fastlifecycle_entities("
                        "entity_type, entity_id, state_json, data_json, "
                        "version, updated_at) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        (
                            entity_type,
                            entity_id,
                            target_json,
                            values_json,
                            version,
                            now,
                        ),
                    )
                else:
                    connection.execute(
                        "UPDATE fastlifecycle_entities SET state_json = ?, "
                        "data_json = ?, version = ?, updated_at = ? "
                        "WHERE entity_type = ? AND entity_id = ? "
                        "AND version = ?",
                        (
                            target_json,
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
                "was already used for a different trigger."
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
                trigger=str(row["trigger_name"]),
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
