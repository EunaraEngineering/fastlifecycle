"""SQLite persistence for standalone process execution."""

from __future__ import annotations

import sqlite3
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fastlifecycle.domain.serialization import decode_json, encode_json
from fastlifecycle.execution.planning import Plan, evaluate

from .definition_sqlite import definition_drain_active, publish_definitions

if TYPE_CHECKING:
    from collections.abc import Set

    from fastlifecycle.execution.definitions import DagRevision, JobContract
    from fastlifecycle.execution.scheduler import ProcessJob
    from fastlifecycle.persistence.sqlite import SQLiteStorage

_NOW = "((julianday('now') - 2440587.5) * 86400.0)"


def migrate_process_schema(db: sqlite3.Connection) -> None:
    """Install process tables within the caller's migration transaction."""
    db.execute(
        "CREATE TABLE fastlifecycle_processes (id TEXT PRIMARY KEY, "
        "input_json TEXT NOT NULL, graph_json TEXT NOT NULL, "
        "output_expr TEXT NOT NULL, status TEXT NOT NULL, result_json TEXT, "
        "error TEXT, idempotency_key TEXT UNIQUE)"
    )
    db.execute(
        "CREATE TABLE fastlifecycle_process_jobs (id INTEGER PRIMARY KEY, "
        "process_id TEXT NOT NULL REFERENCES fastlifecycle_processes(id), "
        "ordinal INTEGER NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, "
        "input_expr TEXT NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL, "
        "token TEXT, lease_until REAL, result_json TEXT, error TEXT, "
        "UNIQUE(process_id, ordinal))"
    )
    db.execute(
        "CREATE TABLE fastlifecycle_process_dependencies ("
        "job_id INTEGER NOT NULL REFERENCES fastlifecycle_process_jobs(id), "
        "dependency_id INTEGER NOT NULL REFERENCES fastlifecycle_process_jobs(id), "
        "PRIMARY KEY(job_id, dependency_id))"
    )
    db.execute(
        "CREATE TABLE fastlifecycle_process_attempts ("
        "job_id INTEGER NOT NULL REFERENCES fastlifecycle_process_jobs(id), "
        "number INTEGER NOT NULL, status TEXT NOT NULL, started_at REAL NOT NULL, "
        "finished_at REAL, error TEXT, PRIMARY KEY(job_id, number))"
    )
    db.execute(
        "CREATE INDEX fastlifecycle_process_ready ON "
        "fastlifecycle_process_jobs(status, id)"
    )


@dataclass(frozen=True, slots=True)
class Claim:
    """A job attempt with its unique fencing token and materialized input."""

    id: int
    process_id: str
    name: str
    version: str
    token: str
    attempt: int
    input: Any
    linked: bool
    final: bool


class SQLiteProcessStorage:
    """Adapter backed by the same explicitly migrated SQLite database."""

    def __init__(self, storage: SQLiteStorage) -> None:
        self.storage = storage

    def schedule(
        self,
        plan: Plan,
        value: object,
        key: str | None,
        recovery_policy: str,
        revision: DagRevision,
        jobs: tuple[JobContract, ...],
    ) -> str:
        """Atomically persist a graph and reject conflicting idempotency keys."""
        self.storage.check_compatible()
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                revision_id = publish_definitions(db, jobs, (revision,))[revision]
                process_id = self._insert(
                    db, plan, value, key, recovery_policy, revision_id
                )
                db.execute("COMMIT")
                return process_id
            except BaseException:
                db.execute("ROLLBACK")
                raise

    @staticmethod
    def _insert(
        db: sqlite3.Connection,
        plan: Plan,
        value: object,
        key: str | None,
        recovery_policy: str,
        revision_id: int,
    ) -> str:
        input_json = encode_json(value)
        graph_json = plan.graph_json()
        output_json = encode_json(plan.output_expression)
        process_id = uuid.uuid4().hex
        if key is not None:
            existing = db.execute(
                "SELECT * FROM fastlifecycle_processes WHERE idempotency_key=?",
                (key,),
            ).fetchone()
            if existing is not None:
                if (
                    existing["input_json"],
                    existing["graph_json"],
                    existing["output_expr"],
                    existing["recovery_policy"],
                ) != (input_json, graph_json, output_json, recovery_policy):
                    raise ValueError("Idempotency key belongs to a different process")
                return str(existing["id"])
        db.execute(
            "INSERT INTO fastlifecycle_processes "
            "(id,input_json,graph_json,output_expr,status,idempotency_key,"
            "recovery_policy,dag_revision_id) VALUES (?,?,?,?,'pending',?,?,?)",
            (
                process_id,
                input_json,
                graph_json,
                output_json,
                key,
                recovery_policy,
                revision_id,
            ),
        )
        ids: list[int] = []
        for ordinal, job in enumerate(plan.jobs):
            row = db.execute(
                "INSERT INTO fastlifecycle_process_jobs "
                "(process_id,ordinal,name,version,input_expr,status,attempts) "
                "VALUES (?,?,?,?,?,'pending',0)",
                (
                    process_id,
                    ordinal,
                    job.name,
                    job.version,
                    encode_json(job.input_expression),
                ),
            )
            assert row.lastrowid is not None
            ids.append(row.lastrowid)
            db.executemany(
                "INSERT INTO fastlifecycle_process_dependencies VALUES (?,?)",
                [(row.lastrowid, ids[dep]) for dep in job.dependencies],
            )
        return process_id

    def claim(
        self,
        registered: Set[tuple[str, str]],
        duration: float,
        *,
        linked_only: bool = False,
        describe: Callable[[str, str], JobContract] | None = None,
    ) -> Claim | None:
        """Claim one ready or expired job in a SQLite write transaction."""
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                now = self._expire_manual_jobs(db, linked_only=linked_only)
                draining = definition_drain_active(db)
                if not linked_only:
                    # For retryable processes, close expired siblings of failed jobs.
                    db.execute(
                        "UPDATE fastlifecycle_process_attempts SET status='abandoned', "
                        "finished_at=? WHERE status='running' AND job_id IN "
                        "(SELECT j.id FROM fastlifecycle_process_jobs j "
                        "JOIN fastlifecycle_processes p ON p.id=j.process_id "
                        "WHERE p.status='failed' AND p.recovery_policy='retry' "
                        "AND j.status='running' AND j.lease_until<=?)",
                        (now, now),
                    )
                    db.execute(
                        "UPDATE fastlifecycle_process_jobs "
                        "SET status='blocked',token=NULL, "
                        "lease_until=NULL WHERE status='running' AND lease_until<=? "
                        "AND process_id IN (SELECT id FROM fastlifecycle_processes "
                        "WHERE status='failed' AND recovery_policy='retry')",
                        (now,),
                    )
                rows = db.execute(
                    "SELECT j.*,p.input_json,p.output_expr,l.command_id "
                    "FROM fastlifecycle_process_jobs j "
                    "JOIN fastlifecycle_processes p ON p.id=j.process_id "
                    "LEFT JOIN fastlifecycle_flow_dags l ON l.dag_id=p.id "
                    "WHERE p.status IN ('pending','running','draining') AND "
                    "(NOT ? OR l.command_id IS NOT NULL) AND "
                    "(NOT ? OR p.status!='pending' OR l.command_id IS NOT NULL) AND "
                    "(j.status='pending' OR (j.status='running' "
                    "AND p.recovery_policy='retry' AND j.lease_until<=?)) "
                    "AND NOT EXISTS (SELECT 1 FROM "
                    "fastlifecycle_process_dependencies d "
                    "JOIN fastlifecycle_process_jobs dep ON dep.id=d.dependency_id "
                    "WHERE d.job_id=j.id AND dep.status!='succeeded') ORDER BY j.id",
                    (linked_only, draining, now),
                )
                row = next(
                    (r for r in rows if (r["name"], r["version"]) in registered), None
                )
                if row is None:
                    db.execute("COMMIT")
                    return None
                if describe is not None:
                    publish_definitions(
                        db, (describe(row["name"], row["version"]),), ()
                    )
                token = uuid.uuid4().hex
                number = int(row["attempts"]) + 1
                db.execute(
                    f"UPDATE fastlifecycle_process_attempts SET status='abandoned', "
                    f"finished_at={_NOW} WHERE job_id=? AND status='running'",
                    (row["id"],),
                )
                db.execute(
                    "UPDATE fastlifecycle_process_jobs SET status='running',token=?, "
                    f"lease_until={_NOW}+?,attempts=? WHERE id=?",
                    (token, duration, number, row["id"]),
                )
                db.execute(
                    "INSERT INTO fastlifecycle_process_attempts "
                    f"(job_id,number,status,started_at) VALUES (?,?,'running',{_NOW})",
                    (row["id"], number),
                )
                db.execute(
                    "UPDATE fastlifecycle_processes SET status='running' "
                    "WHERE id=? AND status='pending'",
                    (row["process_id"],),
                )
                results = self._results(db, str(row["process_id"]))
                value = evaluate(
                    decode_json(row["input_expr"]),
                    decode_json(row["input_json"]),
                    results,
                )
                claim = Claim(
                    int(row["id"]),
                    str(row["process_id"]),
                    str(row["name"]),
                    str(row["version"]),
                    token,
                    number,
                    value,
                    row["command_id"] is not None,
                    decode_json(row["output_expr"]) == {"job": row["ordinal"]},
                )
                db.execute("COMMIT")
                return claim
            except BaseException:
                db.execute("ROLLBACK")
                raise

    @staticmethod
    def _expire_manual_jobs(
        db: sqlite3.Connection, *, linked_only: bool = False
    ) -> float:
        now = float(db.execute(f"SELECT {_NOW}").fetchone()[0])
        db.execute(
            "UPDATE fastlifecycle_process_attempts SET status='uncertain', "
            "finished_at=? WHERE status='running' AND job_id IN "
            "(SELECT j.id FROM fastlifecycle_process_jobs j "
            "JOIN fastlifecycle_processes p ON p.id=j.process_id "
            "WHERE p.recovery_policy='manual' AND j.status='running' "
            "AND j.lease_until<=? AND (NOT ? OR p.id IN "
            "(SELECT dag_id FROM fastlifecycle_flow_dags)))",
            (now, now, linked_only),
        )
        db.execute(
            "UPDATE fastlifecycle_process_jobs SET status='uncertain', "
            "token=NULL,lease_until=NULL WHERE status='running' "
            "AND lease_until<=? AND process_id IN "
            "(SELECT id FROM fastlifecycle_processes "
            "WHERE recovery_policy='manual' AND (NOT ? OR id IN "
            "(SELECT dag_id FROM fastlifecycle_flow_dags)))",
            (now, linked_only),
        )
        db.execute(
            "UPDATE fastlifecycle_processes SET status='uncertain' "
            "WHERE status IN ('pending','running') AND id IN "
            "(SELECT process_id FROM fastlifecycle_process_jobs "
            "WHERE status='uncertain')"
        )
        return now

    @staticmethod
    def _results(db: sqlite3.Connection, process_id: str) -> dict[int, Any]:
        return {
            int(r["ordinal"]): decode_json(r["result_json"])
            for r in db.execute(
                "SELECT ordinal,result_json FROM fastlifecycle_process_jobs "
                "WHERE process_id=? AND status='succeeded'",
                (process_id,),
            )
        }

    def renew(self, claim: Claim, duration: float) -> bool:
        """Renew only the same unexpired claim."""
        with self.storage._connect() as db:
            result = db.execute(
                f"UPDATE fastlifecycle_process_jobs SET lease_until={_NOW}+? "
                f"WHERE id=? AND status='running' AND token=? AND lease_until>{_NOW}",
                (duration, claim.id, claim.token),
            )
            return result.rowcount == 1

    def settle(self, claim: Claim, result: object, error: str | None) -> bool:
        """Fence stale attempts and settle job and process in one transaction."""
        encoded = encode_json(result) if error is None else None
        status = "succeeded" if error is None else "failed"
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                updated = db.execute(
                    "UPDATE fastlifecycle_process_jobs SET status=?,result_json=?, "
                    "error=?,token=NULL,lease_until=NULL WHERE id=? "
                    "AND status='running' "
                    f"AND token=? AND lease_until>{_NOW}",
                    (status, encoded, error, claim.id, claim.token),
                )
                if updated.rowcount != 1:
                    db.execute("COMMIT")
                    return False
                db.execute(
                    "UPDATE fastlifecycle_process_attempts "
                    f"SET status=?,finished_at={_NOW}, "
                    "error=? WHERE job_id=? AND number=?",
                    (status, error, claim.id, claim.attempt),
                )
                if error is not None:
                    self._fail_job(db, claim, error)
                self._complete_if_ready(db, claim.process_id)
                db.execute("COMMIT")
                return True
            except BaseException:
                db.execute("ROLLBACK")
                raise

    @staticmethod
    def _fail_job(db: sqlite3.Connection, claim: Claim, error: str) -> None:
        if not claim.linked:
            db.execute(
                "UPDATE fastlifecycle_processes SET status='failed',error=? "
                "WHERE id=? AND status!='failed'",
                (error, claim.process_id),
            )
            db.execute(
                "UPDATE fastlifecycle_process_jobs SET status='blocked' "
                "WHERE process_id=? AND status='pending'",
                (claim.process_id,),
            )
            return

        db.execute(
            "UPDATE fastlifecycle_processes "
            "SET status='draining',error=COALESCE(error,?) "
            "WHERE id=? AND status!='failed'",
            (error, claim.process_id),
        )
        db.execute(
            "WITH RECURSIVE dependents(id) AS ("
            "SELECT job_id FROM fastlifecycle_process_dependencies "
            "WHERE dependency_id=? UNION "
            "SELECT d.job_id FROM fastlifecycle_process_dependencies d "
            "JOIN dependents ON d.dependency_id=dependents.id) "
            "UPDATE fastlifecycle_process_jobs SET status='blocked' "
            "WHERE status='pending' AND id IN (SELECT id FROM dependents)",
            (claim.id,),
        )

    @classmethod
    def _complete_if_ready(cls, db: sqlite3.Connection, process_id: str) -> None:
        process = db.execute(
            "SELECT status,input_json,output_expr FROM fastlifecycle_processes p "
            "WHERE p.id=? AND p.status IN ('running','draining') AND NOT EXISTS ("
            "SELECT 1 FROM fastlifecycle_process_jobs j WHERE j.process_id=p.id "
            "AND (j.status IN ('pending','running','uncertain') "
            "OR (p.status='running' AND j.status!='succeeded')))",
            (process_id,),
        ).fetchone()
        if process is None:
            return
        if process["status"] == "draining":
            db.execute(
                "UPDATE fastlifecycle_processes SET status='failed' WHERE id=?",
                (process_id,),
            )
            return
        output = evaluate(
            decode_json(process["output_expr"]),
            decode_json(process["input_json"]),
            cls._results(db, process_id),
        )
        db.execute(
            "UPDATE fastlifecycle_processes SET status='succeeded', result_json=? "
            "WHERE id=?",
            (encode_json(output), process_id),
        )

    def resolve_uncertain(
        self,
        process_id: str,
        job_id: int,
        *,
        actor: str,
        reason: str,
        action: str,
        result: object = None,
        validate_output: Callable[[str, str, object, bool, str | None], object]
        | None = None,
    ) -> None:
        """Resolve an uncertain job after verifying the previous executor stopped."""
        if not actor.strip() or not reason.strip():
            raise ValueError("An actor and reason are required for job resolution.")
        if action not in {"retry", "result"}:
            raise ValueError("Resolution action must be 'retry' or 'result'.")
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                row = db.execute(
                    "SELECT j.status,j.ordinal,j.name,j.version,p.output_expr, "
                    "l.command_id,c.contract_json, "
                    "p.status AS process_status FROM "
                    "fastlifecycle_process_jobs j JOIN fastlifecycle_processes p "
                    "ON p.id=j.process_id LEFT JOIN fastlifecycle_flow_dags l "
                    "ON l.dag_id=p.id LEFT JOIN fastlifecycle_job_contracts c "
                    "ON c.name=j.name WHERE j.id=? AND j.process_id=?",
                    (job_id, process_id),
                ).fetchone()
                if row is None or row["status"] != "uncertain":
                    raise ValueError(f"Process job {job_id} is not uncertain.")
                if action == "retry" and row["process_status"] == "failed":
                    raise ValueError("Cannot retry a job of a failed process.")
                encoded = None
                if action == "result":
                    if row["command_id"] is not None:
                        if validate_output is None:
                            raise ValueError(
                                "Open the process through a registered scheduler."
                            )
                        final = decode_json(row["output_expr"]) == {
                            "job": row["ordinal"]
                        }
                        result = validate_output(
                            row["name"],
                            row["version"],
                            result,
                            final,
                            row["contract_json"],
                        )
                    encoded = encode_json(result)
                db.execute(
                    "UPDATE fastlifecycle_process_jobs SET status=?,result_json=? "
                    "WHERE id=?",
                    ("pending" if action == "retry" else "succeeded", encoded, job_id),
                )
                db.execute(
                    "INSERT INTO fastlifecycle_process_resolutions "
                    "(job_id,actor,reason,action,result_json,created_at) "
                    f"VALUES (?,?,?,?,?,{_NOW})",
                    (job_id, actor, reason, action, encoded),
                )
                db.execute(
                    "UPDATE fastlifecycle_processes SET status='running' "
                    "WHERE id=? AND status='uncertain' AND NOT EXISTS "
                    "(SELECT 1 FROM fastlifecycle_process_jobs "
                    "WHERE process_id=? AND status='uncertain')",
                    (process_id, process_id),
                )
                self._complete_if_ready(db, process_id)
                db.execute("COMMIT")
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def get(self, process_id: str) -> tuple[str, Any, str | None]:
        """Read process state and result."""
        with self.storage._connect() as db:
            row = db.execute(
                "SELECT status,result_json,error FROM fastlifecycle_processes "
                "WHERE id=?",
                (process_id,),
            ).fetchone()
        if row is None:
            raise KeyError(process_id)
        result = (
            decode_json(row["result_json"]) if row["result_json"] is not None else None
        )
        return str(row["status"]), result, row["error"]

    def jobs(self, process_id: str) -> list[ProcessJob]:
        """Read the graph and attempts in one consistent database snapshot."""
        from fastlifecycle.execution.scheduler import (
            ProcessAttempt,
            ProcessJob,
            ProcessResolution,
        )

        with self.storage._connect() as db:
            db.execute("BEGIN")
            try:
                if (
                    db.execute(
                        "SELECT 1 FROM fastlifecycle_processes WHERE id=?",
                        (process_id,),
                    ).fetchone()
                    is None
                ):
                    raise KeyError(process_id)
                rows = db.execute(
                    "SELECT * FROM fastlifecycle_process_jobs "
                    "WHERE process_id=? ORDER BY ordinal",
                    (process_id,),
                ).fetchall()
                result = []
                for row in rows:
                    dependencies = db.execute(
                        "SELECT dep.ordinal FROM fastlifecycle_process_dependencies d "
                        "JOIN fastlifecycle_process_jobs dep ON dep.id=d.dependency_id "
                        "WHERE d.job_id=? ORDER BY dep.ordinal",
                        (row["id"],),
                    ).fetchall()
                    attempts = db.execute(
                        "SELECT * FROM fastlifecycle_process_attempts "
                        "WHERE job_id=? ORDER BY number",
                        (row["id"],),
                    ).fetchall()
                    resolutions = db.execute(
                        "SELECT * FROM fastlifecycle_process_resolutions "
                        "WHERE job_id=? ORDER BY id",
                        (row["id"],),
                    )
                    result.append(
                        ProcessJob(
                            id=int(row["id"]),
                            ordinal=int(row["ordinal"]),
                            name=str(row["name"]),
                            version=str(row["version"]),
                            status=str(row["status"]),
                            dependencies=tuple(
                                int(dep["ordinal"]) for dep in dependencies
                            ),
                            result=(
                                decode_json(row["result_json"])
                                if row["result_json"] is not None
                                else None
                            ),
                            error=row["error"],
                            attempts=tuple(
                                ProcessAttempt(
                                    number=int(attempt["number"]),
                                    status=str(attempt["status"]),
                                    started_at=float(attempt["started_at"]),
                                    finished_at=attempt["finished_at"],
                                    error=attempt["error"],
                                )
                                for attempt in attempts
                            ),
                            resolutions=tuple(
                                ProcessResolution(
                                    actor=str(item["actor"]),
                                    reason=str(item["reason"]),
                                    action=str(item["action"]),
                                    result=decode_json(item["result_json"])
                                    if item["result_json"] is not None
                                    else None,
                                    created_at=float(item["created_at"]),
                                )
                                for item in resolutions
                            ),
                        )
                    )
                db.execute("COMMIT")
                return result
            except BaseException:
                db.execute("ROLLBACK")
                raise
