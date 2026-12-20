"""SQLite persistence for standalone process execution."""

from __future__ import annotations

import sqlite3
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from fastlifecycle.domain.serialization import decode_json, encode_json
from fastlifecycle.execution.planning import Plan, evaluate

if TYPE_CHECKING:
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


class SQLiteProcessStorage:
    """Adapter backed by the same explicitly migrated SQLite database."""

    def __init__(self, storage: SQLiteStorage) -> None:
        self.storage = storage

    def schedule(self, plan: Plan, value: object, key: str | None) -> str:
        """Atomically persist a graph and reject conflicting idempotency keys."""
        self.storage.check_compatible()
        input_json = encode_json(value)
        graph_json = encode_json(
            [
                [job.name, job.version, job.input_expression, job.dependencies]
                for job in plan.jobs
            ]
        )
        output_json = encode_json(plan.output_expression)
        process_id = uuid.uuid4().hex
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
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
                        ) != (input_json, graph_json, output_json):
                            raise ValueError(
                                "Idempotency key belongs to a different process"
                            )
                        db.execute("COMMIT")
                        return str(existing["id"])
                db.execute(
                    "INSERT INTO fastlifecycle_processes "
                    "(id,input_json,graph_json,output_expr,status,idempotency_key) "
                    "VALUES (?,?,?,?,'pending',?)",
                    (process_id, input_json, graph_json, output_json, key),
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
                db.execute("COMMIT")
                return process_id
            except BaseException:
                db.execute("ROLLBACK")
                raise

    def claim(self, registered: set[tuple[str, str]], duration: float) -> Claim | None:
        """Claim one ready or expired job in a SQLite write transaction."""
        with self.storage._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                # Failed parallel branches may still hold running leases. Once those
                # expire, close their attempts without scheduling them again.
                db.execute(
                    "UPDATE fastlifecycle_process_attempts SET status='abandoned', "
                    f"finished_at={_NOW} WHERE status='running' AND job_id IN "
                    "(SELECT j.id FROM fastlifecycle_process_jobs j "
                    "JOIN fastlifecycle_processes p ON p.id=j.process_id "
                    "WHERE p.status='failed' AND j.status='running' "
                    f"AND j.lease_until<={_NOW})"
                )
                db.execute(
                    "UPDATE fastlifecycle_process_jobs "
                    "SET status='blocked',token=NULL, "
                    f"lease_until=NULL WHERE status='running' AND lease_until<={_NOW} "
                    "AND process_id IN (SELECT id FROM fastlifecycle_processes "
                    "WHERE status='failed')"
                )
                rows = db.execute(
                    "SELECT j.*,p.input_json FROM fastlifecycle_process_jobs j "
                    "JOIN fastlifecycle_processes p ON p.id=j.process_id "
                    "WHERE p.status IN ('pending','running') AND "
                    "(j.status='pending' OR (j.status='running' "
                    f"AND j.lease_until<={_NOW})) "
                    "AND NOT EXISTS (SELECT 1 FROM "
                    "fastlifecycle_process_dependencies d "
                    "JOIN fastlifecycle_process_jobs dep ON dep.id=d.dependency_id "
                    "WHERE d.job_id=j.id AND dep.status!='succeeded') ORDER BY j.id"
                )
                row = next(
                    (r for r in rows if (r["name"], r["version"]) in registered), None
                )
                if row is None:
                    db.execute("COMMIT")
                    return None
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
                    "UPDATE fastlifecycle_processes SET status='running' WHERE id=?",
                    (row["process_id"],),
                )
                results = self._results(db, str(row["process_id"]))
                value = evaluate(
                    decode_json(row["input_expr"]),
                    decode_json(row["input_json"]),
                    results,
                )
                db.execute("COMMIT")
                return Claim(
                    int(row["id"]),
                    str(row["process_id"]),
                    str(row["name"]),
                    str(row["version"]),
                    token,
                    number,
                    value,
                )
            except BaseException:
                db.execute("ROLLBACK")
                raise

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
                else:
                    remaining = db.execute(
                        "SELECT 1 FROM fastlifecycle_process_jobs WHERE process_id=? "
                        "AND status!='succeeded' LIMIT 1",
                        (claim.process_id,),
                    ).fetchone()
                    if remaining is None:
                        process = db.execute(
                            "SELECT input_json,output_expr FROM "
                            "fastlifecycle_processes WHERE id=?",
                            (claim.process_id,),
                        ).fetchone()
                        output = evaluate(
                            decode_json(process["output_expr"]),
                            decode_json(process["input_json"]),
                            self._results(db, claim.process_id),
                        )
                        db.execute(
                            "UPDATE fastlifecycle_processes SET status='succeeded', "
                            "result_json=? WHERE id=?",
                            (encode_json(output), claim.process_id),
                        )
                db.execute("COMMIT")
                return True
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
