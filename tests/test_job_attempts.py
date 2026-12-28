"""Integration tests for experimental SQLite job attempt records."""

import asyncio
import sqlite3
from pathlib import Path

import pytest
from flow_support import dispatch_and_wait

from fastlifecycle import Entity, FastLifecycle, State, flow, stay
from fastlifecycle.application.models import ClaimedJob
from fastlifecycle.domain.entity import Job
from fastlifecycle.execution.jobs import (
    JobContractError,
    JobLeaseLostError,
    LocalJobRunner,
)
from fastlifecycle.persistence.sqlite import SQLiteStorage


class OrderState(State):
    NEW = "new"


class Order(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def receive(self) -> object:
        return stay(outcome="ok", jobs=(Job("notify", "1", {}),))


def setup_job(path: Path) -> SQLiteStorage:
    storage = SQLiteStorage(path)
    storage.migrate()
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_job_attempts-35",
        )
    )
    return storage


def test_failed_then_successful_attempts_are_queryable(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")

    def fail() -> None:
        raise RuntimeError("not available")

    assert asyncio.run(LocalJobRunner(storage, {("notify", "1"): fail}).run_one())
    assert asyncio.run(
        LocalJobRunner(storage, {("notify", "1"): lambda: "ok"}).run_one()
    )
    jobs = storage.jobs_for_entity(
        entity_type=f"{Order.__module__}.{Order.__qualname__}", entity_id="one"
    )
    assert len(jobs) == 1 and jobs[0].attempts == 2 and jobs[0].legacy_attempts == 0
    first = storage.attempts_for_job(job_id=jobs[0].id, limit=1)
    second = storage.attempts_for_job(job_id=jobs[0].id, after_number=first[0].number)
    assert [(a.number, a.status, a.error) for a in first + second] == [
        (1, "failed", "RuntimeError: not available"),
        (2, "succeeded", None),
    ]
    assert all(
        a.finished_at is not None and a.started_at.tzinfo is not None
        for a in first + second
    )
    assert storage.attempts_for_job(job_id=999) == []
    for kwargs in [
        dict(job_id=0),
        dict(job_id=1, after_number=-1),
        dict(job_id=1, limit=0),
        dict(job_id=1, limit=1001),
    ]:
        with pytest.raises(ValueError):
            storage.attempts_for_job(**kwargs)


def test_incompatible_job_does_not_record_attempt(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    runner = LocalJobRunner(storage, {("notify", "1"): lambda: None})
    runner.start()
    runner._handlers.clear()
    with pytest.raises(JobContractError):
        asyncio.run(runner.run_one())
    assert storage.attempts_for_job(job_id=1) == []
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT attempts, status FROM fastlifecycle_jobs"
        ).fetchone() == (0, "pending")


def test_claim_before_start_and_expired_start_do_not_create_attempt(
    tmp_path: Path,
) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    old = storage.claim_job(lease_seconds=60)
    assert old is not None
    with sqlite3.connect(storage.path) as connection:
        connection.execute("UPDATE fastlifecycle_jobs SET lease_until = 0")
    assert not storage.start_attempt(old)
    new = storage.claim_job(lease_seconds=60)
    assert new is not None and storage.start_attempt(new)
    assert not storage.start_attempt(new)
    assert [a.number for a in storage.attempts_for_job(job_id=new.id)] == [1]


def test_migrate_v4_preserves_legacy_running_count_and_lease(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    with sqlite3.connect(storage.path) as connection:
        connection.execute("DROP TABLE fastlifecycle_flow_dags")
        connection.execute("DROP TABLE fastlifecycle_process_resolutions")
        connection.execute("DROP TABLE fastlifecycle_flow_invocations")
        connection.execute("DROP TABLE fastlifecycle_flow_resolutions")
        connection.execute("DROP TABLE fastlifecycle_flow_queue")
        connection.execute("DROP TABLE fastlifecycle_process_attempts")
        connection.execute("DROP TABLE fastlifecycle_process_dependencies")
        connection.execute("DROP TABLE fastlifecycle_process_jobs")
        connection.execute("DROP TABLE fastlifecycle_processes")
        connection.execute("DROP TABLE fastlifecycle_job_attempts")
        connection.execute("ALTER TABLE fastlifecycle_jobs DROP COLUMN legacy_attempts")
        connection.execute(
            "ALTER TABLE fastlifecycle_entities RENAME COLUMN state TO state_json"
        )
        connection.execute(
            "UPDATE fastlifecycle_entities SET state_json = json_quote(state_json)"
        )
        connection.execute("UPDATE fastlifecycle_schema_version SET version = 4")
        connection.execute(
            "UPDATE fastlifecycle_jobs SET status='running', attempts=3, "
            "lease_token='old', lease_until=0, error='old error'"
        )
        connection.execute("CREATE TABLE application_data (value TEXT)")
        connection.execute("INSERT INTO application_data VALUES ('keep')")
    storage.migrate()
    storage.migrate()
    job = storage.jobs_for_entity(
        entity_type=f"{Order.__module__}.{Order.__qualname__}", entity_id="one"
    )[0]
    assert (job.attempts, job.legacy_attempts, job.error) == (3, 3, "old error")
    assert storage.attempts_for_job(job_id=job.id) == []
    claim = storage.claim_job(lease_seconds=60)
    assert claim is not None and storage.start_attempt(claim)
    assert storage.complete_job(claim, "ok")
    assert [a.number for a in storage.attempts_for_job(job_id=job.id)] == [4]
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute("SELECT value FROM application_data").fetchone() == (
            "keep",
        )


@pytest.mark.parametrize("operation", ["start", "settle"])
def test_attempt_write_failure_rolls_back_job_change(
    tmp_path: Path, operation: str
) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    claim = storage.claim_job(lease_seconds=60)
    assert claim is not None
    if operation == "settle":
        assert storage.start_attempt(claim)
    with sqlite3.connect(storage.path) as connection:
        action = "INSERT" if operation == "start" else "UPDATE"
        connection.execute(
            f"CREATE TRIGGER reject_attempt BEFORE {action} "
            "ON fastlifecycle_job_attempts "
            "BEGIN SELECT RAISE(ABORT, 'test failure'); END"
        )
    with pytest.raises(sqlite3.IntegrityError, match="test failure"):
        if operation == "start":
            storage.start_attempt(claim)
        else:
            storage.complete_job(claim, "ok")
    with sqlite3.connect(storage.path) as connection:
        status, attempts, token = connection.execute(
            "SELECT status, attempts, lease_token FROM fastlifecycle_jobs"
        ).fetchone()
        assert (status, attempts, token) == (
            "running",
            0 if operation == "start" else 1,
            claim.token,
        )
    records = storage.attempts_for_job(job_id=claim.id)
    assert len(records) == (0 if operation == "start" else 1)
    if records:
        assert records[0].status == "running" and records[0].finished_at is None


def test_expired_lease_cannot_settle_before_reclaim(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    claim = storage.claim_job(lease_seconds=60)
    assert claim is not None and storage.start_attempt(claim)
    with sqlite3.connect(storage.path) as connection:
        connection.execute("UPDATE fastlifecycle_jobs SET lease_until=0")
    assert not storage.complete_job(claim, "late")
    assert not storage.fail_job(claim, "late")
    assert storage.attempts_for_job(job_id=claim.id)[0].status == "running"
    replacement = storage.claim_job(lease_seconds=60)
    assert replacement is not None
    assert storage.attempts_for_job(job_id=claim.id)[0].status == "abandoned"


def test_failed_migration_rolls_back_schema(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    with sqlite3.connect(storage.path) as connection:
        connection.execute("DROP TABLE fastlifecycle_job_attempts")
        connection.execute("ALTER TABLE fastlifecycle_jobs DROP COLUMN legacy_attempts")
        connection.execute(
            "ALTER TABLE fastlifecycle_entities RENAME COLUMN state TO state_json"
        )
        connection.execute(
            "UPDATE fastlifecycle_entities SET state_json = json_quote(state_json)"
        )
        connection.execute("UPDATE fastlifecycle_schema_version SET version = 4")
        connection.execute("CREATE TABLE fastlifecycle_job_attempts (unexpected TEXT)")
    with pytest.raises(sqlite3.OperationalError, match="already exists"):
        storage.migrate()
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT version FROM fastlifecycle_schema_version"
        ).fetchone() == (4,)
        columns = connection.execute("PRAGMA table_info(fastlifecycle_jobs)").fetchall()
        assert "legacy_attempts" not in [column[1] for column in columns]
        assert connection.execute(
            "SELECT status FROM fastlifecycle_jobs"
        ).fetchone() == ("pending",)


@pytest.mark.parametrize("stage", ["start", "success", "failure"])
def test_runner_reports_lost_lease(tmp_path: Path, stage: str) -> None:
    class LosingStorage(SQLiteStorage):
        def start_attempt(self, job: ClaimedJob) -> bool:
            if stage == "start":
                return False
            return super().start_attempt(job)

    path = tmp_path / "jobs.db"
    setup_job(path)
    storage = LosingStorage(path)

    def handler() -> str:
        with sqlite3.connect(path) as connection:
            connection.execute("UPDATE fastlifecycle_jobs SET lease_until=0")
        if stage == "failure":
            raise RuntimeError("handler failed")
        return "ok"

    runner = LocalJobRunner(storage, {("notify", "1"): handler})
    with pytest.raises(JobLeaseLostError, match="lease lost"):
        asyncio.run(runner.run_one())
    assert len(storage.attempts_for_job(job_id=1)) == (0 if stage == "start" else 1)


def test_invalid_result_is_recorded_as_failed_attempt(tmp_path: Path) -> None:
    storage = setup_job(tmp_path / "jobs.db")
    runner = LocalJobRunner(storage, {("notify", "1"): lambda: object()})
    assert asyncio.run(runner.run_one())
    attempt = storage.attempts_for_job(job_id=1)[0]
    assert attempt.status == "failed"
    assert attempt.error is not None and "JSON-compatible" in attempt.error
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT status, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("pending", 1)
