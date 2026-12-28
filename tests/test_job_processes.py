"""Exercise local SQLite jobs across actual process boundaries."""

from __future__ import annotations

import asyncio
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from flow_support import dispatch_and_wait

from fastlifecycle import Entity, FastLifecycle, State, flow, job, stay
from fastlifecycle.persistence.sqlite import SQLiteStorage


@job(name="process-test.notify")
def notify(order: str) -> None:
    """Describe the handler contract used by the worker subprocesses."""


class OrderState(State):
    NEW = "new"


class Order(Entity):
    state: OrderState = OrderState.NEW

    @flow(is_creation=True)
    def receive(self) -> object:
        return stay(outcome="received", jobs=(notify.enqueue("one"),))


WORKER = """
import asyncio
import os
import sqlite3
import sys
from fastlifecycle.execution.jobs import LocalJobRunner
from fastlifecycle.persistence.sqlite import SQLiteStorage

path, mode = sys.argv[1:]
def notify(order: str) -> str:
    with sqlite3.connect(path) as connection:
        connection.execute('INSERT INTO effects (value) VALUES (?)', (order,))
    if mode == 'crash':
        os._exit(77)
    if mode == 'wait':
        sys.stdin.readline()
    return order

runner = LocalJobRunner(SQLiteStorage(path), {('process-test.notify', '1'): notify},
                        lease_seconds=0.25 if mode == 'crash' else 30)
print(asyncio.run(runner.run_one()), flush=True)
"""


def prepare(path: Path) -> None:
    storage = SQLiteStorage(path)
    storage.migrate()
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE effects (value TEXT NOT NULL)")
    asyncio.run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Order.receive,
            entity_id="one",
            idempotency_key="test-test_job_processes-62",
        )
    )


def wait_for_effect(path: Path, process: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        with sqlite3.connect(path) as connection:
            if connection.execute("SELECT COUNT(*) FROM effects").fetchone() == (1,):
                return
        if process.poll() is not None:
            assert process.stderr is not None
            raise AssertionError(f"Worker exited early: {process.stderr.read()}")
        time.sleep(0.01)
    raise AssertionError("Worker did not start within 10 seconds")


def test_two_processes_do_not_claim_same_active_job(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    prepare(path)
    worker = subprocess.Popen(
        [sys.executable, "-c", WORKER, str(path), "wait"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        wait_for_effect(path, worker)
        competitor = subprocess.run(
            [sys.executable, "-c", WORKER, str(path), "complete"],
            capture_output=True,
            text=True,
            check=True,
            timeout=10,
        )
        assert competitor.stdout.strip() == "False"
        output, errors = worker.communicate("\n", timeout=10)
        assert worker.returncode == 0, errors
        assert output.strip() == "True"
    finally:
        if worker.poll() is None:
            worker.kill()
            worker.communicate(timeout=10)
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT value FROM effects").fetchall() == [("one",)]
        assert connection.execute(
            "SELECT status, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("completed", 1)


def test_crashed_worker_job_recovered_after_lease_expiry(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    prepare(path)
    crashed = subprocess.run(
        [sys.executable, "-c", WORKER, str(path), "crash"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert crashed.returncode == 77, crashed.stderr
    with sqlite3.connect(path) as connection:
        status, attempts, lease_until = connection.execute(
            "SELECT status, attempts, lease_until FROM fastlifecycle_jobs"
        ).fetchone()
    assert (status, attempts) == ("running", 1)
    time.sleep(max(0, lease_until - time.time()) + 0.05)
    recovered = subprocess.run(
        [sys.executable, "-c", WORKER, str(path), "complete"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert recovered.stdout.strip() == "True"
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT value FROM effects").fetchall() == [
            ("one",),
            ("one",),
        ]
        assert connection.execute(
            "SELECT status, attempts FROM fastlifecycle_jobs"
        ).fetchone() == ("completed", 2)
        assert connection.execute(
            "SELECT number, status FROM fastlifecycle_job_attempts ORDER BY number"
        ).fetchall() == [(1, "abandoned"), (2, "succeeded")]
