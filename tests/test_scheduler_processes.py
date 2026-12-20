"""Real-process competition and recovery for the standalone scheduler."""

import asyncio
import sqlite3
import subprocess
import sys
import time
from pathlib import Path

from fastlifecycle import Scheduler, job
from fastlifecycle.persistence.sqlite import SQLiteStorage


@job(name="process.effect")
def effect(value: int) -> int:
    return value


WORKER = """
import asyncio, os, sqlite3, sys
from fastlifecycle import Scheduler, Worker, job
from fastlifecycle.persistence.sqlite import SQLiteStorage
path, mode = sys.argv[1:]
@job(name="process.effect")
def effect(value: int) -> int:
    with sqlite3.connect(path) as db:
        db.execute("INSERT INTO effects VALUES (?)", (value,))
    if mode == "crash": os._exit(77)
    if mode == "wait": sys.stdin.readline()
    return value
scheduler = Scheduler(SQLiteStorage(path))
scheduler.register(effect)
worker = Worker(scheduler, lease_seconds=0.3, heartbeat_seconds=0.05)
print(asyncio.run(worker.run_one()), flush=True)
"""


def prepare(path: Path) -> str:
    storage = SQLiteStorage(path)
    storage.migrate()
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE effects (value INTEGER)")
    scheduler = Scheduler(storage)
    scheduler.register(effect)
    return asyncio.run(scheduler.schedule(effect, input=7)).id


def test_process_claim_and_heartbeat(tmp_path: Path) -> None:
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
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            with sqlite3.connect(path) as db:
                if db.execute("SELECT COUNT(*) FROM effects").fetchone() == (1,):
                    break
            assert worker.poll() is None
            time.sleep(0.01)
        else:
            raise AssertionError("Worker did not start")
        time.sleep(0.4)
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


def test_crash_after_effect_repeats_on_recovery(tmp_path: Path) -> None:
    path = tmp_path / "jobs.db"
    execution_id = prepare(path)
    crashed = subprocess.run(
        [sys.executable, "-c", WORKER, str(path), "crash"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert crashed.returncode == 77
    time.sleep(0.4)
    recovered = subprocess.run(
        [sys.executable, "-c", WORKER, str(path), "complete"],
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    assert recovered.stdout.strip() == "True"
    assert (
        asyncio.run(Scheduler(SQLiteStorage(path)).get_execution(execution_id).wait())
        == 7
    )
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT * FROM effects").fetchall() == [(7,), (7,)]
        assert db.execute(
            "SELECT status FROM fastlifecycle_process_attempts ORDER BY number"
        ).fetchall() == [("abandoned",), ("succeeded",)]
