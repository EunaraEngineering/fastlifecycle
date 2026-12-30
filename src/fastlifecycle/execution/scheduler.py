"""Standalone process scheduling and local asynchronous workers."""

from __future__ import annotations

import asyncio
import inspect
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, get_type_hints

from fastlifecycle.domain.entity import JobDefinition, _matches_type
from fastlifecycle.domain.errors import FlowInputError
from fastlifecycle.domain.serialization import decode_json, encode_json
from fastlifecycle.execution.contracts import types_disjoint
from fastlifecycle.execution.definitions import DagRevision, JobContract
from fastlifecycle.execution.flow_plan import pack_decision
from fastlifecycle.execution.planning import Plan, compile_plan
from fastlifecycle.execution.process import Executable

if TYPE_CHECKING:
    from fastlifecycle.persistence.process_sqlite import Claim, SQLiteProcessStorage
    from fastlifecycle.persistence.sqlite import SQLiteStorage


class LeaseLostError(RuntimeError):
    """A job attempt no longer owns a valid lease."""


class ProcessFailedError(RuntimeError):
    """A process terminated after a job failed."""


@dataclass(frozen=True, slots=True)
class ProcessAttempt:
    """One recorded attempt of a process job."""

    number: int
    status: str
    started_at: float
    finished_at: float | None
    error: str | None


@dataclass(frozen=True, slots=True)
class ProcessResolution:
    """An audited operator decision for an interrupted job."""

    actor: str
    reason: str
    action: str
    result: Any
    created_at: float


@dataclass(frozen=True, slots=True)
class ProcessJob:
    """A process job, its dependencies, result, and attempt history."""

    id: int
    ordinal: int
    name: str
    version: str
    status: str
    dependencies: tuple[int, ...]
    result: Any
    error: str | None
    attempts: tuple[ProcessAttempt, ...]
    resolutions: tuple[ProcessResolution, ...] = ()


@dataclass(frozen=True, slots=True)
class ProcessExecution:
    """A handle for observing a persisted process."""

    id: str
    _storage: SQLiteProcessStorage
    _validate_output: Callable[[str, str, object, bool, str | None], object] | None = (
        field(default=None, repr=False, compare=False)
    )

    async def status(self) -> tuple[str, Any, str | None]:
        """Return status, result and error from storage."""
        return await asyncio.to_thread(self._storage.get, self.id)

    async def jobs(self) -> list[ProcessJob]:
        """Inspect the persisted graph and recorded job attempts."""
        return await asyncio.to_thread(self._storage.jobs, self.id)

    async def resolve_uncertain(
        self,
        job_id: int,
        *,
        actor: str,
        reason: str,
        action: str,
        result: object = None,
    ) -> None:
        """Record an operator's resolution after reconciling external effects."""
        await asyncio.to_thread(
            self._storage.resolve_uncertain,
            self.id,
            job_id,
            actor=actor,
            reason=reason,
            action=action,
            result=result,
            validate_output=self._validate_output,
        )

    async def wait(self, *, poll_interval: float = 0.1) -> Any:
        """Wait for a terminal result while a worker executes separately."""
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        while True:
            status, result, error = await self.status()
            if status == "succeeded":
                return result
            if status == "failed":
                raise ProcessFailedError(f"Process {self.id} failed: {error}")
            await asyncio.sleep(poll_interval)


class Scheduler:
    """Register executable jobs and schedule independent processes in SQLite."""

    _linked_only = False

    def __init__(self, storage: SQLiteStorage) -> None:
        from fastlifecycle.persistence.process_sqlite import SQLiteProcessStorage

        self._storage = SQLiteProcessStorage(storage)
        self._jobs: dict[tuple[str, str], JobDefinition[..., Any]] = {}
        self._deployed_jobs: tuple[JobDefinition[..., Any], ...] | None = None

    def register(self, *jobs: JobDefinition[..., Any]) -> None:
        """Register single-input handlers; each name and version must be unique."""
        pending = dict(self._jobs)
        for job in jobs:
            key = (job.name, job.definition_version)
            if key in pending:
                raise ValueError(f"Duplicate job registration: {key!r}")
            self._check_signature(job)
            pending[key] = job
        self._jobs = pending

    @staticmethod
    def _check_signature(job: JobDefinition[..., Any]) -> None:
        try:
            job._signature.bind(object())
        except TypeError as error:
            raise TypeError(f"Job {job.name!r} must accept one input") from error

    async def schedule(
        self,
        executable: Executable,
        *,
        input: object,
        idempotency_key: str | None = None,
        recovery_policy: str = "retry",
    ) -> ProcessExecution:
        """Persist a process atomically; every job must be registered locally."""
        if idempotency_key == "":
            raise ValueError("idempotency_key must not be empty")
        if recovery_policy not in {"retry", "manual"}:
            raise ValueError("recovery_policy must be 'retry' or 'manual'")
        plan, definitions = self._prepare(executable, input)
        process_id = await asyncio.to_thread(
            self._storage.schedule,
            plan,
            input,
            idempotency_key,
            recovery_policy,
            DagRevision.describe(plan),
            tuple(map(JobContract.describe, definitions)),
        )
        return self.get_execution(process_id)

    def _available_jobs(self) -> dict[tuple[str, str], JobDefinition[..., Any]]:
        return self._jobs

    def _deployment_jobs(self) -> tuple[JobDefinition[..., Any], ...]:
        return tuple(self._available_jobs().values())

    def _deploy(self, jobs: tuple[JobDefinition[..., Any], ...]) -> None:
        from fastlifecycle.persistence.definition_sqlite import deploy_definitions

        if jobs != self._deployed_jobs:
            deploy_definitions(
                self._storage.storage,
                jobs,
                (),
                new_job_names=set() if self._linked_only else None,
            )
            self._deployed_jobs = jobs

    def _plan_jobs(self, plan: Plan) -> tuple[JobDefinition[..., Any], ...]:
        definitions = self._available_jobs()
        jobs: list[JobDefinition[..., Any]] = []
        for job in plan.jobs:
            key = (job.name, job.version)
            definition = definitions.get(key)
            if definition is None:
                raise ValueError(f"Unregistered job {key!r}")
            self._check_signature(definition)
            jobs.append(definition)
        return tuple(jobs)

    def _prepare(
        self, executable: Executable, value: object
    ) -> tuple[Plan, tuple[JobDefinition[..., Any], ...]]:
        plan = compile_plan(executable)
        definitions = self._plan_jobs(plan)
        for job, definition in zip(plan.jobs, definitions, strict=True):
            if not job.dependencies:
                definition.enqueue(value)
            elif "job" in job.input_expression:
                _check_sequence_edge(definitions[job.dependencies[0]], definition)
        return plan, definitions

    def get_execution(self, process_id: str) -> ProcessExecution:
        """Construct a handle for a previously scheduled execution."""
        return ProcessExecution(process_id, self._storage, self._validate_output)

    def _validate_output(
        self, name: str, version: str, result: object, final: bool, contract: str | None
    ) -> object:
        definition = self._available_jobs().get((name, version))
        if definition is None:
            raise ValueError(
                f"Register job {(name, version)!r} to validate its output."
            )
        if (
            contract is not None
            and JobContract.describe(definition).contract_json != contract
        ):
            raise FlowInputError(
                f"Job {(name, version)!r} does not match the stored contract. "
                "Load the original job to resolve this attempt."
            )
        return _validate_result(definition, result, final)


def _check_sequence_edge(
    producer: JobDefinition[..., Any], consumer: JobDefinition[..., Any]
) -> None:
    parameter = next(iter(consumer._signature.parameters))
    try:
        output_hint = get_type_hints(producer._function).get("return", Any)
        input_hint = get_type_hints(consumer._function).get(parameter, Any)
    except NameError:
        # The worker validates values when an annotation cannot be resolved here.
        return
    if types_disjoint(output_hint, input_hint):
        raise TypeError(
            f"Incompatible sequence: job {producer.name!r} returns "
            f"{inspect.formatannotation(output_hint)}, but job {consumer.name!r} "
            f"expects {inspect.formatannotation(input_hint)} for {parameter!r}."
        )


def _validate_result(
    definition: JobDefinition[..., Any], result: object, final: bool
) -> object:
    hint = get_type_hints(definition._function).get("return", Any)
    if not _matches_type(result, hint):
        raise TypeError(f"Invalid output from job {definition.name!r}.")
    if final:
        return pack_decision(result)
    restored = decode_json(encode_json(result))
    if not _matches_type(restored, hint):
        raise TypeError(
            f"Output from {definition.name!r} changed type after JSON encoding."
        )
    return restored


_HANDLERS = ThreadPoolExecutor(thread_name_prefix="fastlifecycle-job")


class Worker:
    """Claim and execute jobs with a renewable, fenced lease."""

    def __init__(
        self,
        scheduler: Scheduler,
        *,
        lease_seconds: float = 30,
        heartbeat_seconds: float = 10,
    ) -> None:
        if lease_seconds <= 0 or not 0 < heartbeat_seconds < lease_seconds:
            raise ValueError(
                "heartbeat_seconds must be positive and less than lease_seconds"
            )
        self.scheduler = scheduler
        self.lease_seconds = lease_seconds
        self.heartbeat_seconds = heartbeat_seconds

    async def _heartbeat(self, claim: Claim) -> None:
        while True:
            await asyncio.sleep(self.heartbeat_seconds)
            try:
                valid = await asyncio.to_thread(
                    self.scheduler._storage.renew, claim, self.lease_seconds
                )
            except Exception as error:
                raise LeaseLostError(f"Cannot renew job {claim.id} lease") from error
            if not valid:
                raise LeaseLostError(f"Job {claim.id} lost its lease")

    async def _invoke(self, claim: Claim, definition: JobDefinition[..., Any]) -> Any:
        payload = definition.enqueue(claim.input).payload
        handler = definition._function
        if inspect.iscoroutinefunction(handler):
            return await handler(**payload)
        from functools import partial

        result = await asyncio.get_running_loop().run_in_executor(
            _HANDLERS, partial(handler, **payload)
        )
        if inspect.isawaitable(result):
            return await result
        return result

    async def run_one(self) -> bool:
        """Execute one available job; return false when no job is ready."""
        jobs = self.scheduler._available_jobs()
        if tuple(jobs.values()) != self.scheduler._deployed_jobs:
            await asyncio.to_thread(self.scheduler._deploy, tuple(jobs.values()))
        claim = await asyncio.to_thread(
            self.scheduler._storage.claim,
            jobs.keys(),
            self.lease_seconds,
            linked_only=self.scheduler._linked_only,
            describe=lambda name, version: JobContract.describe(jobs[name, version]),
        )
        if claim is None:
            return False
        heartbeat = asyncio.create_task(self._heartbeat(claim))
        definition = jobs[(claim.name, claim.version)]
        invocation = asyncio.create_task(self._invoke(claim, definition))
        try:
            done, _ = await asyncio.wait(
                (heartbeat, invocation), return_when=asyncio.FIRST_COMPLETED
            )
            if heartbeat in done:
                await heartbeat
            try:
                result = await invocation
                if claim.linked:
                    result = _validate_result(definition, result, claim.final)
                error = None
            except Exception as exc:
                result = None
                error = f"{type(exc).__name__}: {exc}"
            heartbeat.cancel()
            with suppress(asyncio.CancelledError):
                await heartbeat
            try:
                settled = await asyncio.to_thread(
                    self.scheduler._storage.settle, claim, result, error
                )
            except TypeError as exc:
                settled = await asyncio.to_thread(
                    self.scheduler._storage.settle,
                    claim,
                    None,
                    f"{type(exc).__name__}: {exc}",
                )
            if not settled:
                raise LeaseLostError(f"Job {claim.id} lost its lease")
            return True
        finally:
            heartbeat.cancel()
            invocation.cancel()
            with suppress(asyncio.CancelledError, Exception):
                await heartbeat
            # A synchronous handler in a thread cannot be forcibly stopped.
            invocation.add_done_callback(_consume_result)

    async def run(self, *, poll_interval: float = 0.1) -> None:
        """Poll for work until this task is cancelled."""
        if poll_interval <= 0:
            raise ValueError("poll_interval must be positive")
        while True:
            if not await self.run_one():
                await asyncio.sleep(poll_interval)


def _consume_result(task: asyncio.Task[Any]) -> None:
    with suppress(asyncio.CancelledError, Exception):
        task.result()
