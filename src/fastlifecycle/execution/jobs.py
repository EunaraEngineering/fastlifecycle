"""Experimental local job runner. Handlers must tolerate repeated execution."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable, Mapping
from typing import Any, get_type_hints

from fastlifecycle.application.models import PendingJob
from fastlifecycle.application.ports import JobStorage
from fastlifecycle.domain.entity import JobDefinition, _matches_type


class JobContractError(Exception):
    """A persisted job cannot be interpreted by this runner's handlers."""


class JobLeaseLostError(Exception):
    """A worker lost its lease before starting or settling an attempt."""


class LocalJobRunner:
    """Claim and execute one job at a time using a renewable-by-retry lease."""

    def __init__(
        self,
        storage: JobStorage,
        handlers: Mapping[tuple[str, str], Callable[..., object]] | None = None,
        *,
        jobs: Iterable[JobDefinition[..., Any]] = (),
        lease_seconds: float = 60,
    ) -> None:
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be greater than zero")
        self.storage = storage
        self._handlers: dict[tuple[str, str], Callable[..., object]] = dict(
            handlers or {}
        )
        for definition in jobs:
            key = (definition.name, definition.definition_version)
            if key in self._handlers:
                raise ValueError(f"Duplicate job registration: {key!r}.")
            self._handlers[key] = definition._function
        self.lease_seconds = lease_seconds
        self._started = False

    def _validate(self, job: PendingJob) -> Callable[..., object]:
        label = f"job {job.id} ({job.name!r}, version {job.definition_version!r})"
        handler = self._handlers.get((job.name, job.definition_version))
        if handler is None:
            raise JobContractError(f"Incompatible {label}: handler is not registered.")
        if not isinstance(job.payload, dict) or not all(
            isinstance(key, str) for key in job.payload
        ):
            raise JobContractError(f"Incompatible {label}: payload must be an object.")
        try:
            signature = inspect.signature(handler)
            bound = signature.bind(**job.payload)
            hints = get_type_hints(handler)
        except (TypeError, ValueError, NameError) as error:
            raise JobContractError(
                f"Incompatible {label}: cannot validate handler signature: {error}"
            ) from error
        for name, value in bound.arguments.items():
            parameter = signature.parameters[name]
            if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
                continue
            if not _matches_type(value, hints.get(name, parameter.annotation)):
                raise JobContractError(
                    f"Incompatible {label}: payload field {name!r} has an invalid type."
                )
        return handler

    def start(self) -> None:
        """Check unfinished jobs before accepting work; this is a snapshot only."""
        self._started = False
        for job in self.storage.pending_jobs():
            self._validate(job)
        self._started = True

    async def run_one(self) -> bool:
        """Run one pending or expired job; return false if none is available."""
        if not self._started:
            self.start()
        job = self.storage.claim_job(lease_seconds=self.lease_seconds)
        if job is None:
            return False
        try:
            handler = self._validate(job)
        except JobContractError:
            self.storage.release_job(job)
            raise
        if not self.storage.start_attempt(job):
            raise JobLeaseLostError(f"Cannot start job {job.id}: lease lost.")
        try:
            result = handler(**job.payload)
            if inspect.isawaitable(result):
                result = await result
        except Exception as error:
            if not self.storage.fail_job(job, f"{type(error).__name__}: {error}"):
                raise JobLeaseLostError(
                    f"Cannot fail job {job.id}: lease lost."
                ) from error
            return True
        if not self.storage.complete_job(job, result):
            raise JobLeaseLostError(f"Cannot complete job {job.id}: lease lost.")
        return True
