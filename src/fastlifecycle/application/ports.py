"""Outbound ports owned by the application layer."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any, Protocol

from fastlifecycle.domain.entity import Job

from .models import ClaimedJob, HistoryRecord, PendingJob, StoredCommand, StoredEntity


class Storage(Protocol):
    """Operations needed by the local lifecycle application service."""

    def enqueue_flow(
        self,
        *,
        entity_type: str,
        entity_id: str,
        flow: str,
        idempotency_key: str,
        inputs: dict[str, Any],
        owner: str,
    ) -> tuple[int, bool]: ...

    def claim_flow(self, *, command_id: int, owner: str) -> bool: ...

    def flow_status(self, command_id: int) -> tuple[str, str | None]: ...

    def settle_flow(
        self,
        *,
        command_id: int,
        owner: str,
        status: str,
        error: str | None = None,
    ) -> None: ...

    def check_compatible(self) -> None:
        """Verify the framework schema is ready without changing it."""

    def load(self, *, entity_type: str, entity_id: str) -> StoredEntity | None:
        """Load the latest snapshot for one entity."""

    def find_command(
        self,
        *,
        entity_type: str,
        entity_id: str,
        idempotency_key: str | None,
        trigger: str,
        inputs: dict[str, Any],
    ) -> StoredCommand | None:
        """Find a canonical idempotent result before flow code is run."""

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
        """Atomically persist one accepted flow or return its duplicate."""

    def history(self, *, entity_type: str, entity_id: str) -> list[HistoryRecord]:
        """Return committed flow records in their append-only order."""


class Execution(Protocol):
    """Awaited execution boundary, independent from persistence."""

    async def run(self, callback: Callable[..., object], **inputs: object) -> object:
        """Run flow code and await its configured local result."""


class JobStorage(Protocol):
    """Operations needed to lease and settle jobs; tokens fence stale attempts."""

    def claim_job(self, *, lease_seconds: float) -> ClaimedJob | None:
        """Atomically claim an eligible job."""

    def start_attempt(self, job: ClaimedJob) -> bool:
        """Start an attempt if the claim still owns a live lease."""

    def complete_job(self, job: ClaimedJob, result: object) -> bool:
        """Complete the job only if its lease token still matches."""

    def fail_job(self, job: ClaimedJob, error: str) -> bool:
        """Return the job to pending only if its lease token still matches."""

    def pending_jobs(self) -> list[PendingJob]:
        """Return pending and running jobs for a point-in-time startup check."""

    def release_job(self, job: ClaimedJob) -> None:
        """Release an incompatible claim without recording an execution attempt."""
