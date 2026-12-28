"""End-to-end SQLite coverage for the flow-driven lifecycle kernel."""

from __future__ import annotations

import asyncio
import sqlite3
from collections.abc import Awaitable
from pathlib import Path
from typing import TypeVar

import pytest
from flow_support import dispatch_and_wait

from fastlifecycle import (
    SCHEMA_VERSION,
    Entity,
    FastLifecycle,
    FlowError,
    FlowInputError,
    IdempotencyConflictError,
    InvalidFlowDecisionError,
    LocalExecution,
    SchemaNotReadyError,
    SQLiteSettings,
    SQLiteStorage,
    flow,
    invariant,
    stay,
    transition_to,
)
from fastlifecycle import (
    State as LifecycleState,
)


class State(LifecycleState):
    DRAFT = "draft"
    APPROVED = "approved"
    CANCELLED = "cancelled"


class Invoice(Entity):
    state: State = State.DRAFT
    amount: int = 1
    approved_by: str | None = None

    @flow(is_creation=True)
    async def receive_payment(self, approved: bool, actor: str) -> object:
        if approved:
            self.approved_by = actor
            return transition_to(
                State.APPROVED,
                outcome="payment_approved",
                result={"approved_by": actor},
            )
        return stay(outcome="payment_pending", result={"actor": actor})

    @flow(is_creation=True)
    def cancel(self, reason: str) -> object:
        return transition_to(State.CANCELLED, outcome="cancelled", result=reason)

    @invariant
    def approved_has_actor(self) -> bool:
        return self.state != State.APPROVED or self.approved_by is not None


class RefreshableInvoice(Entity):
    state: State = State.DRAFT

    @flow(is_creation=True)
    def create(self) -> object:
        return stay(outcome="created")

    @flow
    def receive_message(self, note: str) -> object:
        return stay(outcome="noted", result=note)


@pytest.fixture
def lifecycle(tmp_path: Path) -> FastLifecycle:
    storage = SQLiteStorage(tmp_path / "lifecycle.db")
    storage.migrate()
    return FastLifecycle(storage, LocalExecution())


Result = TypeVar("Result")


def run(awaitable: Awaitable[Result]) -> Result:
    async def wait() -> Result:
        return await awaitable

    return asyncio.run(wait())


def test_flow_resolves_and_persists_its_transition(lifecycle: FastLifecycle) -> None:
    result = run(
        dispatch_and_wait(
            lifecycle,
            Invoice.receive_payment,
            entity_id="invoice-1",
            approved=True,
            actor="ada",
            idempotency_key="message-1",
        )
    )
    assert result.flow == "receive_payment"
    assert result.outcome == "payment_approved"
    assert result.state_changed is True
    assert result.version == 1
    assert result.result == {"approved_by": "ada"}
    entity, version = lifecycle.get(Invoice, "invoice-1") or pytest.fail("missing")
    assert (entity.state, entity.approved_by, version) == (State.APPROVED, "ada", 1)
    history = lifecycle.history(Invoice, "invoice-1")
    assert len(history) == 1
    assert history[0].flow == "receive_payment"
    assert history[0].outcome == "payment_approved"
    assert history[0].source_state == "draft"
    assert history[0].target_state == "approved"


def test_stay_is_an_accepted_audited_outcome(lifecycle: FastLifecycle) -> None:
    result = run(
        dispatch_and_wait(
            lifecycle,
            Invoice.receive_payment,
            entity_id="invoice-1",
            approved=False,
            actor="ada",
            idempotency_key="test-test_lifecycle-125",
        )
    )
    assert (result.outcome, result.state_changed, result.version) == (
        "payment_pending",
        False,
        1,
    )
    entity, version = lifecycle.get(Invoice, "invoice-1") or pytest.fail("missing")
    assert (entity.state, version) == (State.DRAFT, 1)
    history = lifecycle.history(Invoice, "invoice-1")
    assert history[0].state_changed is False
    assert history[0].target_state == "draft"


def test_duplicate_flow_returns_canonical_result_without_new_history(
    lifecycle: FastLifecycle,
) -> None:
    first = run(
        dispatch_and_wait(
            lifecycle,
            Invoice.receive_payment,
            entity_id="invoice-1",
            approved=True,
            actor="ada",
            idempotency_key="message-1",
        )
    )
    duplicate = run(
        dispatch_and_wait(
            lifecycle,
            Invoice.receive_payment,
            entity_id="invoice-1",
            approved=True,
            actor="ada",
            idempotency_key="message-1",
        )
    )
    assert duplicate.duplicate is True
    assert duplicate.outcome == first.outcome
    assert duplicate.result == first.result
    assert len(lifecycle.history(Invoice, "invoice-1")) == 1


def test_reused_key_for_different_flow_input_is_rejected(
    lifecycle: FastLifecycle,
) -> None:
    run(
        dispatch_and_wait(
            lifecycle,
            Invoice.receive_payment,
            entity_id="invoice-1",
            approved=True,
            actor="ada",
            idempotency_key="message-1",
        )
    )
    with pytest.raises(IdempotencyConflictError):
        run(
            dispatch_and_wait(
                lifecycle,
                Invoice.receive_payment,
                entity_id="invoice-1",
                approved=True,
                actor="grace",
                idempotency_key="message-1",
            )
        )


def test_rejections_leave_no_accepted_flow_record(lifecycle: FastLifecycle) -> None:
    with pytest.raises(FlowInputError):
        run(
            dispatch_and_wait(
                lifecycle,
                Invoice.cancel,
                entity_id="invoice-1",
                idempotency_key="test-test_lifecycle-197",
            )
        )

    with pytest.raises(FlowError, match="EntityNotFoundError"):
        run(
            dispatch_and_wait(
                lifecycle,
                RefreshableInvoice.receive_message,
                entity_id="missing",
                note="x",
                idempotency_key="test-test_lifecycle-201",
            )
        )
    assert lifecycle.get(RefreshableInvoice, "missing") is None


def test_state_and_version_conflicts_are_actionable(lifecycle: FastLifecycle) -> None:
    run(
        dispatch_and_wait(
            lifecycle,
            Invoice.cancel,
            entity_id="invoice-1",
            reason="nope",
            idempotency_key="test-test_lifecycle-209",
        )
    )
    with pytest.raises(FlowError, match="EntityAlreadyExistsError"):
        run(
            dispatch_and_wait(
                lifecycle,
                Invoice.cancel,
                entity_id="invoice-1",
                reason="again",
                idempotency_key="test-test_lifecycle-211",
            )
        )
    run(
        dispatch_and_wait(
            lifecycle,
            RefreshableInvoice.create,
            entity_id="invoice-1",
            idempotency_key="test-test_lifecycle-212",
        )
    )
    with pytest.raises(FlowError, match="ConcurrentFlowError"):
        run(
            dispatch_and_wait(
                lifecycle,
                RefreshableInvoice.receive_message,
                entity_id="invoice-1",
                note="old",
                expected_version=0,
                idempotency_key="test-test_lifecycle-215",
            )
        )


def test_invalid_decisions_and_direct_state_mutation_do_not_commit(
    lifecycle: FastLifecycle,
) -> None:
    class Broken(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def no_decision(self) -> object:
            return None

        @flow(is_creation=True)
        def direct_mutation(self) -> object:
            self.state = State.APPROVED
            return transition_to(State.APPROVED, outcome="invalid")

        @flow(is_creation=True)
        def missing_outcome(self) -> object:
            return stay(outcome="")

        @flow(is_creation=True)
        def wrong_target(self) -> object:
            return transition_to("approved", outcome="invalid")

    with pytest.raises(FlowError, match="must return"):
        run(
            dispatch_and_wait(
                lifecycle,
                Broken.no_decision,
                entity_id="invoice-1",
                idempotency_key="test-test_lifecycle-248",
            )
        )
    with pytest.raises(FlowError, match="modified state"):
        run(
            dispatch_and_wait(
                lifecycle,
                Broken.direct_mutation,
                entity_id="invoice-2",
                idempotency_key="test-test_lifecycle-250",
            )
        )
    with pytest.raises(FlowError, match="non-empty outcome"):
        run(
            dispatch_and_wait(
                lifecycle,
                Broken.missing_outcome,
                entity_id="invoice-3",
                idempotency_key="test-test_lifecycle-252",
            )
        )
    with pytest.raises(FlowError, match="does not match"):
        run(
            dispatch_and_wait(
                lifecycle,
                Broken.wrong_target,
                entity_id="invoice-4",
                idempotency_key="test-test_lifecycle-254",
            )
        )
    assert lifecycle.get(Broken, "invoice-1") is None
    assert lifecycle.get(Broken, "invoice-2") is None
    assert lifecycle.get(Broken, "invoice-3") is None
    assert lifecycle.get(Broken, "invoice-4") is None


def test_schema_is_explicit_and_unrelated_tables_are_preserved(tmp_path: Path) -> None:
    path = tmp_path / "shared.db"
    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE application_data (id INTEGER PRIMARY KEY)")
        connection.execute("INSERT INTO application_data VALUES (1)")
    storage = SQLiteStorage(path)
    with pytest.raises(SchemaNotReadyError):
        FastLifecycle(storage).get(Invoice, "invoice-1")
    storage.migrate()
    with sqlite3.connect(path) as connection:
        assert connection.execute("SELECT id FROM application_data").fetchone() == (1,)


def test_invariant_failure_does_not_commit(tmp_path: Path) -> None:
    class BrokenInvoice(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def receive(self) -> object:
            return transition_to(State.APPROVED, outcome="approved")

        @invariant
        def is_valid(self) -> bool:
            return False

    storage = SQLiteStorage(tmp_path / "broken.db")
    storage.migrate()
    local = FastLifecycle(storage)
    with pytest.raises(FlowError, match="InvariantError"):
        run(
            dispatch_and_wait(
                local,
                BrokenInvoice.receive,
                entity_id="invoice-1",
                idempotency_key="test-test_lifecycle-290",
            )
        )
    assert local.get(BrokenInvoice, "invoice-1") is None


def test_type_validation_and_entity_construction_errors(
    lifecycle: FastLifecycle,
) -> None:
    with pytest.raises(FlowInputError, match="approved"):
        run(
            dispatch_and_wait(
                lifecycle,
                Invoice.receive_payment,
                entity_id="bad-input",
                approved="yes",
                actor="ada",
                idempotency_key="test-test_lifecycle-299",
            )
        )
    with pytest.raises(TypeError, match="Unknown fields"):
        Invoice(unknown=True)

    class Required(Entity):
        state: State = State.DRAFT
        label: str

    with pytest.raises(TypeError, match="Missing required"):
        Required()
    with pytest.raises(TypeError, match="must be"):
        Required(label=1)


def test_flow_without_state_filter_updates_existing_entity(
    lifecycle: FastLifecycle,
) -> None:
    run(
        dispatch_and_wait(
            lifecycle,
            RefreshableInvoice.create,
            entity_id="invoice-1",
            idempotency_key="test-test_lifecycle-322",
        )
    )
    first = run(
        dispatch_and_wait(
            lifecycle,
            RefreshableInvoice.receive_message,
            entity_id="invoice-1",
            note="first",
            idempotency_key="test-test_lifecycle-324",
        )
    )
    second = run(
        dispatch_and_wait(
            lifecycle,
            RefreshableInvoice.receive_message,
            entity_id="invoice-1",
            note="again",
            idempotency_key="test-test_lifecycle-329",
        )
    )
    assert (first.version, second.version, second.state_changed) == (2, 3, False)
    with pytest.raises(FlowInputError, match=r"lifecycle\.dispatch"):
        RefreshableInvoice().receive_message(note="direct")


def test_direct_flow_calls_cannot_execute_handlers(lifecycle: FastLifecycle) -> None:
    calls: list[str] = []

    class Direct(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def sync_handler(self) -> object:
            calls.append("sync")
            return stay(outcome="ok")

        @flow
        async def async_handler(self) -> object:
            calls.append("async")
            return stay(outcome="ok")

    entity = Direct()
    with pytest.raises(FlowInputError, match=r"lifecycle\.dispatch"):
        entity.sync_handler()
    with pytest.raises(FlowInputError, match=r"lifecycle\.dispatch"):
        entity.async_handler()
    with pytest.raises(FlowInputError, match="replace flow"):
        entity.sync_handler = lambda: None
    with pytest.raises(FlowInputError, match="delete flow"):
        delattr(entity, "sync_handler")
    assert calls == []
    assert lifecycle.get(Direct, "one") is None
    run(
        dispatch_and_wait(
            lifecycle,
            Direct.sync_handler,
            entity_id="one",
            idempotency_key="test-test_lifecycle-365",
        )
    )
    run(
        dispatch_and_wait(
            lifecycle,
            Direct.async_handler,
            entity_id="one",
            idempotency_key="test-test_lifecycle-366",
        )
    )
    assert calls == ["sync", "async"]


def test_state_cannot_be_assigned_or_deleted_on_loaded_entity(
    lifecycle: FastLifecycle,
) -> None:
    run(
        dispatch_and_wait(
            lifecycle,
            Invoice.cancel,
            entity_id="one",
            reason="cancel",
            idempotency_key="test-test_lifecycle-373",
        )
    )
    entity, version = lifecycle.get(Invoice, "one") or pytest.fail("missing")
    with pytest.raises(InvalidFlowDecisionError, match="modified state directly"):
        entity.state = State.DRAFT
    with pytest.raises(InvalidFlowDecisionError, match="Cannot delete state"):
        del entity.state
    assert entity.state == State.CANCELLED
    assert version == 1
    assert len(lifecycle.history(Invoice, "one")) == 1


def test_state_changes_in_invariants_are_rejected(lifecycle: FastLifecycle) -> None:
    class BadInvariant(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def receive(self) -> object:
            return transition_to(State.APPROVED, outcome="ok")

        @invariant
        def change_state(self) -> bool:
            self.__dict__["state"] = State.CANCELLED
            return True

    with pytest.raises(FlowError, match=r"Invariant.*modified state"):
        run(
            dispatch_and_wait(
                lifecycle, BadInvariant.receive, entity_id="one", idempotency_key="key"
            )
        )
    assert lifecycle.get(BadInvariant, "one") is None
    assert lifecycle.history(BadInvariant, "one") == []


def test_entity_requires_framework_state_enum() -> None:
    class Invalid(Entity):
        state: str = "new"

    with pytest.raises(TypeError, match="must be annotated with a State enum"):
        Invalid()

    class BaseState(Entity):
        state: LifecycleState = State.DRAFT

    with pytest.raises(TypeError, match="must be annotated with a State enum"):
        BaseState()


def test_flow_sources_must_belong_to_entity_state_enum(
    lifecycle: FastLifecycle,
) -> None:
    class OtherState(LifecycleState):
        DRAFT = "draft"

    class InvalidSource(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def create(self) -> object:
            return stay(outcome="created")

        @flow(from_states=[OtherState.DRAFT])
        def receive(self) -> object:
            return stay(outcome="ok")

    run(
        dispatch_and_wait(
            lifecycle,
            InvalidSource.create,
            entity_id="one",
            idempotency_key="test-test_lifecycle-438",
        )
    )
    with pytest.raises(FlowError, match="source states from State"):
        run(
            dispatch_and_wait(
                lifecycle,
                InvalidSource.receive,
                entity_id="one",
                idempotency_key="test-test_lifecycle-440",
            )
        )
    assert len(lifecycle.history(InvalidSource, "one")) == 1


def test_state_enum_survives_sqlite_reload(tmp_path: Path) -> None:
    path = tmp_path / "state.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    run(
        dispatch_and_wait(
            FastLifecycle(storage),
            Invoice.cancel,
            entity_id="one",
            reason="test",
            idempotency_key="test-test_lifecycle-448",
        )
    )

    restored = FastLifecycle(SQLiteStorage(path)).get(Invoice, "one")
    assert restored is not None
    entity, version = restored
    assert entity.state is State.CANCELLED
    assert version == 1
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT state FROM fastlifecycle_entities WHERE entity_id = ?",
            ("one",),
        ).fetchone() == ("cancelled",)


def test_nested_flow_call_cannot_bypass_dispatch(lifecycle: FastLifecycle) -> None:
    calls: list[str] = []

    class Nested(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def inner(self) -> object:
            calls.append("inner")
            return transition_to(State.APPROVED, outcome="approved")

        @flow(is_creation=True)
        def outer(self) -> object:
            return self.inner()

    with pytest.raises(FlowError, match=r"lifecycle\.dispatch"):
        run(
            dispatch_and_wait(
                lifecycle, Nested.outer, entity_id="one", idempotency_key="key"
            )
        )
    assert calls == []
    assert lifecycle.get(Nested, "one") is None
    result = run(
        dispatch_and_wait(
            lifecycle, Nested.inner, entity_id="two", idempotency_key="key"
        )
    )
    duplicate = run(
        dispatch_and_wait(
            lifecycle, Nested.inner, entity_id="two", idempotency_key="key"
        )
    )
    assert result.version == 1
    assert duplicate.duplicate
    assert calls == ["inner"]


def test_rejected_state_tampering_preserves_existing_snapshot(
    lifecycle: FastLifecycle,
) -> None:
    class Existing(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def approve(self) -> object:
            return transition_to(State.APPROVED, outcome="approved")

        @flow
        def tamper(self) -> object:
            self.__dict__["state"] = State.CANCELLED
            return stay(outcome="invalid")

    run(
        dispatch_and_wait(
            lifecycle,
            Existing.approve,
            entity_id="one",
            idempotency_key="test-test_lifecycle-507",
        )
    )
    with pytest.raises(FlowError, match="modified state directly"):
        run(
            dispatch_and_wait(
                lifecycle, Existing.tamper, entity_id="one", idempotency_key="key"
            )
        )
    entity, version = lifecycle.get(Existing, "one") or pytest.fail("missing")
    assert (entity.state, version) == (State.APPROVED, 1)
    assert len(lifecycle.history(Existing, "one")) == 1


def test_unserializable_result_rolls_back(lifecycle: FastLifecycle) -> None:
    class InvalidResult(Entity):
        state: State = State.DRAFT

        @flow(is_creation=True)
        def receive(self) -> object:
            return stay(outcome="accepted", result=object())

    with pytest.raises(FlowError, match="JSON-compatible"):
        run(
            dispatch_and_wait(
                lifecycle,
                InvalidResult.receive,
                entity_id="one",
                idempotency_key="test-test_lifecycle-524",
            )
        )
    assert lifecycle.get(InvalidResult, "one") is None


def test_v1_schema_is_upgraded_to_flow_history(tmp_path: Path) -> None:
    path = tmp_path / "v1.db"
    with sqlite3.connect(path) as connection:
        connection.execute(
            "CREATE TABLE fastlifecycle_schema_version (version INTEGER)"
        )
        connection.execute("INSERT INTO fastlifecycle_schema_version VALUES (1)")
        connection.execute(
            "CREATE TABLE fastlifecycle_entities (entity_type TEXT, entity_id TEXT, "
            "state_json TEXT, data_json TEXT, version INTEGER, updated_at TEXT)"
        )
        connection.execute(
            "CREATE TABLE fastlifecycle_history (id INTEGER PRIMARY KEY, "
            "entity_type TEXT, entity_id TEXT, transition_name TEXT, "
            "source_state_json TEXT, target_state_json TEXT, version INTEGER, "
            "inputs_json TEXT, result_json TEXT, "
            "occurred_at TEXT)"
        )
        connection.execute(
            "CREATE TABLE fastlifecycle_commands (entity_type TEXT, entity_id TEXT, "
            "idempotency_key TEXT, transition_name TEXT, inputs_json TEXT, "
            "result_json TEXT, "
            "version INTEGER, created_at TEXT)"
        )
        connection.execute(
            "INSERT INTO fastlifecycle_history VALUES "
            "(1, 'Invoice', 'one', 'approve', '\"draft\"', '\"approved\"', "
            "1, '{}', 'null', '2026-01-01T00:00:00+00:00')"
        )
        connection.execute(
            "INSERT INTO fastlifecycle_commands VALUES "
            "('Invoice', 'one', 'key', 'approve', '{}', 'null', 1, "
            "'2026-01-01T00:00:00+00:00')"
        )
    storage = SQLiteStorage(path)
    storage.migrate()
    storage.check_compatible()
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT trigger_name, outcome FROM fastlifecycle_history"
        ).fetchone() == ("approve", "transition")


def test_migration_validation_and_forward_compatibility(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="must not be empty"):
        SQLiteSettings("")
    with pytest.raises(ValueError, match="greater than zero"):
        SQLiteSettings(tmp_path / "a.db", timeout_seconds=0)
    with pytest.raises(ValueError, match="parent directory"):
        SQLiteStorage(tmp_path / "missing" / "db.sqlite").migrate()

    path = tmp_path / "versioned.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE fastlifecycle_schema_version SET version = ?", (SCHEMA_VERSION + 1,)
        )
    with pytest.raises(Exception, match="newer"):
        storage.check_compatible()
    with pytest.raises(Exception, match="newer"):
        storage.migrate()


def _downgrade_entity_state_to_v7(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.executescript(
            """
            DROP TABLE fastlifecycle_flow_dags;
            DROP INDEX fastlifecycle_flow_dag_queue_idx;
            ALTER TABLE fastlifecycle_flow_queue DROP COLUMN flow_version;
            ALTER TABLE fastlifecycle_flow_queue DROP COLUMN expected_version;
            DROP TABLE fastlifecycle_process_resolutions;
            ALTER TABLE fastlifecycle_processes DROP COLUMN recovery_policy;
            """
        )
        connection.execute(
            "ALTER TABLE fastlifecycle_entities RENAME COLUMN state TO state_json"
        )
        connection.execute(
            "UPDATE fastlifecycle_entities SET state_json = json_quote(state_json)"
        )
        connection.execute("UPDATE fastlifecycle_schema_version SET version = 7")


def test_migrate_v7_state_preserves_snapshot_and_history(tmp_path: Path) -> None:
    path = tmp_path / "old.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    run(
        dispatch_and_wait(
            lifecycle, RefreshableInvoice.create, entity_id="one", idempotency_key="c"
        )
    )
    _downgrade_entity_state_to_v7(path)

    storage.migrate()
    storage.migrate()
    with sqlite3.connect(path) as connection:
        state, snapshot, version = connection.execute(
            "SELECT state, data_json, version FROM fastlifecycle_entities"
        ).fetchone()
        assert (state, version) == ("draft", 1)
        assert '"state":"draft"' in snapshot
    restored = lifecycle.get(RefreshableInvoice, "one")
    assert restored is not None
    assert restored[0].state is State.DRAFT
    assert len(lifecycle.history(RefreshableInvoice, "one")) == 1
    run(
        dispatch_and_wait(
            lifecycle,
            RefreshableInvoice.receive_message,
            entity_id="one",
            idempotency_key="n",
            note="ok",
        )
    )
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT state, json_extract(data_json, '$.state'), version "
            "FROM fastlifecycle_entities"
        ).fetchone() == ("draft", "draft", 2)


@pytest.mark.parametrize(
    "stored_state,snapshot",
    [
        ('"approved"', '{"state":"draft"}'),
        ("not-json", '{"state":"draft"}'),
        ("42", '{"state":42}'),
        ('"draft"', "[]"),
    ],
)
def test_v7_state_migration_rejects_invalid_data_and_rolls_back(
    tmp_path: Path, stored_state: str, snapshot: str
) -> None:
    path = tmp_path / "invalid.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    run(
        dispatch_and_wait(
            FastLifecycle(storage),
            RefreshableInvoice.create,
            entity_id="one",
            idempotency_key="c",
        )
    )
    _downgrade_entity_state_to_v7(path)
    with sqlite3.connect(path) as connection:
        connection.execute(
            "UPDATE fastlifecycle_entities SET state_json=?, data_json=?",
            (stored_state, snapshot),
        )
    with pytest.raises(SchemaNotReadyError, match="invalid or inconsistent"):
        storage.migrate()
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT version FROM fastlifecycle_schema_version"
        ).fetchone() == (7,)
        assert connection.execute(
            "SELECT state_json, data_json FROM fastlifecycle_entities"
        ).fetchone() == (stored_state, snapshot)


def test_inconsistent_state_is_detected_on_read(tmp_path: Path) -> None:
    from fastlifecycle.domain.errors import StorageError

    path = tmp_path / "inconsistent.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    run(
        dispatch_and_wait(
            lifecycle, RefreshableInvoice.create, entity_id="one", idempotency_key="c"
        )
    )
    with sqlite3.connect(path) as connection:
        connection.execute("UPDATE fastlifecycle_entities SET state = 'other'")
    with pytest.raises(StorageError, match="Inconsistent state and snapshot"):
        lifecycle.get(RefreshableInvoice, "one")


def test_state_text_tracks_transition_and_duplicate(tmp_path: Path) -> None:
    class Purchase(Entity):
        state: State = State.DRAFT
        amount: int = 5

        @flow(is_creation=True)
        def create(self) -> object:
            return stay(outcome="created")

        @flow(from_states=(State.DRAFT,))
        def cancel(self) -> object:
            return transition_to(State.CANCELLED, outcome="cancelled")

    path = tmp_path / "transition.db"
    storage = SQLiteStorage(path)
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    run(
        dispatch_and_wait(
            lifecycle, Purchase.create, entity_id="one", idempotency_key="c"
        )
    )
    first = run(
        dispatch_and_wait(
            lifecycle, Purchase.cancel, entity_id="one", idempotency_key="x"
        )
    )
    repeated = run(
        dispatch_and_wait(
            lifecycle, Purchase.cancel, entity_id="one", idempotency_key="x"
        )
    )
    assert first.version == repeated.version == 2
    assert repeated.duplicate
    with sqlite3.connect(path) as connection:
        assert connection.execute(
            "SELECT state, json_extract(data_json, '$.state'), "
            "json_extract(data_json, '$.amount'), version FROM fastlifecycle_entities"
        ).fetchone() == ("cancelled", "cancelled", 5, 2)
    assert len(lifecycle.history(Purchase, "one")) == 2


def test_commit_rejects_snapshot_with_different_state(tmp_path: Path) -> None:
    from fastlifecycle.domain.errors import StorageError

    storage = SQLiteStorage(tmp_path / "commit.db")
    storage.migrate()
    with pytest.raises(StorageError, match="Inconsistent state and snapshot"):
        storage.commit(
            entity_type="Order",
            entity_id="one",
            trigger="create",
            outcome="created",
            source_state=None,
            target_state="draft",
            state_changed=True,
            expected_version=0,
            entity_values={"state": "cancelled"},
            inputs={},
            result=None,
            idempotency_key="c",
            jobs=(),
        )
    with sqlite3.connect(storage.path) as connection:
        assert connection.execute(
            "SELECT count(*) FROM fastlifecycle_entities"
        ).fetchone() == (0,)
        assert connection.execute(
            "SELECT count(*) FROM fastlifecycle_history"
        ).fetchone() == (0,)
        assert connection.execute(
            "SELECT count(*) FROM fastlifecycle_commands"
        ).fetchone() == (0,)
