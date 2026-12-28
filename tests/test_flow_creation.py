"""Entity creation, state filters, and concurrent dispatch behavior."""

import asyncio
import sqlite3
from pathlib import Path
from typing import Any, cast

import pytest
from flow_support import dispatch_and_wait, serving

from fastlifecycle import (
    Entity,
    FastLifecycle,
    FlowError,
    FlowInputError,
    IdempotencyConflictError,
    State,
    flow,
    stay,
    transition_to,
)
from fastlifecycle.persistence.sqlite import SQLiteStorage


class Status(State):
    NEW = "new"
    DONE = "done"


class Item(Entity):
    state: Status = Status.NEW
    name: str = ""

    @flow(is_creation=True)
    def create(self, name: str) -> object:
        self.name = name
        return stay(outcome="created")

    @flow(from_states=(Status.NEW,))
    def finish(self) -> object:
        return transition_to(Status.DONE, outcome="done")

    @flow(from_states=[])
    def note(self) -> object:
        return stay(outcome="noted")

    @flow(from_states=())
    def note_tuple(self) -> object:
        return stay(outcome="noted")


def test_creation_existing_and_unrestricted_states(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "example.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)

    async def scenario() -> None:
        with pytest.raises(FlowError, match="does not exist"):
            await dispatch_and_wait(
                lifecycle,
                Item.finish,
                entity_id="one",
                idempotency_key="test-test_flow_creation-60",
            )
        first = await dispatch_and_wait(
            lifecycle,
            Item.create,
            entity_id="one",
            idempotency_key="create",
            name="book",
        )
        duplicate = await dispatch_and_wait(
            lifecycle,
            Item.create,
            entity_id="one",
            idempotency_key="create",
            name="book",
        )
        assert (first.version, duplicate.version, duplicate.duplicate) == (1, 1, True)
        with pytest.raises(IdempotencyConflictError):
            await dispatch_and_wait(
                lifecycle,
                Item.create,
                entity_id="one",
                idempotency_key="create",
                name="other",
            )
        with pytest.raises(FlowError, match="already exists"):
            await dispatch_and_wait(
                lifecycle,
                Item.create,
                entity_id="one",
                idempotency_key="another",
                name="book",
            )
        await dispatch_and_wait(
            lifecycle,
            Item.note,
            entity_id="one",
            idempotency_key="test-test_flow_creation-76",
        )
        await dispatch_and_wait(
            lifecycle,
            Item.finish,
            entity_id="one",
            idempotency_key="test-test_flow_creation-77",
        )
        with pytest.raises(FlowError, match="InvalidStateError"):
            await dispatch_and_wait(
                lifecycle,
                Item.finish,
                entity_id="one",
                idempotency_key="test-test_flow_creation-79",
            )
        await dispatch_and_wait(
            lifecycle,
            Item.note,
            entity_id="one",
            idempotency_key="test-test_flow_creation-80",
        )
        await dispatch_and_wait(
            lifecycle,
            Item.note_tuple,
            entity_id="one",
            idempotency_key="test-test_flow_creation-81",
        )
        assert len(lifecycle.history(Item, "one")) == 5

    asyncio.run(scenario())


def test_dispatch_requires_nonempty_idempotency_key(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "required.db")
    storage.migrate()
    dispatch = cast(Any, FastLifecycle(storage).dispatch)
    with pytest.raises(TypeError, match="idempotency_key"):
        dispatch(Item.create, entity_id="one", name="book")
    for key in ("", None):
        with pytest.raises(FlowInputError, match="non-empty string"):
            asyncio.run(
                dispatch(Item.create, entity_id="one", name="book", idempotency_key=key)
            )


def test_flow_options_reject_contradictory_creation_states() -> None:
    with pytest.raises(ValueError, match="cannot specify from_states"):
        flow(is_creation=True, from_states=(Status.NEW,))(lambda: None)
    assert flow(is_creation=True, from_states=()) is not None
    with pytest.raises(TypeError, match="guards"):
        cast(Any, flow)(guards=())


@pytest.mark.parametrize("same_key", [False, True])
def test_competing_creation_commands(tmp_path: Path, same_key: bool) -> None:
    storage = SQLiteStorage(tmp_path / "race.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)

    async def scenario() -> None:
        first_started = asyncio.Event()
        release_first = asyncio.Event()
        calls = 0

        class RacingItem(Entity):
            state: Status = Status.NEW

            @flow(is_creation=True, version=str(same_key))
            async def create(self) -> object:
                nonlocal calls
                calls += 1
                first_started.set()
                await release_first.wait()
                return stay(outcome="created")

        async with serving(lifecycle):
            first = await lifecycle.dispatch(
                RacingItem.create, entity_id="one", idempotency_key="a"
            )
            try:
                await asyncio.wait_for(first_started.wait(), 5)
                second = await lifecycle.dispatch(
                    RacingItem.create,
                    entity_id="one",
                    idempotency_key="a" if same_key else "b",
                )
                assert calls == 1
            finally:
                release_first.set()
            results = await asyncio.gather(
                first.wait(), second.wait(), return_exceptions=True
            )
        assert calls == 1
        assert len(lifecycle.history(RacingItem, "one")) == 1
        if same_key:
            assert all(not isinstance(result, BaseException) for result in results)
            assert (
                sum(
                    bool(result.duplicate)
                    for result in results
                    if not isinstance(result, BaseException)
                )
                == 1
            )
        else:
            assert (
                sum(
                    isinstance(result, FlowError)
                    and "EntityAlreadyExistsError" in str(result)
                    for result in results
                )
                == 1
            )

    asyncio.run(scenario())


def test_duplicate_committed_before_queue_preserves_result(tmp_path: Path) -> None:
    storage = SQLiteStorage(tmp_path / "late.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)

    async def scenario() -> None:
        first = await dispatch_and_wait(
            lifecycle, Item.create, entity_id="one", idempotency_key="key", name="book"
        )
        with sqlite3.connect(storage.path) as connection:
            connection.execute("DELETE FROM fastlifecycle_flow_invocations")
            connection.execute("DELETE FROM fastlifecycle_flow_queue")
        duplicate = await lifecycle.dispatch(
            Item.create, entity_id="one", idempotency_key="key", name="book"
        )
        assert await duplicate.status() == ("completed", None)
        result = await duplicate.wait()
        assert (result.version, result.duplicate) == (first.version, True)

    asyncio.run(scenario())
