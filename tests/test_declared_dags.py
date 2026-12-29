"""Fixed DAGs are validated before lifecycle workers run."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable
from pathlib import Path
from typing import Any, Literal, TypedDict, cast
from weakref import WeakValueDictionary

import pytest

from fastlifecycle import (
    Entity,
    FastLifecycle,
    FlowCoordinator,
    FlowDecision,
    FlowError,
    FlowInputError,
    Scheduler,
    State,
    Worker,
    flow,
    job,
    parallel,
    sequence,
    stay,
    transition_to,
)
from fastlifecycle.application import flow_dag
from fastlifecycle.domain import entity
from fastlifecycle.execution.planning import Plan, compile_plan
from fastlifecycle.execution.process import Executable, Group
from fastlifecycle.persistence.sqlite import SQLiteStorage


class Status(State):
    PENDING = "pending"
    DONE = "done"


class OrderInput(TypedDict):
    payment: str
    quantity: int


class Checks(TypedDict):
    payment: str
    stock: int


@job
def order_payment(order: OrderInput) -> str:
    return order["payment"]


@job
async def order_stock(order: OrderInput) -> int:
    return order["quantity"] * 2


@job
def decide_order(results: Checks) -> FlowDecision:
    return transition_to(Status.DONE, outcome="assessed", result=results)


@job
def decide_count(count: int) -> FlowDecision:
    return stay(outcome="counted", result=count)


@job
def decide_list(counts: list[int]) -> FlowDecision:
    return stay(outcome="counted", result=counts)


@job
def decide_dict(counts: dict[str, int]) -> FlowDecision:
    return stay(outcome="counted", result=counts)


@job
def decide_with_numeric_keys(counts: dict[int, int]) -> FlowDecision:
    return stay(outcome="counted", result=list(counts.values()))


@job
def optional_checks(checks: Checks | None) -> Awaitable[FlowDecision | None]:
    async def decide() -> FlowDecision:
        return stay(outcome="checked", result=checks)

    return decide()


@job
def opaque_decision(checks: object) -> Any:
    return stay(outcome="checked", result=checks)


@job
def ready_result(order: OrderInput) -> Literal["ready"]:
    return "ready"


@job
def decide_waiting(value: Literal["waiting"]) -> FlowDecision:
    return stay(outcome=value)


ORDER_DAG = sequence(parallel(payment=order_payment, stock=order_stock), decide_order)


class Order(Entity):
    state: Status = Status.PENDING

    @flow(is_creation=True)
    def create(self) -> FlowDecision:
        return stay(outcome="created")

    @flow(dag=ORDER_DAG, from_states=(Status.PENDING,))
    def assess(self, payment: str, quantity: int) -> OrderInput:
        return {"payment": payment, "quantity": quantity}


def database(path: Path) -> SQLiteStorage:
    storage = SQLiteStorage(path)
    storage.migrate()
    return storage


def test_service_compiles_fixed_dag_once_and_supports_simple_flows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    compiled: list[Executable] = []

    def track(executable: Executable) -> Plan:
        compiled.append(executable)
        return compile_plan(executable)

    monkeypatch.setattr(flow_dag, "compile_plan", track)

    async def check() -> None:
        lifecycle = FastLifecycle(database(tmp_path / "flows.db"))
        service = asyncio.create_task(lifecycle.serve())
        try:
            for entity_id in ("one", "two"):
                creation = await lifecycle.dispatch(
                    Order.create, entity_id=entity_id, idempotency_key="create"
                )
                assert (await asyncio.wait_for(creation.wait(), 5)).version == 1
                assert await creation.process() is None
                execution = await lifecycle.dispatch(
                    Order.assess,
                    entity_id=entity_id,
                    idempotency_key="assess",
                    payment=entity_id,
                    quantity=3,
                )
                result = await asyncio.wait_for(execution.wait(), 5)
                assert (result.target_state, result.version, result.result) == (
                    Status.DONE,
                    2,
                    {"payment": entity_id, "stock": 6},
                )
                assert len(lifecycle.history(Order, entity_id)) == 2
            assert compiled.count(ORDER_DAG) == 1
        finally:
            await lifecycle.aclose()
            await service

    asyncio.run(check())


@pytest.mark.parametrize(
    ("dag", "message"),
    [
        (
            Group(
                "sequence",
                (parallel(payment=order_payment, stok=order_stock), decide_order),
            ),
            "missing branches stock and unexpected branches stok",
        ),
        (
            Group(
                "sequence",
                (parallel(payment=order_stock, stock=order_payment), decide_order),
            ),
            "branch 'payment' receives int",
        ),
        (parallel(payment=order_payment, stock=order_stock), "end in a single job"),
        (order_stock, "Final job '.*order_stock' must return FlowDecision"),
        (decide_count, "Job '.*decide_count' input 'count' receives .*OrderInput"),
        (
            Group("sequence", (parallel(payment=order_payment), decide_order)),
            "missing branches stock",
        ),
        (
            Group(
                "sequence",
                (
                    parallel(
                        payment=order_payment, stock=order_stock, extra=order_stock
                    ),
                    decide_order,
                ),
            ),
            "unexpected branches extra",
        ),
        (
            Group("sequence", (parallel(order_stock), decide_count)),
            "receives a parallel list",
        ),
        (
            Group("sequence", (parallel(order_stock, order_payment), decide_list)),
            "parallel branch 2 receives str",
        ),
        (
            Group("sequence", (parallel(stock=order_stock), decide_count)),
            "receives a named parallel dictionary",
        ),
        (
            Group("sequence", (parallel(stock=order_stock), decide_with_numeric_keys)),
            "receives incompatible branch key 'stock'",
        ),
        (
            Group("sequence", (parallel(stock=order_stock), optional_checks)),
            "missing branches payment",
        ),
        (
            Group("sequence", (decide_order, decide_count)),
            "Only the final DAG job may return FlowDecision",
        ),
        (
            Group("sequence", (ready_result, decide_waiting)),
            r"receives Literal\['ready'\]",
        ),
    ],
)
def test_invalid_declared_dag_rejects_startup_before_workers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dag: Executable, message: str
) -> None:
    monkeypatch.setattr(entity, "_flow_definitions", WeakValueDictionary())

    class InvalidOrder(Entity):
        state: Status = Status.PENDING

        @flow(dag=dag, is_creation=True)
        def assess(self) -> OrderInput:
            raise AssertionError("Startup must not call a flow handler.")

    async def unexpected_worker(worker: Worker) -> bool:
        raise AssertionError("Startup validation must precede worker polling.")

    monkeypatch.setattr(Worker, "run_one", unexpected_worker)
    lifecycle = FastLifecycle(database(tmp_path / "flows.db"))
    with pytest.raises(FlowInputError, match=message):
        asyncio.run(lifecycle.serve())


def test_known_dag_still_validates_each_actual_input(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(entity, "_flow_definitions", WeakValueDictionary())

    class InvalidInputOrder(Entity):
        state: Status = Status.PENDING

        @flow(dag=ORDER_DAG, is_creation=True)
        def assess(self) -> OrderInput:
            return cast(OrderInput, {"payment": "paid", "quantity": "wrong"})

    async def check() -> None:
        lifecycle = FastLifecycle(database(tmp_path / "flows.db"))
        service = asyncio.create_task(lifecycle.serve())
        try:
            execution = await lifecycle.dispatch(
                InvalidInputOrder.assess, entity_id="order", idempotency_key="assess"
            )
            with pytest.raises(FlowError, match="Invalid value for job argument"):
                await asyncio.wait_for(execution.wait(), 5)
            assert await execution.process() is None
            assert lifecycle.get(InvalidInputOrder, "order") is None
        finally:
            await lifecycle.aclose()
            await service

    asyncio.run(check())


def test_explicit_coordinator_validates_declared_dag_at_registration(
    tmp_path: Path,
) -> None:
    scheduler = Scheduler(database(tmp_path / "flows.db"))
    coordinator = FlowCoordinator(scheduler)
    with pytest.raises(FlowInputError, match="Unregistered job"):
        coordinator.register(Order.assess)
    scheduler.register(order_payment, order_stock, decide_order)
    coordinator.register(Order.assess)


@pytest.mark.parametrize(
    "dag",
    [
        sequence(parallel(order_stock, order_stock), decide_list),
        sequence(parallel(stock=order_stock), decide_dict),
        Group(
            "sequence",
            (parallel(payment=order_payment, stock=order_stock), optional_checks),
        ),
        sequence(parallel(stock=order_stock), opaque_decision),
    ],
)
def test_registered_dag_accepts_compatible_parallel_contracts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dag: Executable
) -> None:
    monkeypatch.setattr(entity, "_flow_definitions", WeakValueDictionary())

    class CompatibleOrder(Entity):
        state: Status = Status.PENDING

        @flow(dag=dag, is_creation=True)
        def assess(self) -> OrderInput:
            return {"payment": "paid", "quantity": 4}

    scheduler = Scheduler(database(tmp_path / "flows.db"))
    scheduler.register(
        order_payment,
        order_stock,
        decide_list,
        decide_dict,
        optional_checks,
        opaque_decision,
    )
    coordinator = FlowCoordinator(scheduler)
    coordinator.register(CompatibleOrder.assess)


def test_dag_loaded_during_serve_waits_for_a_compatible_service(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        entity,
        "_flow_definitions",
        WeakValueDictionary({id(Order.create): Order.create}),
    )

    async def check() -> None:
        storage = database(tmp_path / "flows.db")
        lifecycle = FastLifecycle(storage)
        service = asyncio.create_task(lifecycle.serve())
        try:
            creation = await lifecycle.dispatch(
                Order.create, entity_id="first", idempotency_key="create"
            )
            await asyncio.wait_for(creation.wait(), 5)

            class LateOrder(Entity):
                state: Status = Status.PENDING

                @flow(dag=ORDER_DAG, is_creation=True)
                def assess(self) -> OrderInput:
                    return {"payment": "paid", "quantity": 4}

            with pytest.raises(FlowError, match="before starting the service"):
                await lifecycle.dispatch(
                    LateOrder.assess, entity_id="late", idempotency_key="assess"
                )
            client = FastLifecycle(storage)
            execution = await client.dispatch(
                LateOrder.assess, entity_id="late", idempotency_key="assess"
            )
            marker = await lifecycle.dispatch(
                Order.create, entity_id="second", idempotency_key="create"
            )
            await asyncio.wait_for(marker.wait(), 5)
            assert await execution.status() == ("pending", None)
        finally:
            await lifecycle.aclose()
            await service

        restarted = FastLifecycle(storage)
        serving = asyncio.create_task(restarted.serve())
        try:
            result = await asyncio.wait_for(execution.wait(), 5)
            assert result.target_state == Status.DONE
        finally:
            await restarted.aclose()
            await serving

    asyncio.run(check())
