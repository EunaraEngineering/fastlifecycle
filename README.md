<p align="center">
  <img
    src="docs/assets/fastlifecycle-logo-v1.png"
    alt="FastLifecycle logo: two snakes circle a versioned entity through lifecycle states"
    width="240"
  >
</p>

<h1 align="center">FastLifecycle</h1>

<p align="center"><strong>Entity-centric durable lifecycles for Python.</strong></p>

FastLifecycle is an open-source framework for building durable,
entity-centric business lifecycles in Python. It models business entities as
persistent state machines and connects their transitions to synchronous and
asynchronous jobs.

The project aims for a FastAPI-like developer experience: typed models,
declarative decorators, strong defaults, actionable errors, generated
documentation, and progressive adoption in existing Python applications.

## Project status

FastLifecycle 0.1.0 provides the SQLite/local MVP: typed entities,
public flows with resolved outcomes and invariants, explicit SQLite schema
migrations, optimistic versions, append-only transition history, and command
idempotency. SQLite supports experimental queued DAG flows, standalone process
scheduling, and flow-derived jobs. PostgreSQL, production workers,
outbox delivery, and guaranteed recovery of external effects are not part of
this release.

### API terminology change

Lifecycle methods are declared with `@flow`. This replaces `@trigger` and is a
breaking API change: use `Flow`, `FlowDecision`, `FlowError`, `FlowInputError`,
`InvalidFlowDecisionError`, and `ConcurrentFlowError` in place of their former
`Trigger`-named equivalents. Dispatch results and history expose `.flow` instead
of `.trigger`. Existing SQLite `trigger_name` columns retain their names and data;
no schema migration is required for this rename. External event sources such as
HTTP requests or Kafka messages are not implemented by this change.

## Why FastLifecycle?

Many applications end up representing a business lifecycle through a mix of a
`status` field, application code, queues, workers, cron jobs, callbacks,
retries, locks, and dashboards. The actual state machine becomes implicit and
spread across the system.

FastLifecycle makes the business entity the primary abstraction. A workflow
run is an implementation detail attached to an entity transition, not the
center of the model.

```text
Order #123

pending ──confirm_payment──▶ paid ──begin_fulfillment──▶ fulfilling ──▶ shipped
   └──────────────────────────── cancel ───────────────────────────▶ cancelled
```

The entity lifecycle can contain cycles. Job dependency graphs are a separate
concern. A flow can declare a queued DAG when its jobs need inspection and
recovery. The scheduler can also run processes independently of entities.

## Quickstart

The base package includes the SQLite adapter and local executor with no extra
dependencies. Install it with `pip install fastlifecycle` and explicitly select
SQLite as shown below. Schema migration is a deployment step: constructing a
storage adapter or lifecycle does not create tables.

```python
import asyncio

from fastlifecycle import (
    Entity,
    FastLifecycle,
    State,
    stay,
    transition_to,
    flow,
)
from fastlifecycle.persistence.sqlite import SQLiteStorage


class OrderState(State):
    PENDING = "pending"
    PAID = "paid"
    FULFILLING = "fulfilling"
    SHIPPED = "shipped"
    CANCELLED = "cancelled"


class Order(Entity):
    state: OrderState = OrderState.PENDING
    payment_id: str | None = None

    @flow(is_creation=True)
    def create(self):
        return stay(outcome="created")

    @flow(from_states=(OrderState.PENDING,))
    async def receive_payment_message(self, approved: bool, payment_id: str):
        if approved:
            self.payment_id = payment_id
            return transition_to(
                OrderState.PAID,
                outcome="payment_approved",
                result={"payment_id": payment_id},
            )
        return stay(outcome="payment_pending")


async def main():
    # Apply framework-owned DDL before the application accepts lifecycle work.
    storage = SQLiteStorage("fastlifecycle.db")
    storage.migrate()
    lifecycle = FastLifecycle(storage)
    service = asyncio.create_task(lifecycle.serve())
    try:
        creation = await lifecycle.dispatch(
            Order.create,
            entity_id="order-123",
            idempotency_key="create-order-123",
        )
        await creation.wait()

        execution = await lifecycle.dispatch(
            Order.receive_payment_message,
            entity_id="order-123",
            idempotency_key="provider-message-456",
            approved=True,
            payment_id="pay-456",
        )
        result = await execution.wait()
    finally:
        await lifecycle.aclose()
        await service


asyncio.run(main())
```

Each entity must annotate `state` with an enum derived from `State`. Define its
possible values in that enum and use its members in flow source states and
transition decisions. Strings and members of a different state enum are not
accepted as flow states. This is a breaking change for entities that used raw
strings or ordinary Python enums: derive the enum from `fastlifecycle.State`
and keep existing string values to read previously persisted entity states.
SQLite stores those values as strings.

`result` includes the committed entity version, flow outcome, resolved state
change, and handler result.
`lifecycle.get(Order, "order-123")` returns the latest entity and its version;
`lifecycle.history(Order, "order-123")` returns append-only committed records.

The service invokes the flow handler and commits a successful decision in a
short SQLite transaction. External effects happen outside that transaction
and require application-level reconciliation if interrupted.

### Standalone process scheduler

The experimental scheduler runs a job or a composition independently of an
entity. Migrate SQLite explicitly, register each job once per application
process, then start a worker task and schedule processes:

```python
import asyncio

from fastlifecycle import Scheduler, Worker, job, parallel, sequence
from fastlifecycle.persistence.sqlite import SQLiteStorage


@job(name="example.increment", version="1")
def increment(value: int) -> int:
    return value + 1


@job(name="example.double", version="1")
async def double(value: int) -> int:
    return value * 2


@job(name="example.sum", version="1")
def sum_results(values: list[int]) -> int:
    return sum(values)


async def main() -> None:
    storage = SQLiteStorage("fastlifecycle.db")
    storage.migrate()  # In production run migrations as a deployment step.
    scheduler = Scheduler(storage)
    scheduler.register(increment, double, sum_results)
    worker_task = asyncio.create_task(Worker(scheduler).run())
    try:
        process = sequence(parallel(increment, double), sum_results)
        execution = await scheduler.schedule(process, input=4)
        assert await execution.wait() == 13
    finally:
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)


asyncio.run(main())
```

`sequence` passes each result to the next step; `parallel` gives every branch
the same input and returns a JSON list of results in declaration order. Both
can be nested, and a job itself can be scheduled. Handlers accept one positional
input and must accept its JSON representation; inputs and results must be
JSON-compatible.

Use keyword branches when the next job needs to identify each result.
`parallel(payment=check_payment, stock=check_stock)` passes a dictionary with
the `payment` and `stock` keys to the next job. Annotate that job's input with
a `TypedDict` to declare which names and values it expects.

```python
from typing import TypedDict

from fastlifecycle import FlowDecision, job, parallel, sequence, stay


@job
def check_payment(order_id: str) -> bool:
    return bool(order_id)


@job
def check_stock(order_id: str) -> int:
    return 3 if order_id else 0


class Checks(TypedDict):
    payment: bool
    stock: int


@job
def decide(checks: Checks) -> FlowDecision:
    if checks["payment"] and checks["stock"] > 0:
        return stay(outcome="ready_for_fulfillment")
    return stay(outcome="awaiting_requirements")


plan = sequence(parallel(payment=check_payment, stock=check_stock), decide)
```

Keyword branch order does not affect the graph or its results. Pass all
branches by keyword or all by position. Workers must support named branch
expressions before processing plans that use them.

The FastLifecycle mypy plugin checks adjacent steps in `sequence()` calls of
any length, including async jobs, nested groups, and unpacked tuples with
known steps. For named branches, it checks the result type for each known
key and reports missing or unexpected keys when the consumer accepts a
`TypedDict`.

Install FastLifecycle with mypy in your development environment.

```bash
pip install "fastlifecycle[mypy]"
```

The extra installs mypy alongside the bundled plugin. Enable the plugin in the
mypy configuration used by your editor and CI.

```toml
[tool.mypy]
plugins = ["fastlifecycle.mypy_plugin"]
```

Before any job runs, the scheduler checks direct connections between jobs
whose annotated JSON types are clearly incompatible. This applies to
standalone processes and flow DAGs, including longer and nested sequences.
The worker validates actual inputs before invoking each job, including values
from dynamic compositions that mypy cannot resolve.

Register compatible job names and versions in every worker that should process
them. Missing registrations leave those jobs pending. Keep old definitions
available while jobs for those versions remain unfinished.

`schedule` persists the process graph, inputs, and dependencies atomically. An
optional `idempotency_key` is global to this database: repeating the same key
with the same graph and input returns the original execution, including a
failed one; a different graph or input raises `ValueError`. `get_execution(id)`
returns a handle to an existing process; `wait()` polls until completion or
raises `ProcessFailedError`. A worker runs one job at a time; run multiple
workers for parallelism. A failed handler fails its process immediately and
blocks pending jobs; already running parallel jobs can finish. Handler errors
are not automatically retried in this version.

Jobs, dependency edges and attempt history are stored in the
`fastlifecycle_process*` SQLite tables. Workers atomically claim ready jobs,
renew their leases while running, and fence settlement with a per-attempt token.
Expired leases are reclaimed and their prior attempts marked abandoned. A worker
that loses its lease raises `LeaseLostError`; a service using `run()`
should supervise and restart it. Synchronous handlers run in a separate thread
pool from storage coordination. Async handlers must not block the event loop;
CPU-heavy code may still delay coordination and should be isolated by the
application. Cancellation cannot forcibly stop a running thread or undo an
external effect.

A process execution's `await execution.jobs()` returns a consistent snapshot of
its jobs, dependency ordinals, results, errors, and recorded attempts. A `None`
result is distinguishable from an unfinished job through its status.

Lease expiry or a crash can cause the same handler and external effect to run
more than once. Protect effects with application-level idempotency, using stable
identifiers included in job inputs where needed. SQLite is the only backend;
the multi-process tests exercise local coordination and crash recovery, not a
production distributed deployment. Do not put secrets in payloads or errors.

For processes where an interrupted job must not be retried automatically,
pass `recovery_policy="manual"` to `schedule`. Once a worker checks an expired
lease, the job and process become uncertain and no new jobs in that process
are claimed. After verifying that the original executor stopped and reconciling
its external effects, an operator can call `await execution.resolve_uncertain`
with the job ID, an actor, a reason, and either `action="retry"` or
`action="result", result=...`. This records the resolution in SQLite. A lease
cannot prove that an executor stopped: the operator must verify this before
resolving. This policy does not integrate processes with entity flows.

### Queued DAG flows

Pass a fixed job composition to `@flow(dag=...)` and return its initial input
from the flow method. The service compiles each imported declared DAG once at
startup, before workers claim any jobs. Startup checks registered jobs, known
input and output contracts, named branch keys, and the terminal job. Workers
validate actual values when executing each command.

The same `dispatch()` API enqueues ordinary flows and DAG flows. An ordinary
flow returns a `FlowDecision` directly. A declared DAG flow prepares its
input, then its terminal job returns the `FlowDecision`.

```python
import asyncio
from typing import TypedDict

from fastlifecycle import (
    Entity,
    FastLifecycle,
    FlowDecision,
    SQLiteStorage,
    State,
    flow,
    job,
    parallel,
    sequence,
    stay,
    transition_to,
)


class Status(State):
    NEW = "new"
    READY = "ready"


@job
async def check_payment(order_id: str) -> bool:
    return bool(order_id)


@job
def check_stock(order_id: str) -> int:
    return 3


class Checks(TypedDict):
    payment: bool
    stock: int


@job
def conclude(checks: Checks) -> FlowDecision:
    if not checks["payment"]:
        return stay(outcome="awaiting_payment")
    return transition_to(
        Status.READY,
        outcome="checked",
        changes={"available": checks["stock"]},
    )


class Order(Entity):
    state: Status = Status.NEW
    available: int = 0

    @flow(is_creation=True)
    def create(self) -> FlowDecision:
        return stay(outcome="created")

    @flow(
        dag=sequence(parallel(payment=check_payment, stock=check_stock), conclude),
        from_states=(Status.NEW,),
    )
    def check(self, order_id: str) -> str:
        return order_id


async def main() -> None:
    storage = SQLiteStorage("orders.db")
    storage.migrate()
    service = FastLifecycle(storage)
    serving = asyncio.create_task(service.serve())
    client = FastLifecycle(storage)
    try:
        creation = await client.dispatch(
            Order.create,
            entity_id="order-1",
            idempotency_key="create",
        )
        await creation.wait()
        execution = await client.dispatch(
            Order.check,
            entity_id="order-1",
            idempotency_key="check",
            order_id="order-1",
        )
        result = await execution.wait()
        print(result.outcome, result.target_state)
    finally:
        await service.aclose()
        await serving


asyncio.run(main())
```

- Import the modules that define the entities and jobs before starting each
  service instance and point them at the **same SQLite database file**. Instances can
  claim declarations for different entities concurrently, and workers can run
  independent branches concurrently. For one entity, both queued DAG flows
  and ordinary dispatches share the same database acceptance order. The
  runtime never imports modules based on database contents.
- The example runs the service and a submitting client in the same event
  loop. In a dedicated process, import the application definitions and run
  `asyncio.run(FastLifecycle(storage).serve())` against the migrated database.
  This blocks while the service waits for work and resumes commands already
  in the queue. Applications embedding the service as a task can call
  `await service.aclose()` to stop claiming work and let active attempts
  settle before awaiting the service task. Use a new lifecycle instance to
  start another service after closing it. A command submitted while
  there is no compatible service stays queued until one processes it.
- Save the command ID from `await lifecycle.dispatch(...)` to follow its
  progress. Reopen it with `lifecycle.get_execution(command_id)`
  and inspect its `status()` or linked `process()`. The process exposes its
  dependencies, jobs, results, attempts, and resolutions through `jobs()`.
  SQLite's `flows_for_entity()` exposes the command's `dag_process_id`.
  Reusing the same entity and idempotency key requires the same flow version,
  inputs, and expected version.
- Each job takes one JSON-compatible input. `sequence` passes the previous
  result. `parallel` produces a list in declaration order for positional
  branches or a dictionary for named branches. When a consumer
  needs another shape, declare an adapter job. Use Python type annotations for
  input and output contracts. Workers validate actual values at runtime and
  check that results survive JSON serialization. Branches cannot return
  decisions; the DAG must end in one job that returns `transition_to` or
  `stay` with an optional `changes` mapping of non-state entity fields.
- A successful DAG's stored decision can be finalized by another coordinator
  after a restart. The entity fields, version, transition history, and command
  completion commit together. Keep invariants deterministic and free of
  external effects since competing or restarted coordinators can evaluate
  them more than once. DAG input builders read the entity and return input
  values. The final decision carries entity changes. Flows returning a
  `FlowPlan` prepare that graph per command.
- A failed job blocks its direct and indirect dependents. Jobs on independent
  branches can still start and finish while the DAG is `draining`. The entity's
  queue stays blocked until those branches settle, then the flow reports the
  failure without committing an entity change. A linked job with an expired
  lease requires manual resolution as described above. Import its job
  definition to validate a verified result. For the terminal job, provide a
  `FlowDecision` as the verified result. Committed job results are reused on
  recovery. If the coordinator stops during the declaration before
  linking any process, use `resolve_interrupted_flow` only after confirming it
  stopped and reconciling its effects. SQLite cannot undo an external effect.

For applications that need to own worker lifetimes or select exact versions per
submission, an explicit `FlowCoordinator` and `Scheduler` can still be wired
into `FastLifecycle(storage, flow_coordinator=...)`. This uses the explicit
registrations and worker loops supplied by the application. Register jobs with
the scheduler before registering declared DAG flows with the coordinator.

#### Deploying DAG changes

Each declared DAG is registered as a revision of its entity flow. The revision
captures the job names and versions, dependencies, input wiring, output
expression, and the flow's declared contract. Dispatch pins the revision before
the command is accepted. A retry with the same idempotency key and inputs returns
the original command, including its original revision. Changing the graph
creates a new revision for new commands. Coordinators claim pending commands
only for revisions they provide. Once a process is attached, workers continue
using its saved graph. A coordinator with the same flow version and declared
contract can finalize its saved decision after a topology change.

A DAG job name identifies one input and output contract across job versions in
the shared database. The service rejects a different declared signature,
default, or type under that name at startup, before polling. For a changed
contract, give the job a new name, update the DAG, and keep the original handler
available to finish earlier work. The comparison is deliberately conservative
and includes nested `TypedDict` fields. Unannotated values are treated as `Any`.

Job bodies and flow builders are application code. When their behavior changes,
publish a new `@job(version=...)` or `@flow(version=...)` as appropriate. Keep
the earlier code available while its commands or jobs are outstanding. When
running registered revisions side by side, keep a coordinator for each revision
until its pending commands have attached their processes. Keep workers for the
job versions used by those processes through completion. A flow that returns
`FlowPlan` chooses its graph when the handler runs. It saves the revision when
it attaches the process. Bump that flow's version when its graph selection
logic changes so queued commands still run through the previous builder.

Startup schedules a definition migration against the shared SQLite database.
When a deployment changes a registered DAG, it pauses new starts of that flow
by entity type and flow name, across all instances that share the database.
For example, changing `Order.fulfill` lets `Order.report` and standalone
processes keep running while existing `fulfill` executions settle. The queue
still runs commands in acceptance order for each entity ID. If a paused
`fulfill` is ahead of `report` for the same order, `report` waits its turn.

Services can still enqueue commands for registered definitions. Workers can
keep claiming jobs of flows that already started, and coordinators can finalize
them. Keep the services that provide those definitions running through the
drain. Uncertain executions of the affected flows need resolution before
publication. Renaming a flow registers an independent flow under the new name.
Direct new commands to that name, and keep a service with the original
definition available until its accepted commands finish. Those commands keep
their original identity and revision.

The drain pauses new claims through a shared SQLite record with a renewable
lease. On shutdown the waiting service releases its lease. If the service
stops unexpectedly, its lease expires and queued work can resume. The same
write transaction checks for remaining executions, publishes the definitions,
and removes the deployment's claim pause. Identical registrations reuse their
revision. A contract collision aborts startup. Standalone processes and dynamic
`FlowPlan` graphs register their revisions in the transaction that creates the
process.

The database records each committed definition migration in
`fastlifecycle_definition_migrations`, each registered contract in
`fastlifecycle_job_contracts`, and each graph in `fastlifecycle_dag_revisions`.
`dag_revision_id` links a process or a declared command to its revision, and
`storage.flows_for_entity(...)` exposes that ID for inspection. Earlier
definitions stay available for audit after later deployments.

### Experimental derived jobs

Use `@job` to define a handler and refer to it directly from a flow. Jobs
and the runner remain experimental:

```python
from fastlifecycle import Entity, State, job, stay, flow
from fastlifecycle.execution.jobs import LocalJobRunner


@job(name="orders.notify_customer", version="1")
async def notify_customer(order_id: str) -> None:
    print(f"Notify customer about {order_id}")


class OrderState(State):
    PENDING = "pending"


class Order(Entity):
    state: OrderState = OrderState.PENDING

    @flow(is_creation=True)
    def confirm(self, order_id: str):
        return stay(outcome="confirmed", jobs=(notify_customer.enqueue(order_id),))


runner = LocalJobRunner(storage, jobs=[notify_customer])
runner.start()
```

`enqueue` describes work without calling the handler. SQLite commits jobs with
the entity and history when the flow is dispatched. Arguments must be
JSON-compatible; signature and supported annotations are validated. Handlers
may be synchronous or async, but cannot use positional-only parameters or
`*args`. Register individual functions, not classes or bound instance methods.
Calling a decorated job directly now raises `DirectJobExecutionError` instead
of executing its handler; register it with a runner to execute pending work.
`enqueue()` is also available outside flows and has no persistence or
execution effect on its own. This changes the earlier experimental behavior
that allowed direct calls. The legacy handler mapping accepts ordinary functions,
which remain callable wherever the application holds a reference to them.
This is an API safeguard, not a security boundary against access to Python
internals or direct database writes.
`enqueue` checks the JSON round trip against the handler's supported type
annotations before the flow commits. For example, a tuple serializes as a
list and an enum as its value, so handlers expecting those original Python
types must instead accept their JSON representation. This does not validate
semantic compatibility or annotations outside the supported runtime checks.

The default persistent name is the function's module and qualified name, and
the default version is `"1"`. Renaming or moving a function changes that name;
use an explicit stable `name` when persisted jobs must survive refactoring.
Retain compatible definitions for jobs already stored. Registering the same
name and version twice is an error. The legacy internal `Job(name, version,
payload)` and handler mapping remain supported for existing prototypes.

Call `start()`
before starting the worker loop; `run_one()` also calls it automatically on
first use. Startup checks all pending and running jobs for registered handlers,
matching keyword arguments, and supported runtime type annotations. It raises
`fastlifecycle.execution.jobs.JobContractError` on the first incompatibility.
Handlers receive JSON payload fields as keyword arguments; retain handlers for
versions that may still be pending.

The startup check is a snapshot, so each claimed job is checked again before
its handler runs. If incompatible, the runner releases its lease without
recording an execution attempt and raises `JobContractError`; no shared blocked
state is added. A worker loop must handle this error or stop; repeatedly calling
`run_one()` without intervention can encounter the same job again. The check
uses the job name, definition version, signature, and supported annotations; it
does not prove semantic compatibility or provide schema migrations. A different
worker with a compatible handler may process a released job.

The runner uses an internal job-storage contract; the SQLite adapter owns its
SQL and commits entity, history and jobs together. The base wheel includes
SQLite code, but importing the core does not load it.

SQLite also provides experimental job inspection through
`storage.jobs_for_entity(entity_type=..., entity_id=...)`. Use the fully
qualified `entity_type` from a history record (normally the entity class's
module and qualified name). Each summary includes its originating `history_id`,
entity version, definition name and version, status, attempt count, and last
error. Supply `entity_version` to filter, `limit` (1–1000, default 100) to bound
results, and the last returned `id` as `after_id` for the next page. Pages are
independent reads, not a single snapshot. Payloads and results are omitted;
errors may contain sensitive application data and must be handled accordingly.
The count includes attempts made before schema version 5; `legacy_attempts`
identifies how many have no individual records. For a job summary, use
`storage.attempts_for_job(job_id=summary.id)` to inspect newer attempts, ordered
by number. `limit` (1–1000, default 100) and `after_number` paginate independent
reads. Each record includes status, UTC start and finish times, and error when
available; errors may contain sensitive application data. Missing pre-migration
attempt details are not reconstructed.

The SQLite schema migration verifies that each job has one matching history
origin and rejects missing or duplicate history with an error instead of
choosing an origin. Stop old application and worker processes before migrating
and restart them with the new package. Schema version 5 preserves existing
attempt counts as a legacy baseline; it cannot reconstruct their details. The adapter enables SQLite foreign keys;
external SQL clients must enable `PRAGMA foreign_keys = ON` on their own
connections to enforce the same relationship.
Existing top-level SQLite imports remain available and load the adapter lazily.

The runner claims one pending or expired job with a lease and records an attempt
after validating its contract, before invoking the handler. A recorded start
therefore does not prove that the handler ran. Success and failure update the
job and attempt together; failure returns the job to pending immediately. When
an expired job is reclaimed, an open recorded attempt becomes `abandoned`; its
external effect may still have happened. An expired or replaced claimant cannot
settle an attempt and the runner raises
`fastlifecycle.execution.jobs.JobLeaseLostError`. There is no backoff, retry
limit, lease renewal or worker service. A crash or lease expiry can cause concurrent or repeated execution,
including after an external effect succeeds. Handlers must protect their own
effects against duplicates. This prototype has not established production
multi-process delivery guarantees. Do not put secrets in payloads or errors.
Integration tests exercise competing local processes and recovery after a worker
process exits following an external effect; they demonstrate that effect can be
repeated and do not establish production delivery guarantees.

### Flows, decisions, and invariants

Flows are the public, registrable lifecycle contracts. Set `is_creation=True`
on a flow that creates a new entity. The service checks existence when it claims the command. It records
`EntityAlreadyExistsError` for an existing entity on creation and
`EntityNotFoundError` for a missing entity on an ordinary flow. Calling
`wait()` on either command raises `FlowError` with the recorded details.
A repeated command with the same idempotency key and inputs references the
original command.
Creation commands for the same entity run in queue order. After one creates
the entity, later creation commands fail the existence check before calling
their handlers.

Each `dispatch` requires a non-empty `idempotency_key` identifying the command.
Reuse that key for retries of the same flow and inputs; use a different key for
a different command. The key is scoped to an entity type and ID. This is a
breaking change for callers that omitted it. It prevents duplicate command
commits, but does not guarantee a handler or external effect runs only once.

An ordinary flow accepts a sequence of state enum members in `from_states`.
`None` and empty sequences permit any existing state. Creation flows cannot
specify non-empty `from_states`: no persisted source state exists. Removing the
formerly supported `guards` argument is a breaking API change; guard support is
future work. The handler decides the outcome with
`transition_to(target, outcome=...)` or `stay(outcome=...)`. A `stay` decision
is persisted and versioned like any other accepted flow. Directly assigning
to or deleting `state` on an initialized entity is rejected. Call flows via
`lifecycle.dispatch(Order.flow_name, entity_id=..., idempotency_key=...)`; direct calls on an
entity instance are rejected before the handler executes. The dispatcher also
checks that handlers and invariants do not modify state directly,
including in-place changes, before committing the resolved decision.

These checks protect the supported Python API against accidental bypasses; they
are not a security boundary against code that deliberately uses private Python
internals or writes directly to the database. Direct invocation of a flow on
an entity and direct state assignment on an initialized entity, previously
possible in memory, now raise exceptions; use `dispatch` and `transition_to`.

Mark a zero-argument instance method with `@invariant`; every invariant runs
after the resolved target state is applied and before anything is committed.
Invalid inputs are rejected at submission. Invariant failures are reported by
`wait()` and leave the entity snapshot and history unchanged.

### SQLite entity snapshots

`fastlifecycle_entities.state` stores the current state as plain text for SQL
queries. `data_json` retains the complete entity snapshot, including `state`.
Both are written in the same transaction from the resolved flow decision. Reads
reject inconsistent copies instead of silently choosing one. The snapshot is
current, not a historical snapshot of every entity version. History and command
state values remain JSON-encoded.

Schema version 8 migrates the previous `state_json` column to `state` and
checks that the old value matches the snapshot. If either is invalid or they
disagree, the entire migration rolls back and requires data repair. Stop old
application and worker processes before migrating. This SQL column rename is a
breaking change for direct database consumers; update their queries.

### SQLite migration and configuration

Schema version 9 adds the link between queued flow commands and processes, the
process recovery policy, and audited job resolutions. Existing standalone
processes keep their retry policy.


Run the same explicit migration outside application startup with:

```bash
fastlifecycle-migrate fastlifecycle.db
```

Alternatively, `lifecycle_from_environment()` is opt-in and reads:

```text
FASTLIFECYCLE_STORAGE=sqlite
FASTLIFECYCLE_SQLITE_PATH=fastlifecycle.db
FASTLIFECYCLE_EXECUTION=local
```

It validates the selected profile but does not migrate it. Errors redact URL
credentials if a connection-like setting must be reported.

### Upgrading the dispatch API

`dispatch()` now returns a `FlowExecution` for every flow; `start()` is
replaced by `dispatch()`. Start `serve()` in the application or a dedicated
process, and call `await execution.wait()` wherever the caller needs the
committed result. The service owns flow execution even for ordinary flows.

SQLite schema v10 renames the queue's version field to `flow_version`.
Previously queued DAGs retain their versions and can resume after migration.
Drain ordinary commands submitted by the old caller-owned executor before
upgrading. Legacy commands that remain pending or running require audited
resolution because the old queue did not record the expected entity version.

SQLite schema v11 adds the definition catalog and revision links. Apply the
schema migration once with `fastlifecycle-migrate` before starting v11 services.
For this initial upgrade, drain any queued declared DAG commands that have yet
to attach their process. Earlier schemas did not save their declaration at
enqueue time. Already attached processes retain their saved graphs, results,
and attempts. Bring their original application definitions to the first v11
deployment. Subsequent DAG changes use the startup definition migration.
SQLite schema v12 adds the shared pause used to drain running executions before
publishing changes. SQLite schema v13 scopes that pause to the affected flows.
Apply v13 with `fastlifecycle-migrate` and start v13 services before deploying
changes that use scoped pauses.

### Persistence semantics and limits

For one successful command, FastLifecycle atomically records the entity
snapshot and version, the append-only history record, and the
idempotency command/result and queue completion in one SQLite transaction. A key is scoped to an
entity type and entity ID. Repeating the same flow with identical inputs
returns the original result with `duplicate=True`; reusing the key for another
flow, flow version, inputs or expected version is rejected. An expected
version that differs from the entity version at execution fails the command
with a recorded `ConcurrentFlowError`.

`dispatch` records a command in a SQLite queue before running its handler.
Commands for the same entity type and ID are claimed in database insertion
order; callers for different entities may run concurrently. An identical
idempotency key joins its existing command. Queue records, including failed
commands and repeated submissions, are queryable in `fastlifecycle_flow_queue`
and `fastlifecycle_flow_invocations`; `storage.flows_for_entity(...)` provides
queue records by fully qualified entity type and ID. Validation rejected before
enqueue and conflicting keys are not recorded as submissions.
Queue records include the service hostname, process ID and owner token after
a claim. Process IDs can be reused, so these fields alone cannot establish
that an executor has stopped.

`dispatch()` returns after accepting the command. Use `execution.wait()` to
await its committed result or receive a `FlowError` with recorded failure
details. Cancelling the wait leaves the command queued or running. An
exception or cancellation after the handler starts can leave the command
`uncertain`, because external effects may have occurred. A failure before
handler execution is recorded as `failed` and releases the queue position.
Failed and uncertain commands retain their idempotency keys.

After confirming that the original executor has stopped and reconciling all
possible external effects, an operator may call
`storage.resolve_interrupted_flow(command_id=..., actor=..., reason=...)`.
This records the resolution in `fastlifecycle_flow_resolutions`, marks the
command completed if its result was committed, otherwise failed, and permits
later work. The method cannot verify that the executor stopped or that effects
were reconciled; resolving too early can cause overlapping effects. No timeout
or automatic retry clears a blocked command. Inputs, errors, actor names and
resolution reasons may contain sensitive information.

The queue does not intercept arbitrary external work or guarantee that a
provider operation has completed when a handler returns. External effects
require application-level idempotency and reconciliation. Both direct
decisions and terminal DAG decisions commit their queue completion with the
entity change. Older completed commands remain readable by idempotency key.

All records are regular `fastlifecycle_*` SQLite tables, so they remain
queryable with ordinary SQL. SQLite is intended for a single local application
profile in this MVP; this release makes no production multi-process, delivery,
exactly-once, or durable external-effect claim.

## Design principles

- **Entity-first.** Business entities, their state, and their history are the
  primary model.
- **Consistency before availability.** The local per-entity queue leaves an
  affected entity blocked when execution is uncertain. It does not detect or
  control arbitrary external effects, and manual resolution requires the
  operator to verify that the old executor stopped and reconcile those effects.
- **Database-native.** State remains visible and operable in ordinary SQLite
  tables in the current release.
- **Explicit boundaries.** SQLite persists queued commands and successful
  state changes. Reconciliation of interrupted external effects belongs to
  the application.
- **Transactional flow acceptance.** A resolved state change, its audit
  record, and its command result are persisted atomically.
- **DX-first and typed.** Type hints, decorators, validation, documentation,
  and error messages should make the safe path the easy path.
- **Progressive disclosure.** The local path should require minimal
  configuration; workers, storage adapters, telemetry, and advanced controls
  should appear only when needed.
- **Observable by default.** A user can inspect an entity's state and its
  committed flow history, outcomes, inputs, and outputs with SQL or the
  read API.
- **Explicit guarantees.** Terms such as exactly-once, at-least-once,
  idempotent, and transactional must always state their scope and limits.

## Scope

FastLifecycle is not a general-purpose replacement for Temporal, DBOS, Hatchet,
or a message broker. PostgreSQL and other storage backends remain future work;
the 0.1.0 interface deliberately contains no generic adapter or plugin system.

## Development

FastLifecycle uses a distributable `src/` layout and is managed with
[`uv`](https://docs.astral.sh/uv/). It requires Python 3.10 or newer.

Install the locked development environment and run the quality gates:

```bash
uv sync --all-groups
uv run ruff format --check .
uv run ruff check .
uv run pytest
uv run mypy
```

Tests enforce at least 90% branch coverage. Static type checking runs in mypy
strict mode for both the framework and its tests.

## Distribution

Build source and wheel distributions locally with:

```bash
uv build
```

The package publishes its typing metadata through `py.typed`.

## Roadmap

1. Extend queued DAG flows with conditional paths and operational supervision.
   Research recording external-effect intent and outcome, provider
   idempotency, and reconciliation. See the
   [implementation roadmap](docs/implementation-roadmap.md).
2. Add PostgreSQL only after proving the same entity-centric transactional
   model against a real backend.
3. Prototype durable job delivery, retries, and recovery without making
   external-effect guarantees prematurely.
4. Add entity-centric inspection and telemetry.
5. Stabilize extension points only after repeated validated use cases.

## License

FastLifecycle is licensed under the [Apache License 2.0](LICENSE).
