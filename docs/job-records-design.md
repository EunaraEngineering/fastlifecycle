# Job and attempt records design

## Status and scope

This document describes the SQLite origin and attempt-record slices and a
proposed worker and recovery design. It is not a production guarantee. The
README specifies the implemented behavior and limits. The goal is
to inspect work from the entity that produced it and preserve enough evidence
to recover it after worker failures. It does not design a broker, a job DAG,
a scheduler, or a public storage plugin interface.

The [reference lifecycle](product-vision.md#reference-scenario-order-fulfillment)
provides the motivating example and failure cases. The existing
[implementation roadmap](implementation-roadmap.md) sets the backend and test
requirements.

## Existing prototype

SQLite schema version 5 stores jobs with entity type, ID, and committed entity
version, definition name and version, JSON payload, status, attempt count, lease
token and deadline, result, and last error. Jobs are inserted in the same
transaction as the accepted trigger and history. That version links a
job to its originating history record even when a command has no idempotency
key. A unique history index and a foreign key enforce the link when SQLite
foreign-key enforcement is enabled. Experimental `SQLiteStorage.jobs_for_entity`
provides bounded inspection of job summaries.

The local runner claims pending or expired jobs and uses the lease token to
avoid overwriting a subsequently claimed job. It increments a counter when it
claims and reverses that increment when it releases an incompatible definition.
It stores new attempts individually and preserves pre-migration counts as a
legacy baseline without fabricating old details. It has no retry delay or limit,
lease renewal, operational worker service, or production multi-process guarantee. See the
README for the complete current boundary and tests.

## Proposed records

Names below describe logical fields, not a frozen SQL schema or public API.
Timestamps should use one documented UTC representation and a database clock
strategy defined per backend. Store only JSON-compatible payloads and results;
the application remains responsible for avoiding secrets in them. Retention,
redaction, and size limits need a separate explicit policy before production.

### Job: one unit of work

| Field | Purpose |
| --- | --- |
| `id` | Stable persisted job identity, reused across attempts and suitable for deriving an external idempotency key. It must not be reused after deletion. |
| `entity_type`, `entity_id`, `entity_version` | Identify the originating accepted trigger through its history record. An accepted `stay` also has a new version. |
| `name`, `definition_version`, `payload` | Persist the handler contract and its input; retain compatible definitions for unfinished work. |
| `status` | Current operational state: `pending`, `running`, `completed`, or `failed`. |
| `created_at`, `updated_at` | Support inspection and operational ordering. |
| `available_at` | Earliest time pending work may be claimed, allowing a later retry policy without a scheduler dependency. |
| `attempt_count` | Number of actual handler attempts, not incompatible contract checks; maintained atomically with attempt creation. |
| `lease_token`, `lease_until` | Current claim identity and deadline while running; cleared when settled or released. Treat token as operational data, not as an external idempotency key. |
| `result` | Successful handler result when completed; absent for unfinished work. |
| `last_error` | Optional summary of the latest recorded failure; attempt records are the source for the detailed timeline. |

New jobs need a uniqueness constraint on the history identity
`(entity_type, entity_id, version)` and a foreign key from the corresponding
job fields, or another equally enforceable link to a history ID. Validate
existing history for duplicate identities and missing links before adding a
constraint; do not silently attach a job to an arbitrary history row. Keep the
identity useful to SQL clients and independent of an optional command key.
A job ID used as an external key needs a deployment/database namespace if
multiple installations can contact the same provider; backup restore and clone
behavior must be defined before exposing such a key as a guarantee.

### Attempt: one handler invocation

| Field | Purpose |
| --- | --- |
| `job_id`, `number` | Identify an attempt; `(job_id, number)` is unique and numbers increase per job. |
| `started_at`, `finished_at` | Bound the observable attempt lifetime; finish time may be absent while active. |
| `status` | `running`, `succeeded`, `failed`, or `abandoned`. |
| `error` | Sanitized failure summary for a failed attempt, when available. |

Attempt rows are created when the worker has validated the job contract and is
about to invoke the handler. A claim is not itself proof that the handler ran:
a crash can happen immediately after the attempt record commits. Thus an
attempt means an invocation was authorized, not proof of an external effect.
An abandoned attempt means its lease expired and was superseded; it says
nothing about whether its handler or an external request completed.
Attempt rows are mutable only for their single terminal settlement, never
repurposed for another invocation. Job state is a current projection; the
append-only entity history remains unchanged by retries.

## State and transaction rules

1. **Accept:** an accepted trigger commits entity snapshot, version, history,
   optional command result, and pending jobs together. Duplicate keyed commands
   return their original result without inserting new jobs. Rejected triggers
   and failed commits insert none of these successful records.
2. **Claim:** select one eligible pending job, or recover a running job with an
   expired lease, in a short database transaction. Assign a fresh unpredictable
   token and deadline. A recovered claim closes the prior running attempt as
   `abandoned` if one exists. Claims must be serialized or guarded so concurrent
   workers cannot both acquire the same current lease.
3. **Validate and start:** check the registered name, version, signature, and
   supported payload annotations before creating an attempt. An incompatible
   job is released without incrementing `attempt_count`; surface an actionable
   error so the worker does not silently spin. After validation, create the
   running attempt and increment the count atomically, conditional on the
   current claim token and an unexpired lease. Never invoke a handler when this
   transaction fails. A crash between claim and start leaves no attempt and is
   recovered via the lease.
4. **Execute:** run outside the database transaction. A lease can expire while
   a handler is still running. A future renewal operation must be conditional
   on current ownership and must not resurrect an expired lease.
5. **Settle:** in one short transaction, condition on job ID, token, running
   status, and an unexpired lease, then terminally update the running attempt
   and update the job. Success sets `completed` and stores the result. Failure
   records the attempt error and either sets `pending` with `available_at` or
   sets `failed` after the configured limit. A stale or expired claimant must
   update neither record and must receive an observable lost-lease outcome.
6. **Recover:** a future claimant may reclaim an expired lease. A manual retry
   of a failed job is a separate, authorized and audited operation whose policy
   and audit record are not specified by this increment. Do not silently retry
   exhausted work.

The retry limit, backoff, clock authority, renewal timing, and operator actions
are policy decisions for the worker increment. Until they exist, do not expose
`failed` or `available_at` as working product behavior. None of these rules
makes an external effect exactly once: a handler can finish the external call
and crash before settlement. External idempotency or reconciliation remains an
application and provider concern.

## Inspection contract

A first internal read operation should return a bounded, deterministically
ordered page of jobs for `(entity_type, entity_id)`, optionally restricted to
an entity version, with their attempts ordered by attempt number. Include job
identity, origin version, definition, state, timing, attempt count, and failure
summary; leave payloads and results opt-in until access and redaction rules are
defined. The entity history provides the trigger and outcome for each origin.
Use indexes for entity/version/job ordering and attempt lookup. This is a
proposed read model, not a public method signature or an operator UI.

For example, an operator inspecting `order-123` could see the payment trigger
at version 2, its shipment job, an abandoned first attempt, and a successful
second attempt. The timeline must not infer that the first attempt had no
external effect. Ordering by entity version and per-job attempt number avoids
using timestamps as a concurrency order.

## Migration and compatibility

A future explicit, forward-only SQLite migration must preserve all existing
jobs, IDs, statuses, payloads, tokens, deadlines, counters, results, errors,
and history links. Validate the existing version-to-history mapping before
adding any new uniqueness or foreign-key constraints; fail with actionable
diagnostics if it cannot be established. Add the new attempt storage and
inspection indexes in the same migration transaction.

Historical attempt details cannot be reconstructed from the aggregate counter
or last error. Preserve the legacy count as an explicitly identified baseline,
not as fabricated attempt rows; new attempt numbers start after that baseline.
Inspection must make missing pre-migration detail clear. A pre-migration running
job may have no corresponding attempt row; recovery must handle it without
inventing one, preserving its legacy aggregate data and observing its existing
lease. Define a neutral migration-time value for new scheduling timestamps and
label unavailable original creation times as unknown rather than inventing
them.

The new worker and migration must define a coordinated stop/migrate/restart
procedure: old workers cannot write compatible attempt records or honor the new
settlement rules. Reject unsupported schema versions at startup and do not
claim mixed-version worker compatibility until tested. Migration, reads, and
claims must preserve unrelated application tables and not apply DDL implicitly
at normal startup. PostgreSQL needs its own equivalent migration and real-engine
concurrency tests before it is supported.

## Implementation slices and acceptance tests

1. **Origin and inspection:** add verified origin constraints and indexed reads;
   migrate populated version 3 databases. Test multiple jobs on one transition,
   multiple versions, `stay`, missing/duplicate historical links, and rollback.
2. **Attempt records:** atomically start and settle attempts, preserving the
   legacy baseline. Test success, repeated failure, incompatible contracts,
   exceptions during persistence, and no partial job/attempt updates.
3. **Recovery and fencing:** implement claim recovery and stale settlement
   reporting. Test competing real SQLite processes, crash before start, crash
   after start, expiry with a still-running handler, and crash after an external
   effect. A repeated external effect must remain visible as a possibility.
4. **Worker policy:** separately implement and test retry timing, limits, lease
   renewal, process lifecycle, and audited intervention before calling the
   worker production-ready.

Each slice must preserve command idempotency and optimistic concurrency, have
focused unit and real-backend integration tests, document actual boundaries,
and pass the repository quality gates. Ordering is a proposal; schema and
runtime changes may need to ship atomically to maintain compatibility.
