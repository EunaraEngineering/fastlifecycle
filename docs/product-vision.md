# Product vision and reference lifecycle

## Purpose and status

FastLifecycle aims to make Python a natural way to build background business
services whose behavior and progress can be understood through their entities.
A service should be able to receive work from several kinds of input and
continue its lifecycle without relying on an external enterprise scheduler to
coordinate its business logic. Applications still need infrastructure such as
a database, running processes, and, when chosen, a message broker.

This document is a product proposal and a reference scenario for future design
and tests. It does not define a supported API or establish guarantees. The
[current implementation and its limitations](../README.md#project-status) and
[implementation roadmap](implementation-roadmap.md) remain authoritative for
what exists and the work planned to support it.

## The product

A developer defines a typed entity, the triggers it accepts, the decisions it
can make, and the work those decisions produce. An operator can find an entity,
understand its current state and history, and see what work is pending or needs
attention. Different inputs can address the same lifecycle without embedding
transport concerns in the entity definition.

The intended experience has five properties:

1. **Entity first:** a lifecycle can revisit states; a job is work associated
   with an entity decision, not the primary business object.
2. **Background by default:** processes can accept and execute work, recover
   after restarts, and make failures visible. Waiting for a result is an
   optional caller behavior and does not keep a database transaction open
   across external calls.
3. **Multiple inputs:** HTTP, a queue, and scheduled inputs are candidates for
   invoking the same trigger. Each integration must define its own acceptance,
   acknowledgment, duplicate, and failure behavior.
4. **Inspectable:** entity state, history, commands, jobs, and attempts are
   queryable in the database; inspection tools build on those records.
5. **Progressive:** SQLite and local development remain simple; production
   storage, workers, integrations, and telemetry are introduced as needed.

A lifecycle is a state machine and may contain cycles. Jobs derived from one
accepted trigger are a separate concern and may eventually have dependencies;
the current experimental runner does not implement a job DAG. FastLifecycle is
not intended to become a generic scheduler, broker, or control plane. Scheduled
inputs should be pursued when an entity lifecycle use case justifies them.

## Reference scenario: order fulfillment

An order service receives a payment decision, arranges shipment, and notifies
the customer. This scenario is illustrative: it does not select a broker,
shipping provider, endpoint framework, public API, or schema.

### Lifecycle and work

| Step | Input and decision | Entity state | Derived work |
| --- | --- | --- | --- |
| 1 | An order already exists and awaits payment. | `awaiting_payment` | None. |
| 2 | A payment-approved event invokes `receive_payment`. | `paid` | Request a shipment. |
| 3 | A shipping provider confirms creation through a later input to `shipment_created`. | `fulfilling` | Notify the customer. |
| 4 | A delivery confirmation invokes `confirm_delivery`. | `delivered` | None. |

A payment-pending input can be accepted without changing state; an accepted
`stay` may still update fields and advances the version. An invalid payment
input or a trigger rejected by its source-state rule does not create a
successful transition. A real service must separately decide how to respond to
business exceptions such as payment rejection, cancellation, or a shipping
provider's permanent refusal; they are not silently treated as successful
fulfillment here.

The shipment job sends a request with a stable provider idempotency key derived
from its persisted identity, if the provider supports such a key. The later
provider confirmation is an independent input: successful submission alone does
not mean the shipment was created. An HTTP endpoint or a queue consumer could
translate a provider event into the same `shipment_created` trigger. A queue
and an endpoint are candidate integrations, not existing framework features.

### Intended records and transaction boundaries

For order `order-123`, a payment event with a stable event ID identifies the
entity and a command idempotency key. The target behavior is:

1. Validate the input and resolve the decision for the current entity version.
2. Commit the new entity snapshot and version, append-only history, accepted
   command/result, and pending shipment job together in the framework database.
3. Only after that commit, let a worker claim and execute the job. Record its
   attempts and outcome, linked to the originating entity and transition.
4. Translate the later shipping confirmation into its own idempotent command;
   commit its decision and notification job in the same way.

If publication to a broker is required, the intended design records publication
intent in the same database transaction and publishes through a transactional
outbox. A broker acknowledgment and a database commit are separate operations;
a redelivery can occur between them. The integration must use a stable command
key and acknowledge only after the documented acceptance boundary succeeds.
A rejected or malformed message needs an explicit retry or dead-letter policy;
that policy is integration-specific and remains to be designed.

These are target behaviors, not production guarantees. Today SQLite commits an
accepted entity decision, history, command result when keyed, and experimental
pending jobs together. Trigger handlers run before that commit, and external
calls made inside them are outside its transaction. The experimental job runner
is not a production worker and does not establish production delivery or
external-effect recovery guarantees. The README documents the implemented
boundaries and tests.

### Failure cases to validate

| Situation | Intended behavior and evidence needed |
| --- | --- |
| Payment message is delivered twice | The same entity-scoped key, trigger, and input return the original accepted result without another transition or job. A key reused with different input or trigger is rejected. Test duplicates both sequentially and concurrently. |
| Two different commands target the same version | At most one conflicting commit wins; the other receives an actionable version conflict. The caller or input integration decides whether and how to reload and retry. Test against each supported real database. |
| Process stops before the database commit | No successful transition or derived job is partially recorded. The sender can retry according to its transport contract. Test rollback and process interruption. |
| Process stops after commit but before queue acknowledgment | Redelivery uses the same command key and returns the original result; it must not create a second job. Test the real integration's acknowledgment boundary. |
| Worker stops before an external call | The claimed job eventually becomes eligible for recovery according to the lease policy. Test process termination and restart. |
| Provider accepts a request but the worker stops before recording success | The job may run again. A provider-supported stable idempotency key can suppress a duplicate effect within that provider's documented scope and retention period; otherwise reconciliation or a business-specific mitigation is necessary. Test with a controllable provider stub and document its limits. |
| Lease expires while a worker is still running | Another worker may execute the job. A stale worker must not overwrite the newer claim's result; lease renewal and claim ownership need integration tests. Neither mechanism alone prevents duplicate external effects. |
| Notification repeatedly fails | Attempts and the last failure are visible, retries follow a bounded policy, and exhausted work requires an explicit operational action. Test retries, exhaustion, and audited intervention. |
| A deployment changes a job definition while work is pending | Compatible old definitions remain available or an explicit migration strategy is used. An incompatible worker must not silently discard work. Test mixed versions and restart. |

The failure table specifies acceptance criteria for future work, not behavior
already provided by the framework. No end-to-end exactly-once effect is assumed.

## Release requirement: graphical dashboard

A graphical dashboard is required for the intended background-service release.
A CLI or read API may be delivered earlier, but neither satisfies this release
requirement by itself. The release version, packaging, deployment model, and
authentication mechanism remain to be decided. The dashboard must provide two
connected views:

- **Entity instance:** find an entity by type and ID and show its current state
  highlighted in the graphical state machine, with its version and observed
  transitions. From the graph, inspect the trigger history and associated jobs,
  attempts, and failures for that entity. Distinguish the current state,
  previously observed paths, and possible paths; a repeated visit to a state
  must remain understandable through the ordered timeline.
- **Entity type:** show the general state machine with identifiable states,
  transitions, their triggers and outcomes, and the relevant input integrations
  that invoke triggers. Identify configured integration types and their links to
  triggers; do not imply that a runtime input has been received merely because
  an integration is configured. Distinguish a transition's derived jobs from
  the incoming integration and from the state machine itself.

A trigger can choose its result in Python code, so the dashboard cannot assume
that introspection discovers every possible path. The release must either use
validated declared metadata sufficient for the general map or visibly mark
unknown paths and incomplete definitions. It must also distinguish declared
possibilities from transitions observed in an entity's history. How to declare
and validate metadata, including integration-to-trigger links, remains a design
and implementation decision.

For `order-123`, an operator should be able to find the order, see its current
state in the graph, select the payment transition, and inspect its shipment job
and attempts. From the type view, the operator should be able to identify the
payment trigger and which configured input invokes it. Empty histories, missing
or incompatible definitions, and unavailable integrations must have explicit
visible states rather than misleading graph edges. Operational actions need
defined authorization and audit semantics; payloads, logs, errors, and views
also need a retention and sensitive-data policy before production use.

## Decisions to validate next

1. Which real service and first queue should anchor the initial integration?
   The order example is a design fixture, not a choice of production use case.
2. Should an input integration synchronously dispatch a trigger or first persist
   an incoming command for asynchronous dispatch? Specify acceptance and
   acknowledgment boundaries for each supported mode.
3. How are stable names, command keys, job versions, payload schemas, and
   idempotency retention managed across deployments?
4. What worker lease, retry, exhaustion, and manual recovery policies can be
   implemented and tested with SQLite locally and PostgreSQL in production?
5. What metadata can describe possible trigger outcomes without constraining
   ordinary Python logic or misrepresenting the resulting map?
6. What information can be retained and displayed safely, and who may inspect
   or retry work?

The next implementation increment should define the job and attempt records
needed for entity inspection and recovery, then validate them with focused
failure and concurrency tests. PostgreSQL, a real input integration, and an
dashboard should follow evidence from the worker and the chosen pilot, and must
be complete before the intended background-service release.
