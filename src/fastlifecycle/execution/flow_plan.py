"""Declaration and persisted terminal value for a flow's process."""

from dataclasses import dataclass

from fastlifecycle.domain.entity import FlowDecision, State
from fastlifecycle.domain.errors import InvalidFlowDecisionError

from .process import Executable


@dataclass(frozen=True, slots=True)
class FlowPlan:
    """Return from a queued flow to declare its jobs and initial JSON input."""

    executable: Executable
    input: object


def pack_decision(value: object) -> dict[str, object]:
    if not isinstance(value, FlowDecision) or value.jobs:
        raise InvalidFlowDecisionError(
            "The final DAG job must return stay(...) or transition_to(...) "
            "without derived jobs."
        )
    if not isinstance(value.outcome, str) or not value.outcome:
        raise InvalidFlowDecisionError("A DAG decision needs a non-empty outcome.")
    state = value.target_state
    if state is not None and not isinstance(state, State):
        raise InvalidFlowDecisionError("A DAG target must be an entity State member.")
    return {
        "outcome": value.outcome,
        "target_state": None if state is None else state.value,
        "state_type": None if state is None else _state_name(type(state)),
        "result": value.result,
        "changes": value.changes,
    }


def _state_name(state_type: type[State]) -> str:
    return f"{state_type.__module__}.{state_type.__qualname__}"


def unpack_decision(value: object, state_type: type[State]) -> FlowDecision:
    if not isinstance(value, dict) or set(value) != {
        "outcome",
        "target_state",
        "state_type",
        "result",
        "changes",
    }:
        raise InvalidFlowDecisionError("Invalid persisted DAG decision.")
    changes = value["changes"]
    if not isinstance(changes, dict):
        raise InvalidFlowDecisionError("DAG field changes must be an object.")
    target = value["target_state"]
    if target is not None and value["state_type"] != _state_name(state_type):
        raise InvalidFlowDecisionError(f"DAG target must be a {state_type.__name__}.")
    try:
        state = None if target is None else state_type(target)
    except ValueError as error:
        raise InvalidFlowDecisionError(
            f"DAG target {target!r} does not match {state_type.__name__}."
        ) from error
    return FlowDecision(value["outcome"], value["result"], state, changes=changes)
