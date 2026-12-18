"""Shared JSON encoding for persisted lifecycle data."""

from __future__ import annotations

import json
from enum import Enum
from typing import Any


def _json_default(value: object) -> object:
    if isinstance(value, Enum):
        return value.value
    raise TypeError(f"{type(value).__name__} is not JSON serializable")


def encode_json(value: object) -> str:
    """Encode lifecycle values using the same rules as persisted snapshots."""
    try:
        return json.dumps(
            value, default=_json_default, sort_keys=True, separators=(",", ":")
        )
    except (TypeError, ValueError) as error:
        raise TypeError(
            "FastLifecycle can persist only JSON-compatible entity fields, inputs, "
            f"results, and job payloads: {error}"
        ) from error


def decode_json(value: str) -> Any:
    """Decode a persisted JSON value."""
    return json.loads(value)
