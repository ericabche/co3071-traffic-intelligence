"""Regression tests for the worker validation contract.

The events table has matching CHECK constraints. In particular, event_type
validation was missing before the P3-01/G1 wiring change.
"""

from __future__ import annotations

import pytest

from events.schema import EVENT_TYPES
from worker.processing import ValidationError, validate


@pytest.mark.parametrize("event_type", EVENT_TYPES)
def test_every_schema_event_type_is_accepted(make_event, event_type):
    validate(make_event(event_type=event_type))


def test_unknown_event_type_is_rejected(make_event):
    event = make_event(event_type="teleportation")

    with pytest.raises(ValidationError, match="unknown event_type"):
        validate(event)
