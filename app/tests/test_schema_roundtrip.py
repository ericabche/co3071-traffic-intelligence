"""The event contract survives the Kafka wire format unchanged."""

from events.schema import TrafficEvent


def test_to_json_from_json_round_trip():
    event = TrafficEvent.new(
        camera_id="cam-007",
        sequence=42,
        event_type="accident",
        severity="critical",
        confidence=0.91,
        location={"lat": 10.77, "lon": 106.70},
    )

    restored = TrafficEvent.from_json(event.to_json())

    assert restored == event
    assert restored.key() == b"cam-007"
