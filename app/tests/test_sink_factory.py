"""build_sink() selection tests; memory mode must never hide a broken database."""

from __future__ import annotations

import pytest

import config
import worker.sink as sink_module
from worker.sink import InMemorySink, PostgresSink, build_sink


def test_unset_database_url_selects_memory(monkeypatch):
    monkeypatch.delattr(config, "DATABASE_URL", raising=False)

    sink = build_sink()

    assert isinstance(sink, InMemorySink)


@pytest.mark.parametrize("value", ["", "   ", "\n\t "])
def test_blank_database_url_selects_memory(monkeypatch, value):
    monkeypatch.setattr(config, "DATABASE_URL", value, raising=False)

    sink = build_sink()

    assert isinstance(sink, InMemorySink)


def test_configured_database_url_selects_postgres(monkeypatch):
    captured = {}

    class DummyPostgresSink:
        def __init__(self, dsn):
            captured["dsn"] = dsn

    monkeypatch.setattr(sink_module, "PostgresSink", DummyPostgresSink)
    monkeypatch.setattr(
        config,
        "DATABASE_URL",
        "  postgresql://example/traffic  ",
        raising=False,
    )

    sink = build_sink()

    assert isinstance(sink, DummyPostgresSink)
    assert captured["dsn"] == "postgresql://example/traffic"


def test_unreachable_configured_database_fails_instead_of_using_memory(monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    monkeypatch.setattr(
        config,
        "DATABASE_URL",
        "postgresql://traffic:secret@127.0.0.1:1/traffic?connect_timeout=1",
        raising=False,
    )

    with pytest.raises(psycopg.OperationalError):
        build_sink()


@pytest.mark.integration
def test_factory_uses_a_real_test_database(db, test_database_url, monkeypatch, make_event):
    monkeypatch.setattr(config, "DATABASE_URL", test_database_url, raising=False)

    sink = build_sink()
    try:
        assert isinstance(sink, PostgresSink)
        event = make_event()
        assert sink.write(event) is True

        with db.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM events WHERE event_id = %s::uuid",
                (event.event_id,),
            )
            assert cur.fetchone()[0] == 1
    finally:
        sink.close()
