"""Event bus contract plus an in-memory stub used by tests and the demo."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class CircuitEvent:
    topic: str
    payload: dict[str, Any] = field(default_factory=dict)


@runtime_checkable
class EventBus(Protocol):
    """Contract other work packages implement (Kafka/NATS/Redis Streams adapter)."""

    def publish(self, topic: str, payload: dict[str, Any]) -> None:
        ...

    def events(self, topic: str | None = None) -> list[CircuitEvent]:
        ...


class InMemoryEventBus:
    """Deterministic stub: keeps every published event in order for assertions."""

    def __init__(self) -> None:
        self._events: list[CircuitEvent] = []

    def publish(self, topic: str, payload: dict[str, Any]) -> None:
        self._events.append(CircuitEvent(topic=topic, payload=dict(payload)))

    def events(self, topic: str | None = None) -> list[CircuitEvent]:
        if topic is None:
            return list(self._events)
        return [e for e in self._events if e.topic == topic]

    def topics(self) -> list[str]:
        return [e.topic for e in self._events]

    def clear(self) -> None:
        self._events.clear()


class NullEventBus:
    """No-op bus for production paths that have not wired a broker yet."""

    def publish(self, topic: str, payload: dict[str, Any]) -> None:
        return None

    def events(self, topic: str | None = None) -> list[CircuitEvent]:
        return []
