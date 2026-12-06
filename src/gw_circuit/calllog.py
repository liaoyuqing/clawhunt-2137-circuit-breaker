"""Call log contract plus an in-memory stub."""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class CallLogEntry:
    provider: str
    model: str
    outcome: str
    error_code: str | None
    circuit_state: str
    allowed: bool
    fallback_used: bool
    retry_after_ms: int
    at_ms: int
    latency_ms: int = 0

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


@runtime_checkable
class CallLogSink(Protocol):
    """Contract for the gateway call log (SQLAlchemy table / log pipeline adapter)."""

    def write(self, entry: CallLogEntry) -> None:
        ...


class InMemoryCallLog:
    def __init__(self) -> None:
        self.entries: list[CallLogEntry] = []

    def write(self, entry: CallLogEntry) -> None:
        self.entries.append(entry)

    def filter(
        self,
        *,
        error_code: str | None = None,
        outcome: str | None = None,
    ) -> list[CallLogEntry]:
        result = list(self.entries)
        if error_code is not None:
            result = [e for e in result if e.error_code == error_code]
        if outcome is not None:
            result = [e for e in result if e.outcome == outcome]
        return result

    def clear(self) -> None:
        self.entries.clear()
