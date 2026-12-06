"""Fallback routing contract: open circuits hand traffic over instead of calling upstream."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable


@dataclass(frozen=True)
class FallbackResult:
    provider: str
    model: str
    router: str
    content: str
    reason: str

    def as_dict(self) -> dict[str, Any]:
        return {
            'provider': self.provider,
            'model': self.model,
            'router': self.router,
            'content': self.content,
            'reason': self.reason,
        }


@runtime_checkable
class FallbackRouter(Protocol):
    """Contract for the model-gateway failover component (another work package).

    ``reason`` is the circuit reason (``open``, ``half_open_probe_limit``, ...),
    so the router can pick a cheaper or regional backup model.
    """

    def route(
        self,
        *,
        provider: str,
        model: str,
        reason: str,
        request: dict[str, Any] | None = None,
    ) -> FallbackResult:
        ...


class StaticFallbackRouter:
    """Stub router: records every handover and returns a canned completion."""

    def __init__(self, name: str = 'static-backup-model') -> None:
        self.name = name
        self.calls: list[dict[str, Any]] = []

    def route(
        self,
        *,
        provider: str,
        model: str,
        reason: str,
        request: dict[str, Any] | None = None,
    ) -> FallbackResult:
        self.calls.append(
            {
                'provider': provider,
                'model': model,
                'reason': reason,
                'request': dict(request or {}),
            }
        )
        return FallbackResult(
            provider=provider,
            model=model,
            router=self.name,
            content='fallback response served by stub router',
            reason=reason,
        )
