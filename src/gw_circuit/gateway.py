"""Model gateway glue: classify outcomes, drive the breaker, route the fallback."""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Protocol, runtime_checkable

from .breaker import CircuitBreaker
from .calllog import CallLogEntry, CallLogSink
from .classify import Classification, Outcome, classify_response
from .fallback import FallbackResult, FallbackRouter


class VendorError(Exception):
    """Base class for stub/adaptor vendor failures."""


class VendorTimeout(VendorError):
    """Raised by a vendor adaptor when the upstream call times out."""


class VendorConnectionError(VendorError):
    """Raised when the upstream cannot be reached (TCP/TLS/DNS)."""


@dataclass(frozen=True)
class VendorResponse:
    status_code: int
    body: str = ''
    flags: frozenset[str] = frozenset()


@runtime_checkable
class VendorClient(Protocol):
    """Contract for a provider adaptor (the real OpenAI-compatible client)."""

    def invoke(self, provider: str, model: str, request: dict[str, Any]) -> VendorResponse:
        ...


@dataclass(frozen=True)
class GatewayResult:
    allowed: bool
    state: str
    state_before: str
    outcome: str
    error_code: str | None
    status_code: int | None
    content: str
    fallback: FallbackResult | None
    fallback_used: bool
    retry_after_ms: int
    circuit_event: str | None
    opened: bool = False
    latency_ms: int = 0
    classification: Classification | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            'allowed': self.allowed,
            'state': self.state,
            'state_before': self.state_before,
            'outcome': self.outcome,
            'error_code': self.error_code,
            'status_code': self.status_code,
            'content': self.content,
            'fallback_used': self.fallback_used,
            'fallback': self.fallback.as_dict() if self.fallback else None,
            'retry_after_ms': self.retry_after_ms,
            'circuit_event': self.circuit_event,
            'opened': self.opened,
            'latency_ms': self.latency_ms,
        }


class ModelGateway:
    """One guarded call: acquire -> vendor -> classify -> record -> log/fallback."""

    def __init__(
        self,
        breaker: CircuitBreaker,
        vendor: VendorClient,
        fallback: FallbackRouter,
        call_log: CallLogSink | None = None,
    ) -> None:
        self.breaker = breaker
        self.vendor = vendor
        self.fallback = fallback
        self.call_log = call_log
        self.vendor_calls = 0

    def call(
        self,
        provider: str,
        model: str,
        request: dict[str, Any] | None = None,
        now_ms: int | None = None,
    ) -> GatewayResult:
        request = dict(request or {})
        at_ms = self.breaker.now_ms(now_ms)
        decision = self.breaker.acquire(provider, model, now_ms=at_ms)

        if not decision.allowed:
            entry = CallLogEntry(
                provider=provider,
                model=model,
                outcome='circuit_open',
                error_code='CIRCUIT_OPEN',
                circuit_state=decision.state,
                allowed=False,
                fallback_used=True,
                retry_after_ms=decision.retry_after_ms,
                at_ms=at_ms,
                latency_ms=0,
            )
            if self.call_log is not None:
                self.call_log.write(entry)
            fallback_result = self.fallback.route(
                provider=provider, model=model, reason=decision.reason, request=request
            )
            return GatewayResult(
                allowed=False,
                state=decision.state,
                state_before=decision.state,
                outcome='circuit_open',
                error_code='CIRCUIT_OPEN',
                status_code=None,
                content=fallback_result.content,
                fallback=fallback_result,
                fallback_used=True,
                retry_after_ms=decision.retry_after_ms,
                circuit_event=decision.event,
                opened=False,
                latency_ms=0,
            )

        started = time.perf_counter()
        status_code: int | None = None
        content = ''
        classification: Classification
        try:
            self.vendor_calls += 1
            response = self.vendor.invoke(provider, model, request)
            status_code = response.status_code
            content = response.body
            classification = classify_response(response.status_code, flags=response.flags)
        except VendorTimeout:
            classification = classify_response(None, error_kind='timeout')
        except (VendorConnectionError, TimeoutError, ConnectionError, OSError):
            classification = classify_response(None, error_kind='connection')
        except VendorError:
            classification = classify_response(None, error_kind='connection')
        except Exception:  # adaptor bug: count as an upstream failure, keep the circuit honest
            classification = Classification(
                outcome=Outcome.FAILURE,
                error_code='UPSTREAM_UNKNOWN_ERROR',
                counts_as_failure=True,
                reason='unexpected adaptor exception',
            )
        latency_ms = int((time.perf_counter() - started) * 1000)

        if classification.counts_as_failure:
            record = self.breaker.record_failure(provider, model, decision.ticket, now_ms=at_ms)
            outcome = 'failure'
        else:
            record = self.breaker.record_success(provider, model, decision.ticket, now_ms=at_ms)
            outcome = classification.outcome.value

        entry = CallLogEntry(
            provider=provider,
            model=model,
            outcome=outcome,
            error_code=classification.error_code,
            circuit_state=record.state,
            allowed=True,
            fallback_used=False,
            retry_after_ms=0,
            at_ms=at_ms,
            latency_ms=latency_ms,
        )
        if self.call_log is not None:
            self.call_log.write(entry)

        return GatewayResult(
            allowed=True,
            state=record.state,
            state_before=decision.state,
            outcome=outcome,
            error_code=classification.error_code,
            status_code=status_code,
            content=content,
            fallback=None,
            fallback_used=False,
            retry_after_ms=0,
            circuit_event=record.event,
            opened=record.event == 'gw.circuit.opened',
            latency_ms=latency_ms,
            classification=classification,
        )
