"""Programmable vendor stub: drives 200 / 500 / timeout paths without a real provider."""
from __future__ import annotations

from collections import deque
from dataclasses import dataclass
from typing import Any, Iterable

from ..gateway import VendorConnectionError, VendorResponse, VendorTimeout

KNOWN_OUTCOMES = (
    'ok',
    '500',
    'timeout',
    'connection',
    '400',
    '401',
    '403',
    '429',
    'content_block',
    'quota',
)


@dataclass(frozen=True)
class VendorCall:
    provider: str
    model: str
    outcome: str


class ProgrammableVendorClient:
    """Queue one outcome per call; falls back to ``ok`` once the queue is empty."""

    def __init__(self, default_outcome: str = 'ok') -> None:
        self.default_outcome = self._normalise(default_outcome)
        self._queues: dict[tuple[str, str], deque[str]] = {}
        self.calls: list[VendorCall] = []

    @staticmethod
    def _normalise(outcome: str) -> str:
        text = str(outcome).strip().lower()
        aliases = {
            'ok': 'ok',
            '200': 'ok',
            'success': 'ok',
            '500': '500',
            'error_500': '500',
            '5xx': '500',
            'timeout': 'timeout',
            'connection': 'connection',
            'connect_error': 'connection',
            '400': '400',
            '401': '401',
            '403': '403',
            '429': '429',
            'content_block': 'content_block',
            'content_blocked': 'content_block',
            'quota': 'quota',
        }
        if text not in aliases:
            raise ValueError(f'unknown stub outcome: {outcome!r}; expected one of {KNOWN_OUTCOMES}')
        return aliases[text]

    def program(self, provider: str, model: str, outcomes: Iterable[str]) -> list[str]:
        queue = self._queues.setdefault((provider, model), deque())
        values = [self._normalise(o) for o in outcomes]
        queue.extend(values)
        return values

    def clear(self, provider: str | None = None, model: str | None = None) -> None:
        if provider is None:
            self._queues.clear()
            return
        for key in list(self._queues):
            if key[0] == provider and (model is None or key[1] == model):
                del self._queues[key]

    def queued(self, provider: str, model: str) -> int:
        return len(self._queues.get((provider, model), ()))

    def invoke(self, provider: str, model: str, request: dict[str, Any]) -> VendorResponse:
        queue = self._queues.get((provider, model))
        if queue:
            outcome = queue.popleft()
        else:
            outcome = self.default_outcome
        self.calls.append(VendorCall(provider=provider, model=model, outcome=outcome))
        prompt = str((request or {}).get('prompt', ''))

        if outcome == 'timeout':
            raise VendorTimeout(f'stub timeout for {provider}/{model}')
        if outcome == 'connection':
            raise VendorConnectionError(f'stub connection error for {provider}/{model}')
        if outcome == '500':
            return VendorResponse(status_code=500, body='stub upstream 500')
        if outcome in ('400', '401', '403', '429'):
            return VendorResponse(status_code=int(outcome), body=f'stub upstream {outcome}')
        if outcome == 'content_block':
            return VendorResponse(status_code=200, body='blocked by stub safety filter', flags=frozenset({'content_blocked'}))
        if outcome == 'quota':
            return VendorResponse(status_code=429, body='stub quota exhausted', flags=frozenset({'quota_exceeded'}))
        return VendorResponse(status_code=200, body=f'stub completion for {provider}/{model}: {prompt[:120]}')
