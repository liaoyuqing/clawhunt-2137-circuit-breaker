"""Redis-backed three-state circuit breaker shared by every worker process.

All state lives in one Redis hash, ``gw:cb:{provider}:{model}``, and every
transition runs inside a single Lua script, so two workers can never observe or
produce a half-applied transition. The rolling window uses two sorted sets
(all admitted requests, counted failures) keyed on millisecond timestamps.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import redis

from .config import CircuitConfig
from .events import EventBus

_LUA_DIR = Path(__file__).resolve().parent / 'lua'


@dataclass(frozen=True)
class Decision:
    """Result of :meth:`CircuitBreaker.acquire`."""

    allowed: bool
    state: str
    generation: int
    ticket: str
    retry_after_ms: int
    reason: str
    event: str | None = None

    def __bool__(self) -> bool:
        return self.allowed


@dataclass(frozen=True)
class RecordResult:
    """Result of :meth:`CircuitBreaker.record_success` / ``record_failure``."""

    result: str
    state: str
    generation: int
    fail_count: int | None = None
    total_count: int | None = None
    open_duration_ms: int | None = None
    event: str | None = None
    detail: dict[str, Any] = field(default_factory=dict)


class CircuitBreaker:
    """Pure-Python client around the Lua state machine."""

    def __init__(
        self,
        redis_client: 'redis.Redis',
        config: CircuitConfig | None = None,
        event_bus: EventBus | None = None,
    ) -> None:
        self.redis = redis_client
        self.config = config or CircuitConfig()
        self.event_bus = event_bus
        self._scripts: dict[str, Any] = {}

    # ------------------------------------------------------------------ keys
    def key(self, provider: str, model: str) -> str:
        """Hash key exactly as specified: gw:cb:{provider}:{model}."""
        return f'{self.config.key_prefix}{provider}:{model}'

    def keys(self, provider: str, model: str) -> tuple[str, str, str, str]:
        base = self.key(provider, model)
        return (base, f'{base}:win:req', f'{base}:win:fail', self.config.events_key)

    # ------------------------------------------------------------------ time
    def now_ms(self, explicit: int | None = None) -> int:
        """Millisecond clock. Default: Redis server time, shared by all workers.

        Tests pass ``explicit`` to travel in time without sleeping. Production
        code passes nothing and inherits the single Redis clock, so worker
        processes with skewed local clocks still agree on open/half-open timing.
        """
        if explicit is not None:
            return int(explicit)
        seconds, micros = self.redis.time()
        return int(seconds) * 1000 + int(micros) // 1000

    # --------------------------------------------------------------- scripts
    def _script(self, name: str) -> Any:
        script = self._scripts.get(name)
        if script is None:
            source = (_LUA_DIR / f'{name}.lua').read_text(encoding='utf-8')
            script = self.redis.register_script(source)
            self._scripts[name] = script
        return script

    def _run(self, name: str, provider: str, model: str, args: list[Any]) -> dict[str, Any]:
        keys = self.keys(provider, model)
        raw = self._script(name)(keys=list(keys), args=[str(a) for a in args], client=self.redis)
        data = json.loads(raw)
        self._publish(provider, model, data)
        return data

    def _publish(self, provider: str, model: str, data: dict[str, Any]) -> None:
        topic = data.get('event')
        if not topic or self.event_bus is None:
            return
        payload = {
            'provider': provider,
            'model': model,
            'from_state': data.get('from_state'),
            'to_state': data.get('state'),
            'open_duration_ms': data.get('open_duration_ms'),
            'generation': data.get('generation'),
            'at_ms': self.now_ms(),
        }
        self.event_bus.publish(str(topic), payload)

    # -------------------------------------------------------------------- api
    def acquire(self, provider: str, model: str, now_ms: int | None = None) -> Decision:
        """Ask permission to call (provider, model) and register the request.

        In ``closed`` state this records the request in the rolling-window set.
        In ``half-open`` it consumes one of the ``max_probes`` probe slots via a
        CAS inside Lua, so concurrent workers cannot oversubscribe probes.
        """
        cfg = self.config
        now = self.now_ms(now_ms)
        data = self._run(
            'acquire',
            provider,
            model,
            [
                now,
                cfg.window_ms,
                cfg.base_open_ms,
                cfg.max_open_ms,
                cfg.max_probes,
                cfg.probe_timeout_ms,
                f'{provider}/{model}',
            ],
        )
        return Decision(
            allowed=data['decision'] == 'allow',
            state=data['state'],
            generation=int(data['generation']),
            ticket=str(data.get('ticket') or ''),
            retry_after_ms=int(data.get('retry_after_ms') or 0),
            reason=str(data.get('reason') or ''),
            event=data.get('event'),
        )

    def allow(self, provider: str, model: str, now_ms: int | None = None) -> Decision:
        """Alias of :meth:`acquire`; the returned Decision is truthy when allowed."""
        return self.acquire(provider, model, now_ms=now_ms)

    def record_success(
        self, provider: str, model: str, ticket: str, now_ms: int | None = None
    ) -> RecordResult:
        """Report a call that does NOT count as a failure (success or ignored)."""
        cfg = self.config
        now = self.now_ms(now_ms)
        data = self._run(
            'record_success',
            provider,
            model,
            [now, ticket, cfg.base_open_ms, cfg.max_open_ms, cfg.max_probes, f'{provider}/{model}'],
        )
        return self._record_result(data)

    def record_failure(
        self, provider: str, model: str, ticket: str, now_ms: int | None = None
    ) -> RecordResult:
        """Report a counted failure and let Lua run the transition if thresholds are met."""
        cfg = self.config
        now = self.now_ms(now_ms)
        data = self._run(
            'record_failure',
            provider,
            model,
            [
                now,
                ticket,
                cfg.base_open_ms,
                cfg.max_open_ms,
                cfg.max_probes,
                f'{provider}/{model}',
                cfg.window_ms,
                cfg.min_failures,
                cfg.failure_rate_permille,
            ],
        )
        return self._record_result(data)

    @staticmethod
    def _record_result(data: dict[str, Any]) -> RecordResult:
        return RecordResult(
            result=str(data.get('result')),
            state=str(data.get('state')),
            generation=int(data.get('generation') or 0),
            fail_count=data.get('fail_count'),
            total_count=data.get('total_count'),
            open_duration_ms=data.get('open_duration_ms'),
            event=data.get('event'),
            detail=dict(data),
        )

    def snapshot(self, provider: str, model: str, now_ms: int | None = None) -> dict[str, Any]:
        """Read-only projection of the circuit plus its rolling-window counters."""
        cfg = self.config
        now = self.now_ms(now_ms)
        data = self._run(
            'snapshot',
            provider,
            model,
            [
                now,
                cfg.window_ms,
                cfg.base_open_ms,
                cfg.max_open_ms,
                cfg.max_probes,
                f'{provider}/{model}',
            ],
        )
        data['provider'] = provider
        data['model'] = model
        return data

    def reset(self, provider: str, model: str) -> None:
        """Drop every key of one (provider, model) circuit (tests / operator tooling)."""
        keys = self.keys(provider, model)
        self._script('reset')(keys=list(keys), args=[], client=self.redis)

    def events(self, limit: int = 100) -> list[dict[str, Any]]:
        """Read the shared event log written atomically by the Lua transitions."""
        raw = self.redis.lrange(self.config.events_key, -int(limit), -1)
        result: list[dict[str, Any]] = []
        for item in raw:
            try:
                result.append(json.loads(item))
            except (TypeError, ValueError):
                continue
        return result

    def clear_events(self) -> None:
        self.redis.delete(self.config.events_key)
