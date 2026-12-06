"""FastAPI demo for the circuit breaker: guarded calls plus snapshot inspection."""
from __future__ import annotations

import os
from typing import Any

import redis
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from ..breaker import CircuitBreaker
from ..calllog import InMemoryCallLog
from ..config import CircuitConfig
from ..events import InMemoryEventBus
from ..fallback import StaticFallbackRouter
from ..gateway import ModelGateway
from .vendor_stub import KNOWN_OUTCOMES, ProgrammableVendorClient


class CallRequest(BaseModel):
    prompt: str = Field(default='ping', max_length=4000)
    simulate: str | None = Field(default=None, description='one-shot stub outcome override')


class ProgramRequest(BaseModel):
    outcomes: list[str] = Field(default_factory=list)


def build_redis() -> 'redis.Redis':
    """Redis connection from REDIS_URL (never hard-coded credentials)."""
    url = os.environ.get('REDIS_URL', 'redis://127.0.0.1:6379/0')
    # RESP2 keeps the client compatible with Redis 3.x servers (no HELLO/H2).
    return redis.Redis.from_url(url, decode_responses=True, protocol=2)


def create_app(
    redis_client: 'redis.Redis | None' = None,
    config: CircuitConfig | None = None,
) -> FastAPI:
    """Application factory so tests can inject a namespaced Redis client."""
    app = FastAPI(
        title='Model Gateway Circuit Breaker Demo',
        version='1.0.0',
        description='Three-state breaker shared across workers through Redis + Lua.',
    )
    client = redis_client if redis_client is not None else build_redis()
    cfg = config or CircuitConfig.from_env()
    bus = InMemoryEventBus()
    call_log = InMemoryCallLog()
    fallback = StaticFallbackRouter()
    breaker = CircuitBreaker(client, cfg, event_bus=bus)
    vendor = ProgrammableVendorClient()
    gateway = ModelGateway(breaker, vendor, fallback, call_log)

    app.state.redis = client
    app.state.config = cfg
    app.state.breaker = breaker
    app.state.gateway = gateway
    app.state.vendor = vendor
    app.state.event_bus = bus
    app.state.call_log = call_log
    app.state.fallback = fallback

    @app.get('/healthz')
    def healthz() -> dict[str, Any]:
        return {'status': 'ok', 'redis': client.ping()}

    @app.post('/api/gw/vendor/{provider}/{model}/program')
    def program_vendor(provider: str, model: str, body: ProgramRequest) -> dict[str, Any]:
        try:
            queued = vendor.program(provider, model, body.outcomes)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {'provider': provider, 'model': model, 'queued': queued, 'pending': vendor.queued(provider, model)}

    @app.post('/api/gw/circuits/{provider}/{model}/call')
    def call_model(provider: str, model: str, body: CallRequest) -> dict[str, Any]:
        if body.simulate is not None:
            try:
                vendor.program(provider, model, [body.simulate])
            except ValueError as exc:
                raise HTTPException(status_code=422, detail=str(exc)) from exc
        result = gateway.call(provider, model, {'prompt': body.prompt})
        snapshot = breaker.snapshot(provider, model)
        return {
            'provider': provider,
            'model': model,
            'result': result.as_dict(),
            'circuit': snapshot,
            'vendor_calls': len(vendor.calls),
        }

    @app.get('/api/gw/circuits/{provider}/{model}')
    def get_circuit(provider: str, model: str) -> dict[str, Any]:
        snapshot = breaker.snapshot(provider, model)
        snapshot['vendor_calls'] = len([c for c in vendor.calls if c.provider == provider and c.model == model])
        snapshot['call_log'] = [e.as_dict() for e in call_log.entries if e.provider == provider and e.model == model][-10:]
        snapshot['event_bus'] = [
            {'topic': e.topic, **e.payload}
            for e in bus.events()
            if e.payload.get('provider') == provider and e.payload.get('model') == model
        ]
        return snapshot

    @app.post('/api/gw/circuits/{provider}/{model}/reset')
    def reset_circuit(provider: str, model: str) -> dict[str, Any]:
        breaker.reset(provider, model)
        return {'provider': provider, 'model': model, 'reset': True, 'circuit': breaker.snapshot(provider, model)}

    @app.get('/api/gw/events')
    def events(limit: int = 50) -> dict[str, Any]:
        limit = max(1, min(int(limit), 500))
        return {'events': breaker.events(limit=limit)}

    @app.get('/api/gw/stub/outcomes')
    def stub_outcomes() -> dict[str, Any]:
        return {'outcomes': list(KNOWN_OUTCOMES)}

    return app


app = create_app()


if __name__ == '__main__':  # pragma: no cover
    import uvicorn

    uvicorn.run(
        'gw_circuit.demo.app:app',
        host=os.environ.get('DEMO_HOST', '127.0.0.1'),
        port=int(os.environ.get('DEMO_PORT', '8099')),
    )
