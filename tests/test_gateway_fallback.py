"""Gateway integration: classification, fallback routing, call log and events."""
from __future__ import annotations

from gw_circuit import (
    CircuitBreaker,
    InMemoryCallLog,
    InMemoryEventBus,
    ModelGateway,
    StaticFallbackRouter,
)
from gw_circuit.demo.vendor_stub import ProgrammableVendorClient

P, M = 'acme', 'chat-pro'


def build(redis_client, cfg, clock):
    bus = InMemoryEventBus()
    log = InMemoryCallLog()
    fallback = StaticFallbackRouter()
    breaker = CircuitBreaker(redis_client, cfg, event_bus=bus)
    vendor = ProgrammableVendorClient()
    gateway = ModelGateway(breaker, vendor, fallback, log)
    return gateway, breaker, vendor, fallback, log, bus


def test_open_circuit_skips_the_vendor_and_routes_to_fallback(redis_client, cfg, clock):
    gateway, breaker, vendor, fallback, log, bus = build(redis_client, cfg, clock)
    vendor.program(P, M, ['500'] * 5)
    results = [gateway.call(P, M, {'prompt': f'q{i}'}, now_ms=clock.now) for i in range(5)]
    assert all(result.allowed for result in results)
    assert all(result.outcome == 'failure' for result in results)
    assert results[-1].opened is True
    assert len(vendor.calls) == 5

    blocked = gateway.call(P, M, {'prompt': 'sixth'}, now_ms=clock.now)
    assert blocked.allowed is False
    assert blocked.error_code == 'CIRCUIT_OPEN'
    assert blocked.fallback_used is True
    assert blocked.content == 'fallback response served by stub router'
    assert len(vendor.calls) == 5, 'the vendor must not be called while the circuit is open'
    assert fallback.calls[-1]['reason'] == 'open'

    circuit_open_logs = log.filter(error_code='CIRCUIT_OPEN')
    assert len(circuit_open_logs) == 1
    entry = circuit_open_logs[0]
    assert entry.allowed is False and entry.fallback_used is True
    assert entry.circuit_state == 'open'
    assert entry.error_code == 'CIRCUIT_OPEN'
    assert bus.topics() == ['gw.circuit.opened']


def test_transport_errors_count_as_failures(redis_client, cfg, clock):
    gateway, breaker, vendor, fallback, log, bus = build(redis_client, cfg, clock)
    vendor.program(P, M, ['timeout', 'connection', 'timeout', 'connection', 'timeout'])
    results = [gateway.call(P, M, {'prompt': 'x'}, now_ms=clock.now) for _ in range(5)]
    assert [r.error_code for r in results] == [
        'UPSTREAM_TIMEOUT',
        'UPSTREAM_CONNECTION',
        'UPSTREAM_TIMEOUT',
        'UPSTREAM_CONNECTION',
        'UPSTREAM_TIMEOUT',
    ]
    assert breaker.snapshot(P, M, now_ms=clock.now)['state'] == 'open'


def test_client_errors_and_quota_rejections_never_open_the_circuit(redis_client, cfg, clock):
    gateway, breaker, vendor, fallback, log, bus = build(redis_client, cfg, clock)
    vendor.program(P, M, ['400'] * 5 + ['401'] * 2 + ['403'] * 2 + ['content_block'] * 3 + ['quota'] * 3)
    results = [gateway.call(P, M, {'prompt': 'x'}, now_ms=clock.now) for _ in range(15)]
    assert all(result.allowed for result in results)
    snapshot = breaker.snapshot(P, M, now_ms=clock.now)
    assert snapshot['state'] == 'closed'
    assert snapshot['fail_count'] == 0
    assert snapshot['total_count'] == 15
    assert not bus.events('gw.circuit.opened')


def test_recovery_emits_closed_and_logs_success(redis_client, cfg, clock):
    gateway, breaker, vendor, fallback, log, bus = build(redis_client, cfg, clock)
    vendor.program(P, M, ['500'] * 5)
    for _ in range(5):
        gateway.call(P, M, {'prompt': 'x'}, now_ms=clock.now)
    assert breaker.snapshot(P, M, now_ms=clock.now)['state'] == 'open'

    recovery_at = clock.now + 30_000
    first = gateway.call(P, M, {'prompt': 'probe-1'}, now_ms=recovery_at)
    second = gateway.call(P, M, {'prompt': 'probe-2'}, now_ms=recovery_at)
    assert first.allowed and second.allowed
    assert second.state == 'closed'
    assert bus.topics() == ['gw.circuit.opened', 'gw.circuit.half_open', 'gw.circuit.closed']
    payload = bus.events('gw.circuit.closed')[0].payload
    assert payload['from_state'] == 'half_open' and payload['to_state'] == 'closed'
    assert breaker.snapshot(P, M, now_ms=recovery_at)['open_duration_ms'] == 30_000


def test_redis_event_log_is_written_by_the_transition(redis_client, cfg, clock):
    gateway, breaker, vendor, fallback, log, bus = build(redis_client, cfg, clock)
    vendor.program(P, M, ['500'] * 5)
    for _ in range(5):
        gateway.call(P, M, {'prompt': 'x'}, now_ms=clock.now)
    events = breaker.events(limit=10)
    assert len(events) == 1
    assert events[0]['event'] == 'gw.circuit.opened'
    assert events[0]['key'] == f'{cfg.key_prefix}{P}:{M}'
    assert events[0]['open_duration_ms'] == 30_000


def test_unknown_adaptor_exception_counts_as_failure(redis_client, cfg, clock):
    class BrokenVendor:
        def invoke(self, provider, model, request):
            raise RuntimeError('adapter bug')

    breaker = CircuitBreaker(redis_client, cfg)
    gateway = ModelGateway(breaker, BrokenVendor(), StaticFallbackRouter(), InMemoryCallLog())
    result = gateway.call(P, M, {'prompt': 'x'}, now_ms=clock.now)
    assert result.allowed is True
    assert result.outcome == 'failure'
    assert result.error_code == 'UPSTREAM_UNKNOWN_ERROR'
    assert breaker.snapshot(P, M, now_ms=clock.now)['fail_count'] == 1
