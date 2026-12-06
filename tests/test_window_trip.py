"""Rolling window: thresholds, the 60 s boundary and the failure-rate gate."""
from __future__ import annotations

from gw_circuit import CircuitBreaker, InMemoryEventBus

P, M = 'acme', 'chat-pro'


def test_open_after_five_consecutive_failures_then_sixth_blocked(run_call, breaker, clock):
    record = None
    for _ in range(5):
        decision, record = run_call(P, M, ok=False, now=clock.now)
        assert decision.allowed is True
    assert record is not None and record.state == 'open'

    snapshot = breaker.snapshot(P, M, now_ms=clock.now)
    assert snapshot['state'] == 'open'
    assert snapshot['generation'] == 1
    assert snapshot['opened_at'] == clock.now
    assert snapshot['open_duration_ms'] == 30_000
    assert snapshot['consecutive_open_failures'] == 0

    blocked = breaker.acquire(P, M, now_ms=clock.now)
    assert blocked.allowed is False
    assert blocked.reason == 'open'
    assert blocked.retry_after_ms == 30_000
    assert blocked.ticket == ''

    blocked_later = breaker.acquire(P, M, now_ms=clock.now + 10_000)
    assert blocked_later.retry_after_ms == 20_000


def test_exactly_five_failures_of_ten_requests_trip(run_call, breaker, clock):
    for _ in range(5):
        run_call(P, M, ok=True, now=clock.now)
    record = None
    for _ in range(4):
        _, record = run_call(P, M, ok=False, now=clock.now)
        assert record.state == 'closed', 'rate is below 50% before the fifth failure'
    _, record = run_call(P, M, ok=False, now=clock.now)
    assert record.state == 'open'
    assert record.detail['fail_count'] == 5
    assert record.detail['total_count'] == 10


def test_failure_rate_49_percent_does_not_trip(run_call, breaker, clock):
    for _ in range(51):
        run_call(P, M, ok=True, now=clock.now)
    record = None
    for _ in range(49):
        _, record = run_call(P, M, ok=False, now=clock.now)
        assert record.state == 'closed'
    snapshot = breaker.snapshot(P, M, now_ms=clock.now)
    assert snapshot['state'] == 'closed'
    assert snapshot['fail_count'] == 49
    assert snapshot['total_count'] == 100
    assert snapshot['failure_rate'] < 0.5


def test_below_min_failure_count_does_not_trip(run_call, breaker, clock):
    for _ in range(16):
        run_call(P, M, ok=True, now=clock.now)
    for _ in range(4):
        _, record = run_call(P, M, ok=False, now=clock.now)
    assert record.state == 'closed'
    assert breaker.snapshot(P, M, now_ms=clock.now)['fail_count'] == 4


def test_sixty_second_window_boundary_is_exclusive_on_the_left_edge(breaker, run_call, clock):
    decision, _ = run_call(P, M, ok=False, now=clock.now)
    assert decision.allowed
    t0 = clock.now

    assert breaker.snapshot(P, M, now_ms=t0 + 59_999)['fail_count'] == 1
    assert breaker.snapshot(P, M, now_ms=t0 + 59_999)['total_count'] == 1
    assert breaker.snapshot(P, M, now_ms=t0 + 60_000)['fail_count'] == 0
    assert breaker.snapshot(P, M, now_ms=t0 + 60_000)['total_count'] == 0
    assert breaker.snapshot(P, M, now_ms=t0 + 60_001)['fail_count'] == 0


def test_expired_window_entries_cannot_fake_a_trip(run_call, breaker, clock):
    for _ in range(10):
        run_call(P, M, ok=True, now=clock.now)
    for _ in range(4):
        run_call(P, M, ok=False, now=clock.now)
    assert breaker.snapshot(P, M, now_ms=clock.now)['state'] == 'closed'

    later = clock.now + 61_000
    record = None
    for _ in range(5):
        _, record = run_call(P, M, ok=False, now=later)
    assert record.state == 'open', 'old 4 failures must not survive the window'
    assert record.detail['fail_count'] == 5
    assert record.detail['total_count'] == 5


def test_stale_ticket_after_transition_is_ignored(breaker, run_call, clock):
    stale = breaker.acquire(P, M, now_ms=clock.now)
    assert stale.allowed
    for _ in range(5):
        run_call(P, M, ok=False, now=clock.now)
    assert breaker.snapshot(P, M, now_ms=clock.now)['state'] == 'open'

    record = breaker.record_failure(P, M, stale.ticket, now_ms=clock.now)
    assert record.result == 'stale'
    assert record.state == 'open'


def test_events_are_published_to_the_bus_and_the_shared_log(redis_client, cfg, clock):
    bus = InMemoryEventBus()
    breaker = CircuitBreaker(redis_client, cfg, event_bus=bus)
    for _ in range(5):
        decision = breaker.acquire(P, M, now_ms=clock.now)
        breaker.record_failure(P, M, decision.ticket, now_ms=clock.now)
    assert bus.topics() == ['gw.circuit.opened']
    payload = bus.events('gw.circuit.opened')[0].payload
    assert payload['provider'] == P and payload['model'] == M
    assert payload['from_state'] == 'closed' and payload['to_state'] == 'open'
    assert payload['open_duration_ms'] == 30_000

    logged = breaker.events(limit=10)
    assert logged[-1]['event'] == 'gw.circuit.opened'
    assert logged[-1]['key'] == f'{cfg.key_prefix}{P}:{M}'
