"""Half-open behaviour: probe admission, recovery, doubling and the cap."""
from __future__ import annotations

import threading
from dataclasses import replace

from gw_circuit import CircuitBreaker

P, M = 'acme', 'chat-pro'


def trip(breaker, clock, provider: str = P, model: str = M) -> None:
    for _ in range(5):
        decision = breaker.acquire(provider, model, now_ms=clock.now)
        assert decision.allowed
        breaker.record_failure(provider, model, decision.ticket, now_ms=clock.now)
    assert breaker.snapshot(provider, model, now_ms=clock.now)['state'] == 'open'


def test_probe_admission_opens_at_exactly_thirty_seconds(breaker, clock):
    trip(breaker, clock)
    t0 = clock.now

    early = breaker.acquire(P, M, now_ms=t0 + 29_999)
    assert early.allowed is False and early.reason == 'open'
    assert early.retry_after_ms == 1

    first = breaker.acquire(P, M, now_ms=t0 + 30_000)
    assert first.allowed is True
    assert first.state == 'half_open'
    assert first.reason == 'half_open_probe'
    assert first.generation == 2
    assert first.event == 'gw.circuit.half_open'

    second = breaker.acquire(P, M, now_ms=t0 + 30_000)
    assert second.allowed is True and second.ticket != first.ticket

    third = breaker.acquire(P, M, now_ms=t0 + 30_000)
    assert third.allowed is False
    assert third.reason == 'half_open_probe_limit'
    snapshot = breaker.snapshot(P, M, now_ms=t0 + 30_000)
    assert snapshot['half_open_admitted'] == 2


def test_two_probe_successes_close_and_reset_the_duration(breaker, clock):
    trip(breaker, clock)
    start = clock.now + 30_000
    first = breaker.acquire(P, M, now_ms=start)
    second = breaker.acquire(P, M, now_ms=start)
    assert breaker.record_success(P, M, first.ticket, now_ms=start).result == 'recorded'
    closed = breaker.record_success(P, M, second.ticket, now_ms=start)
    assert closed.result == 'closed'
    assert closed.event == 'gw.circuit.closed'

    snapshot = breaker.snapshot(P, M, now_ms=start)
    assert snapshot['state'] == 'closed'
    assert snapshot['open_duration_ms'] == 30_000
    assert snapshot['consecutive_open_failures'] == 0
    assert snapshot['fail_count'] == 0 and snapshot['total_count'] == 0
    assert snapshot['generation'] == 3


def test_probe_failure_reopens_with_doubled_duration_until_the_cap(breaker, clock):
    trip(breaker, clock)
    expected = [60_000, 120_000, 240_000, 300_000, 300_000]
    durations = []
    now = clock.now
    for _ in expected:
        current = breaker.snapshot(P, M, now_ms=now)
        now = current['opened_at'] + current['open_duration_ms']
        probe = breaker.acquire(P, M, now_ms=now)
        assert probe.allowed is True and probe.state == 'half_open'
        reopened = breaker.record_failure(P, M, probe.ticket, now_ms=now)
        assert reopened.result == 'opened'
        snapshot = breaker.snapshot(P, M, now_ms=now)
        assert snapshot['state'] == 'open'
        durations.append(snapshot['open_duration_ms'])
    assert durations == expected

    final = breaker.snapshot(P, M, now_ms=now)
    assert final['consecutive_open_failures'] == 5
    assert final['opened_at'] == now


def test_success_then_failure_still_reopens(breaker, clock):
    trip(breaker, clock)
    start = clock.now + 30_000
    first = breaker.acquire(P, M, now_ms=start)
    second = breaker.acquire(P, M, now_ms=start)
    breaker.record_success(P, M, first.ticket, now_ms=start)
    reopened = breaker.record_failure(P, M, second.ticket, now_ms=start)
    assert reopened.result == 'opened'
    snapshot = breaker.snapshot(P, M, now_ms=start)
    assert snapshot['state'] == 'open'
    assert snapshot['open_duration_ms'] == 60_000


def test_duplicate_probe_success_is_not_counted_twice(breaker, clock):
    trip(breaker, clock)
    start = clock.now + 30_000
    first = breaker.acquire(P, M, now_ms=start)
    second = breaker.acquire(P, M, now_ms=start)
    assert breaker.record_success(P, M, first.ticket, now_ms=start).result == 'recorded'
    duplicate = breaker.record_success(P, M, first.ticket, now_ms=start)
    assert duplicate.result == 'duplicate'
    snapshot = breaker.snapshot(P, M, now_ms=start)
    assert snapshot['state'] == 'half_open'
    assert snapshot['half_open_success'] == 1
    assert breaker.record_success(P, M, second.ticket, now_ms=start).result == 'closed'


def test_unanswered_probe_times_out_and_reopens(redis_client, cfg):
    short_probe_cfg = replace(cfg, probe_timeout_ms=5_000)
    breaker = CircuitBreaker(redis_client, short_probe_cfg)
    clock_now = 1_700_000_000_000
    for _ in range(5):
        decision = breaker.acquire(P, M, now_ms=clock_now)
        breaker.record_failure(P, M, decision.ticket, now_ms=clock_now)
    start = clock_now + 30_000
    probe = breaker.acquire(P, M, now_ms=start)
    assert probe.allowed and probe.state == 'half_open'
    # the probe is never reported: the next caller reclaims the circuit
    expired = breaker.acquire(P, M, now_ms=start + 5_000)
    assert expired.allowed is False
    assert expired.reason == 'probe_timeout'
    assert expired.event == 'gw.circuit.opened'
    snapshot = breaker.snapshot(P, M, now_ms=start + 5_000)
    assert snapshot['state'] == 'open'
    assert snapshot['open_duration_ms'] == 60_000


def test_after_recovery_the_next_trip_uses_the_base_duration(breaker, clock):
    trip(breaker, clock)
    start = clock.now + 30_000
    first = breaker.acquire(P, M, now_ms=start)
    second = breaker.acquire(P, M, now_ms=start)
    breaker.record_success(P, M, first.ticket, now_ms=start)
    breaker.record_success(P, M, second.ticket, now_ms=start)
    assert breaker.snapshot(P, M, now_ms=start)['state'] == 'closed'

    for _ in range(5):
        decision = breaker.acquire(P, M, now_ms=start)
        breaker.record_failure(P, M, decision.ticket, now_ms=start)
    snapshot = breaker.snapshot(P, M, now_ms=start)
    assert snapshot['open_duration_ms'] == 30_000
    assert snapshot['consecutive_open_failures'] == 0


def test_concurrent_threads_cannot_oversubscribe_probe_slots(breaker, clock):
    trip(breaker, clock)
    start = clock.now + 30_000
    barrier = threading.Barrier(8)
    results: list[bool] = []
    lock = threading.Lock()

    def worker() -> None:
        barrier.wait(timeout=10)
        decision = breaker.acquire(P, M, now_ms=start)
        with lock:
            results.append(decision.allowed)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10)
    assert len(results) == 8
    assert results.count(True) == 2, results
    assert breaker.snapshot(P, M, now_ms=start)['half_open_admitted'] == 2
