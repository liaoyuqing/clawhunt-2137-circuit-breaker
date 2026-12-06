"""Classification table: what counts against the provider and what does not."""
from __future__ import annotations

import pytest

from gw_circuit import CircuitBreaker, InMemoryEventBus, classify_response
from gw_circuit.classify import Outcome


@pytest.mark.parametrize(
    'status,flags,error_kind,expected_outcome,expected_code',
    [
        (200, (), None, Outcome.SUCCESS, None),
        (204, (), None, Outcome.SUCCESS, None),
        (301, (), None, Outcome.SUCCESS, None),
        (400, (), None, Outcome.IGNORED, 'CLIENT_ERROR'),
        (401, (), None, Outcome.IGNORED, 'CLIENT_ERROR'),
        (403, (), None, Outcome.IGNORED, 'CLIENT_ERROR'),
        (404, (), None, Outcome.IGNORED, 'CLIENT_ERROR'),
        (408, (), None, Outcome.FAILURE, 'UPSTREAM_TIMEOUT'),
        (429, (), None, Outcome.FAILURE, 'UPSTREAM_RATE_LIMIT'),
        (429, ('quota_exceeded',), None, Outcome.IGNORED, 'QUOTA_EXCEEDED'),
        (403, ('quota_exceeded',), None, Outcome.IGNORED, 'QUOTA_EXCEEDED'),
        (200, ('content_blocked',), None, Outcome.IGNORED, 'CONTENT_BLOCKED'),
        (400, ('content_filter',), None, Outcome.IGNORED, 'CONTENT_BLOCKED'),
        (500, (), None, Outcome.FAILURE, 'UPSTREAM_5XX'),
        (503, (), None, Outcome.FAILURE, 'UPSTREAM_5XX'),
        (None, (), 'timeout', Outcome.FAILURE, 'UPSTREAM_TIMEOUT'),
        (None, (), 'connection', Outcome.FAILURE, 'UPSTREAM_CONNECTION'),
        (None, (), 'dns', Outcome.FAILURE, 'UPSTREAM_CONNECTION'),
        (None, (), None, Outcome.FAILURE, 'UPSTREAM_UNKNOWN_ERROR'),
    ],
)
def test_classification_table(status, flags, error_kind, expected_outcome, expected_code):
    result = classify_response(status, flags=flags, error_kind=error_kind)
    assert result.outcome is expected_outcome
    assert result.error_code == expected_code
    assert result.counts_as_failure is (expected_outcome is Outcome.FAILURE)


def test_ignored_outcomes_never_reach_the_failure_window(redis_client, cfg):
    breaker = CircuitBreaker(redis_client, cfg, event_bus=InMemoryEventBus())
    provider, model = 'acme', 'ignored-only'
    for status, flags in [(400, ()), (401, ()), (403, ()), (200, ('content_blocked',)), (429, ('quota_exceeded',))]:
        for _ in range(5):
            decision = breaker.acquire(provider, model, now_ms=1_700_000_000_000)
            classification = classify_response(status, flags=flags)
            assert classification.counts_as_failure is False
            breaker.record_success(provider, model, decision.ticket, now_ms=1_700_000_000_000)
    snapshot = breaker.snapshot(provider, model, now_ms=1_700_000_000_000)
    assert snapshot['state'] == 'closed'
    assert snapshot['fail_count'] == 0
    assert snapshot['total_count'] == 25


def test_failure_paths_all_count(redis_client, cfg):
    breaker = CircuitBreaker(redis_client, cfg)
    provider, model = 'acme', 'failure-kinds'
    kinds = [classify_response(500), classify_response(None, error_kind='timeout'),
             classify_response(None, error_kind='connection'), classify_response(503),
             classify_response(408)]
    for item in kinds:
        assert item.counts_as_failure is True
        decision = breaker.acquire(provider, model, now_ms=1_700_000_000_000)
        breaker.record_failure(provider, model, decision.ticket, now_ms=1_700_000_000_000)
    snapshot = breaker.snapshot(provider, model, now_ms=1_700_000_000_000)
    assert snapshot['state'] == 'open'
