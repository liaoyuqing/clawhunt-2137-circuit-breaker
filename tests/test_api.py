"""HTTP demo: guarded call endpoint plus snapshot inspection."""
from __future__ import annotations

from fastapi.testclient import TestClient

from gw_circuit.demo.app import create_app

P, M = 'acme', 'api-model'


def build(redis_client, cfg) -> TestClient:
    return TestClient(create_app(redis_client=redis_client, config=cfg))


def server_now_ms(redis_client) -> int:
    seconds, micros = redis_client.time()
    return int(seconds) * 1000 + int(micros) // 1000


def test_five_failures_open_the_circuit_and_the_sixth_uses_the_fallback(redis_client, cfg):
    client = build(redis_client, cfg)
    assert client.post(f'/api/gw/vendor/{P}/{M}/program', json={'outcomes': ['500'] * 5}).status_code == 200

    last = None
    for index in range(5):
        body = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'prompt': f'q{index}'}).json()
        assert body['result']['allowed'] is True
        assert body['result']['outcome'] == 'failure'
        last = body
    assert last['circuit']['state'] == 'open'
    assert last['result']['opened'] is True

    blocked = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'prompt': 'sixth'}).json()
    assert blocked['result']['allowed'] is False
    assert blocked['result']['error_code'] == 'CIRCUIT_OPEN'
    assert blocked['result']['fallback_used'] is True
    assert blocked['vendor_calls'] == 5

    snapshot = client.get(f'/api/gw/circuits/{P}/{M}').json()
    assert snapshot['state'] == 'open'
    assert snapshot['open_duration_ms'] == 30_000
    assert snapshot['retry_after_ms'] > 0
    assert snapshot['call_log'][-1]['error_code'] == 'CIRCUIT_OPEN'
    assert any(item['topic'] == 'gw.circuit.opened' for item in snapshot['event_bus'])


def test_timeout_simulation_counts_and_content_block_does_not(redis_client, cfg):
    client = build(redis_client, cfg)
    for _ in range(5):
        body = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': 'timeout'}).json()
    assert body['circuit']['state'] == 'open'
    assert body['result']['error_code'] == 'UPSTREAM_TIMEOUT'

    assert client.post(f'/api/gw/circuits/{P}/{M}/reset').status_code == 200
    for _ in range(5):
        body = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': 'content_block'}).json()
    assert body['circuit']['state'] == 'closed'
    assert body['circuit']['fail_count'] == 0
    assert body['result']['error_code'] == 'CONTENT_BLOCKED'


def test_half_open_recovery_through_http(redis_client, cfg):
    client = build(redis_client, cfg)
    for _ in range(5):
        client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': '500'})
    assert client.get(f'/api/gw/circuits/{P}/{M}').json()['state'] == 'open'

    key = f'{cfg.key_prefix}{P}:{M}'
    redis_client.hset(key, 'opened_at', server_now_ms(redis_client) - 30_000)
    first = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': 'ok'}).json()
    second = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': 'ok'}).json()
    assert first['result']['state'] == 'half_open'
    assert second['circuit']['state'] == 'closed'
    assert second['circuit']['open_duration_ms'] == 30_000


def test_unknown_stub_outcome_is_rejected(redis_client, cfg):
    client = build(redis_client, cfg)
    response = client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': 'explode'})
    assert response.status_code == 422


def test_event_log_endpoint_exposes_shared_events(redis_client, cfg):
    client = build(redis_client, cfg)
    for _ in range(5):
        client.post(f'/api/gw/circuits/{P}/{M}/call', json={'simulate': '500'})
    events = client.get('/api/gw/events').json()['events']
    assert events[-1]['event'] == 'gw.circuit.opened'
    assert events[-1]['model'] == f'{P}/{M}'
