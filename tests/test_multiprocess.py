"""Multi-process tests: two or more OS processes share one Redis circuit.

Each worker is a separate ``python`` process with its own interpreter and its
own CircuitBreaker instance; the only thing they share is Redis, so agreement
here cannot come from in-process state.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from gw_circuit import CircuitBreaker, CircuitConfig

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKER = Path(__file__).resolve().parent / 'workers' / 'worker.py'
ENV_THRESHOLDS = (
    'GW_CB_WINDOW_MS',
    'GW_CB_MIN_FAILURES',
    'GW_CB_FAILURE_RATE_PERMILLE',
    'GW_CB_BASE_OPEN_MS',
    'GW_CB_MAX_OPEN_MS',
    'GW_CB_MAX_PROBES',
    'GW_CB_PROBE_TIMEOUT_MS',
)


def worker_env(ns: str, redis_url: str, **overrides: int) -> dict[str, str]:
    env = os.environ.copy()
    env['PYTHONPATH'] = str(REPO_ROOT / 'src')
    env['REDIS_URL'] = redis_url
    env['GW_CB_KEY_PREFIX'] = f'gw:cb:test:{ns}:'
    env['GW_CB_EVENTS_KEY'] = f'gw:cb:test:{ns}:events'
    for name in ENV_THRESHOLDS:
        env.pop(name, None)
    env.update({key: str(value) for key, value in overrides.items()})
    return env


def parse(text: str) -> dict:
    payloads = [json.loads(line) for line in text.splitlines() if line.strip().startswith('{')]
    assert payloads, f'no JSON payload on worker stdout:\n{text}'
    return payloads[-1]


def run_worker(env: dict[str, str], *args: str, timeout: int = 120) -> dict:
    proc = subprocess.run(
        [sys.executable, str(WORKER), *args],
        capture_output=True,
        text=True,
        env=env,
        timeout=timeout,
    )
    assert proc.returncode == 0, (
        f'worker exited {proc.returncode}\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}'
    )
    return parse(proc.stdout)


def spawn(env: dict[str, str], *args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, str(WORKER), *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )


def collect(procs: list[subprocess.Popen]) -> list[dict]:
    results = []
    for proc in procs:
        out, err = proc.communicate(timeout=120)
        assert proc.returncode == 0, f'worker exited {proc.returncode}\nSTDOUT:\n{out}\nSTDERR:\n{err}'
        results.append(parse(out))
    return results


def local_breaker(redis_client, ns: str, **kwargs):
    cfg = CircuitConfig(
        key_prefix=f'gw:cb:test:{ns}:',
        events_key=f'gw:cb:test:{ns}:events',
        **kwargs,
    )
    return CircuitBreaker(redis_client, cfg), cfg


def keyspace(redis_client, ns: str) -> list[str]:
    return sorted(redis_client.scan_iter(match=f'gw:cb:test:{ns}:*', count=500))


@pytest.fixture
def mp_ns(ns, redis_client):
    yield ns
    keys = list(redis_client.scan_iter(match=f'gw:cb:test:{ns}:*', count=500))
    if keys:
        redis_client.delete(*keys)


def test_two_processes_read_the_same_state(mp_ns, redis_client, redis_url):
    env = worker_env(mp_ns, redis_url)
    writer = run_worker(env, '--mode', 'drive-open', '--model', 'shared-1', '--count', '5')
    assert writer['snapshot']['state'] == 'open'
    assert writer['snapshot']['key'] == f'gw:cb:test:{mp_ns}:acme:shared-1'
    assert redis_client.hget(writer['snapshot']['key'], 'state') == 'open'

    reader = run_worker(env, '--mode', 'snapshot', '--model', 'shared-1')
    written, observed = writer['snapshot'], reader['snapshot']
    assert observed['state'] == 'open'
    assert observed['generation'] == written['generation'] == 1
    assert observed['opened_at'] == written['opened_at']
    assert observed['open_duration_ms'] == 30_000
    assert observed['consecutive_open_failures'] == 0

    blocked = run_worker(env, '--mode', 'acquire', '--model', 'shared-1')
    assert blocked['decision']['allowed'] is False
    assert blocked['decision']['reason'] == 'open'
    assert 0 < blocked['decision']['retry_after_ms'] <= 30_000


def test_half_open_admits_exactly_two_probes_across_processes(mp_ns, redis_client, redis_url):
    env = worker_env(mp_ns, redis_url)
    opener = run_worker(
        env, '--mode', 'drive-open', '--model', 'probe-1', '--count', '5', '--now-offset', '-31000'
    )
    assert opener['snapshot']['state'] == 'open'
    assert opener['snapshot']['retry_after_ms'] == 0
    opener_key = f'gw:cb:test:{mp_ns}:acme:probe-1'
    assert redis_client.exists(opener_key) == 1, keyspace(redis_client, mp_ns)

    start_at = int(time.time() * 1000) + 4_000
    procs = [spawn(env, '--mode', 'burst', '--model', 'probe-1', '--start-at', str(start_at)) for _ in range(4)]
    results = collect(procs)
    allowed = [item for item in results if item['decision']['allowed']]
    denied = [item for item in results if not item['decision']['allowed']]
    assert redis_client.exists(opener_key) == 1, keyspace(redis_client, mp_ns)
    assert len(allowed) == 2, (results, keyspace(redis_client, mp_ns))
    assert len(denied) == 2, (results, keyspace(redis_client, mp_ns))
    assert {item['decision']['reason'] for item in denied} == {'half_open_probe_limit'}
    assert all(item['decision']['state'] == 'half_open' for item in allowed)
    tickets = [item['decision']['ticket'] for item in allowed]
    assert len(set(tickets)) == 2

    assert redis_client.exists(opener_key) == 1, ('before probe-success', keyspace(redis_client, mp_ns))
    recovered = run_worker(env, '--mode', 'probe-success', '--model', 'probe-1', '--tickets', ','.join(tickets))
    assert recovered['key'] == opener_key, (recovered['key'], opener_key, recovered['redis_url'])
    assert redis_client.exists(opener_key) == 1, ('after probe-success', keyspace(redis_client, mp_ns))
    assert recovered['snapshot']['state'] == 'closed'
    assert recovered['snapshot']['open_duration_ms'] == 30_000
    assert [item['result'] for item in recovered['results']] == ['recorded', 'closed']

    events = [json.loads(item) for item in redis_client.lrange(f'gw:cb:test:{mp_ns}:events', 0, -1)]
    topics = [event['event'] for event in events]
    assert 'gw.circuit.opened' in topics and 'gw.circuit.closed' in topics


def test_probe_failure_doubles_the_open_window_across_processes(mp_ns, redis_client, redis_url):
    env = worker_env(mp_ns, redis_url)
    model = 'probe-2'
    run_worker(env, '--mode', 'drive-open', '--model', model, '--count', '5', '--now-offset', '-31000')

    def take_two_probes() -> list[str]:
        start_at = int(time.time() * 1000) + 3_000
        procs = [spawn(env, '--mode', 'burst', '--model', model, '--start-at', str(start_at)) for _ in range(2)]
        results = collect(procs)
        tickets = [item['decision']['ticket'] for item in results if item['decision']['allowed']]
        assert len(tickets) == 2, results
        return tickets

    tickets = take_two_probes()
    failed = run_worker(env, '--mode', 'probe-fail', '--model', model, '--tickets', tickets[0])
    assert failed['results'][0]['result'] == 'opened'
    assert failed['snapshot']['state'] == 'open'
    assert failed['snapshot']['open_duration_ms'] == 60_000

    key = f'gw:cb:test:{mp_ns}:acme:{model}'
    seconds, micros = redis_client.time()
    now_ms = int(seconds) * 1000 + int(micros) // 1000
    redis_client.hset(key, 'opened_at', now_ms - 61_000)

    tickets = take_two_probes()
    failed_again = run_worker(env, '--mode', 'probe-fail', '--model', model, '--tickets', tickets[1])
    assert failed_again['snapshot']['open_duration_ms'] == 120_000

    events = [json.loads(item) for item in redis_client.lrange(f'gw:cb:test:{mp_ns}:events', 0, -1)]
    durations = [event['open_duration_ms'] for event in events if event['event'] == 'gw.circuit.opened']
    assert durations[:3] == [30_000, 60_000, 120_000]


def test_concurrent_processes_never_reach_an_illegal_state(mp_ns, redis_client, redis_url):
    fast = {
        'GW_CB_WINDOW_MS': 500,
        'GW_CB_BASE_OPEN_MS': 20,
        'GW_CB_MAX_OPEN_MS': 200,
        'GW_CB_PROBE_TIMEOUT_MS': 30,
    }
    env = worker_env(mp_ns, redis_url, **fast)
    procs = [
        spawn(env, '--mode', 'stress', '--model', 'stress-1', '--iterations', '120', '--seed', str(seed))
        for seed in range(1, 5)
    ]
    results = collect(procs)

    assert results, 'no worker results'
    for item in results:
        assert item['violations'] == [], item['violations']
        assert item['max_half_open_admitted'] <= 2
        assert item['allowed'] + item['denied'] == 120
    assert sum(item['transitions'] for item in results) > 0, [item['key'] for item in results]
    assert {item['key'] for item in results} == {f'gw:cb:test:{mp_ns}:acme:stress-1'}, [item['key'] for item in results]

    breaker, cfg = local_breaker(
        redis_client,
        mp_ns,
        window_ms=500,
        base_open_ms=20,
        max_open_ms=200,
        probe_timeout_ms=30,
    )
    final = breaker.snapshot('acme', 'stress-1')
    assert final['state'] in {'closed', 'open', 'half_open'}
    assert final['half_open_admitted'] <= 2
    if final['state'] == 'closed':
        assert final['opened_at'] == 0
        assert final['open_duration_ms'] == 20
    if final['state'] == 'open':
        assert 20 <= final['open_duration_ms'] <= 200
        assert final['retry_after_ms'] >= 0
    for item in results:
        assert item['snapshot']['generation'] <= final['generation'], (item['key'], item['snapshot'], final)

    raw_events = redis_client.lrange(f'gw:cb:test:{mp_ns}:events', 0, -1)
    assert raw_events, 'transition events must be recorded in Redis'
    allowed_durations = {20, 40, 80, 160, 200}
    for raw in raw_events:
        event = json.loads(raw)
        assert event['event'] in {'gw.circuit.opened', 'gw.circuit.closed', 'gw.circuit.half_open'}
        assert event['to_state'] != event['from_state']
        if event['event'] == 'gw.circuit.opened':
            assert event['open_duration_ms'] in allowed_durations
