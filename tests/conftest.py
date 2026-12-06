"""Shared fixtures: a private Redis instance, namespaced keys, a fake clock.

The suite never trusts the shared Redis on port 6379: another job on the same
box may ``FLUSHDB`` it at any moment (this really happened while developing the
order), which would make a state-machine test fail for reasons that have nothing
to do with the breaker. When a ``redis-server`` binary is available the suite
starts a throw-away instance on a free port for the whole session; set
``TEST_REDIS_URL`` to point the suite at an existing server instead.
"""
from __future__ import annotations

import os
import shutil
import socket
import subprocess
import tempfile
import time
import uuid
from dataclasses import dataclass

import pytest
import redis

from gw_circuit import CircuitBreaker, CircuitConfig

REDIS_URL = os.environ.get('TEST_REDIS_URL', '').strip()
REDIS_CANDIDATES = (
    'redis-server',
    r'C:\Program Files\Redis\redis-server.exe',
    r'C:\Program Files (x86)\Redis\redis-server.exe',
    '/usr/bin/redis-server',
    '/usr/local/bin/redis-server',
)


def _redis_server_binary() -> str | None:
    for candidate in REDIS_CANDIDATES:
        found = shutil.which(candidate)
        if found:
            return found
        if os.path.isfile(candidate):
            return candidate
    return None


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(('127.0.0.1', 0))
        return int(sock.getsockname()[1])


@dataclass
class PrivateRedis:
    url: str
    port: int
    workdir: str
    proc: subprocess.Popen

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:  # pragma: no cover - defensive
                pass
        shutil.rmtree(self.workdir, ignore_errors=True)


def _start_private_redis() -> PrivateRedis | None:
    binary = _redis_server_binary()
    if binary is None:
        return None
    port = _free_port()
    workdir = tempfile.mkdtemp(prefix='gw-cb-redis-')
    config_path = os.path.join(workdir, 'redis.conf')
    with open(config_path, 'w', encoding='ascii') as handle:
        handle.write(
            f'bind 127.0.0.1\nport {port}\ndaemonize no\nsave ""\n'
            f'appendonly no\nmaxmemory 0\ndir {workdir}\nlogfile ""\n'
        )
    proc = subprocess.Popen(
        [binary, config_path],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        cwd=workdir,
    )
    deadline = time.time() + 20.0
    while time.time() < deadline:
        if proc.poll() is not None:
            shutil.rmtree(workdir, ignore_errors=True)
            return None
        try:
            probe = redis.Redis(host='127.0.0.1', port=port, socket_timeout=0.5, protocol=2)
            if probe.ping():
                probe.close()
                return PrivateRedis(f'redis://127.0.0.1:{port}/0', port, workdir, proc)
        except Exception:
            time.sleep(0.1)
    proc.kill()
    shutil.rmtree(workdir, ignore_errors=True)
    return None


@pytest.fixture(scope='session')
def redis_url():
    """URL of an isolated Redis: TEST_REDIS_URL, else a private server, else 6379."""
    if REDIS_URL:
        yield REDIS_URL
        return
    private = _start_private_redis()
    if private is not None:
        try:
            yield private.url
        finally:
            private.stop()
        return
    yield 'redis://127.0.0.1:6379/0'


class FakeClock:
    """Deterministic millisecond clock: pass ``clock.now`` as ``now_ms``."""

    def __init__(self, start: int = 1_700_000_000_000) -> None:
        self.now = start

    def advance(self, ms: int) -> int:
        self.now += int(ms)
        return self.now


@pytest.fixture(scope='session')
def redis_client(redis_url):
    client = redis.Redis.from_url(redis_url, decode_responses=True, socket_timeout=5, protocol=2)
    try:
        client.ping()
    except Exception as exc:  # pragma: no cover - environment guard
        pytest.skip(f'Redis is not reachable at {redis_url}: {exc}')
    yield client
    client.close()


@pytest.fixture
def ns() -> str:
    return 'run' + uuid.uuid4().hex[:10]


@pytest.fixture
def cfg(ns: str) -> CircuitConfig:
    return CircuitConfig(
        key_prefix=f'gw:cb:test:{ns}:',
        events_key=f'gw:cb:test:{ns}:events',
    )


def drop_keys(client: 'redis.Redis', pattern: str) -> None:
    keys = list(client.scan_iter(match=pattern, count=500))
    if keys:
        client.delete(*keys)


@pytest.fixture
def breaker(redis_client, cfg, ns):
    instance = CircuitBreaker(redis_client, cfg)
    yield instance
    drop_keys(redis_client, f'gw:cb:test:{ns}:*')


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def run_call(breaker, clock):
    """Acquire + report one call against the breaker with an explicit timestamp."""

    def _run(provider: str, model: str, *, ok: bool = True, now: int | None = None):
        at = clock.now if now is None else now
        decision = breaker.acquire(provider, model, now_ms=at)
        if not decision.allowed:
            return decision, None
        if ok:
            record = breaker.record_success(provider, model, decision.ticket, now_ms=at)
        else:
            record = breaker.record_failure(provider, model, decision.ticket, now_ms=at)
        return decision, record

    return _run
