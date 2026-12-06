"""Standalone worker process used by the multi-process tests.

It builds its own CircuitBreaker from the GW_CB_* environment variables, so two
processes can only agree through Redis. Prints one JSON object on stdout.
"""
from __future__ import annotations

import argparse
import json
import os
import time
from typing import Any

import redis

from gw_circuit import CircuitBreaker, CircuitConfig


def decision_dict(decision: Any) -> dict[str, Any]:
    return {
        'allowed': decision.allowed,
        'state': decision.state,
        'generation': decision.generation,
        'ticket': decision.ticket,
        'retry_after_ms': decision.retry_after_ms,
        'reason': decision.reason,
        'event': decision.event,
    }


def check_invariants(snapshot: dict[str, Any], cfg: CircuitConfig) -> list[str]:
    problems: list[str] = []
    state = snapshot.get('state')
    if state not in ('closed', 'open', 'half_open'):
        problems.append(f'illegal state {state!r}')
    if snapshot.get('half_open_admitted', 0) > cfg.max_probes:
        problems.append(f'probe oversubscription {snapshot["half_open_admitted"]}')
    if state == 'closed' and snapshot.get('opened_at') != 0:
        problems.append('closed circuit still carries opened_at')
    if state == 'open':
        duration = snapshot.get('open_duration_ms', 0)
        if not cfg.base_open_ms <= duration <= cfg.max_open_ms:
            problems.append(f'open duration {duration} outside [{cfg.base_open_ms}, {cfg.max_open_ms}]')
        if snapshot.get('retry_after_ms', 0) < 0:
            problems.append('negative retry_after_ms')
    if snapshot.get('generation', 0) < 0:
        problems.append('negative generation')
    return problems


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument('--redis-url', default=os.environ.get('REDIS_URL', 'redis://127.0.0.1:6379/0'))
    parser.add_argument('--mode', required=True)
    parser.add_argument('--provider', default='acme')
    parser.add_argument('--model', default='shared-1')
    parser.add_argument('--count', type=int, default=5)
    parser.add_argument('--now-offset', type=int, default=0)
    parser.add_argument('--tickets', default='')
    parser.add_argument('--start-at', type=int, default=0)
    parser.add_argument('--iterations', type=int, default=100)
    parser.add_argument('--seed', type=int, default=1)
    args = parser.parse_args()

    client = redis.Redis.from_url(args.redis_url, decode_responses=True, socket_timeout=15, protocol=2)
    cfg = CircuitConfig.from_env()
    breaker = CircuitBreaker(client, cfg)
    provider, model = args.provider, args.model

    if args.mode == 'snapshot':
        payload = {'mode': args.mode, 'snapshot': breaker.snapshot(provider, model)}
    elif args.mode == 'acquire':
        payload = {'mode': args.mode, 'decision': decision_dict(breaker.acquire(provider, model))}
    elif args.mode == 'drive-open':
        at = breaker.now_ms() + args.now_offset
        for _ in range(args.count):
            decision = breaker.acquire(provider, model, now_ms=at)
            breaker.record_failure(provider, model, decision.ticket, now_ms=at)
        payload = {'mode': args.mode, 'snapshot': breaker.snapshot(provider, model)}
    elif args.mode == 'burst':
        while time.time() * 1000 < args.start_at:
            time.sleep(0.001)
        at = breaker.now_ms()
        payload = {'mode': args.mode, 'decision': decision_dict(breaker.acquire(provider, model, now_ms=at))}
    elif args.mode == 'probe-success':
        results = []
        for ticket in [t for t in args.tickets.split(',') if t]:
            record = breaker.record_success(provider, model, ticket)
            results.append({'result': record.result, 'state': record.state})
        payload = {'mode': args.mode, 'results': results, 'snapshot': breaker.snapshot(provider, model)}
    elif args.mode == 'probe-fail':
        results = []
        for ticket in [t for t in args.tickets.split(',') if t]:
            record = breaker.record_failure(provider, model, ticket)
            results.append({'result': record.result, 'state': record.state,
                            'open_duration_ms': record.open_duration_ms})
        payload = {'mode': args.mode, 'results': results, 'snapshot': breaker.snapshot(provider, model)}
    elif args.mode == 'stress':
        violations: list[str] = []
        allowed = denied = transitions = 0
        max_admitted = 0
        for index in range(args.iterations):
            decision = breaker.acquire(provider, model)
            if not decision.allowed:
                denied += 1
                continue
            allowed += 1
            if (index + args.seed) % 3 != 0:  # 2 of every 3 calls fail: above the 50% rate gate
                record = breaker.record_failure(provider, model, decision.ticket)
            else:
                record = breaker.record_success(provider, model, decision.ticket)
            if record.event:
                transitions += 1
            if index % 10 == 0:
                snapshot = breaker.snapshot(provider, model)
                max_admitted = max(max_admitted, snapshot.get('half_open_admitted', 0))
                violations.extend(check_invariants(snapshot, cfg))
        snapshot = breaker.snapshot(provider, model)
        violations.extend(check_invariants(snapshot, cfg))
        payload = {
            'mode': args.mode, 'snapshot': snapshot, 'violations': violations,
            'allowed': allowed, 'denied': denied, 'transitions': transitions,
            'max_half_open_admitted': max_admitted,
            'config': {'base_open_ms': cfg.base_open_ms, 'max_open_ms': cfg.max_open_ms,
                       'max_probes': cfg.max_probes, 'window_ms': cfg.window_ms},
        }
    else:
        raise SystemExit(f'unknown mode {args.mode}')

    payload['key'] = breaker.key(provider, model)
    payload['redis_url'] = args.redis_url
    print(json.dumps(payload, sort_keys=True))


if __name__ == '__main__':
    main()
