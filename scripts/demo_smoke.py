"""Smoke test for the running demo service: drives the full open/recover path over HTTP.

Usage:
    python -m uvicorn gw_circuit.demo.app:app --port 8099   # terminal 1
    python scripts/demo_smoke.py                            # terminal 2
"""
from __future__ import annotations

import os
import sys

import httpx

_PORT = os.environ.get('DEMO_PORT', '8099')
_HOST = os.environ.get('DEMO_HOST')
BASE = os.environ.get('DEMO_URL') or (f'http://{_HOST}:{_PORT}' if _HOST else None)
if BASE is None:
    sys.exit('set DEMO_URL (e.g. http://demo-host:8099) or DEMO_HOST before running the smoke test')
PROVIDER, MODEL = 'acme', 'demo-model'


def show(label: str, response: httpx.Response) -> dict:
    response.raise_for_status()
    body = response.json()
    print(f'{label:<28} HTTP {response.status_code}')
    return body


def main() -> int:
    with httpx.Client(base_url=BASE, timeout=10.0) as client:
        health = show('GET /healthz', client.get('/healthz'))
        print(f'  redis reachable: {health["redis"]}')

        show(
            'POST program (5 x 500)',
            client.post(f'/api/gw/vendor/{PROVIDER}/{MODEL}/program', json={'outcomes': ['500'] * 5}),
        )
        for index in range(5):
            body = show(
                f'POST call #{index + 1} (500)',
                client.post(f'/api/gw/circuits/{PROVIDER}/{MODEL}/call', json={'prompt': f'q{index}'}),
            )
            print(
                f'  allowed={body["result"]["allowed"]} state={body["circuit"]["state"]} '
                f'fail_count={body["circuit"]["fail_count"]} opened={body["result"]["opened"]}'
            )

        blocked = show(
            'POST call #6 (blocked)',
            client.post(f'/api/gw/circuits/{PROVIDER}/{MODEL}/call', json={'prompt': 'sixth'}),
        )
        print(
            f'  allowed={blocked["result"]["allowed"]} error_code={blocked["result"]["error_code"]} '
            f'fallback_used={blocked["result"]["fallback_used"]} vendor_calls={blocked["vendor_calls"]}'
        )

        snapshot = show('GET circuit snapshot', client.get(f'/api/gw/circuits/{PROVIDER}/{MODEL}'))
        print(
            f'  state={snapshot["state"]} open_duration_ms={snapshot["open_duration_ms"]} '
            f'retry_after_ms={snapshot["retry_after_ms"]}'
        )
        events = [item['topic'] for item in snapshot['event_bus']]
        print(f'  events={events}')

        show('POST reset', client.post(f'/api/gw/circuits/{PROVIDER}/{MODEL}/reset'))
        for index in range(5):
            body = show(
                f'POST call #{index + 1} (400)',
                client.post(f'/api/gw/circuits/{PROVIDER}/{MODEL}/call', json={'simulate': '400'}),
            )
        print(
            f'  state={body["circuit"]["state"]} fail_count={body["circuit"]["fail_count"]} '
            f'(400 must not count)'
        )
    return 0


if __name__ == '__main__':
    sys.exit(main())
