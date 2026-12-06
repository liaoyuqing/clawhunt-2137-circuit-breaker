"""Circuit breaker configuration. Every threshold can be tuned from the environment."""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Mapping


@dataclass(frozen=True)
class CircuitConfig:
    """Thresholds for the three-state breaker (defaults are the contract values)."""

    window_ms: int = 60_000
    min_failures: int = 5
    failure_rate_permille: int = 500
    base_open_ms: int = 30_000
    max_open_ms: int = 300_000
    max_probes: int = 2
    probe_timeout_ms: int = 120_000
    key_prefix: str = 'gw:cb:'
    events_key: str = 'gw:cb:events'

    def __post_init__(self) -> None:
        if self.window_ms <= 0:
            raise ValueError('window_ms must be positive')
        if self.min_failures < 1:
            raise ValueError('min_failures must be at least 1')
        if not 0 < self.failure_rate_permille <= 1000:
            raise ValueError('failure_rate_permille must be in (0, 1000]')
        if self.base_open_ms <= 0 or self.max_open_ms < self.base_open_ms:
            raise ValueError('max_open_ms must be >= base_open_ms > 0')
        if self.max_probes < 1:
            raise ValueError('max_probes must be at least 1')

    @property
    def failure_rate(self) -> float:
        return self.failure_rate_permille / 1000.0

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> 'CircuitConfig':
        """Build a config from GW_CB_* environment variables (12-factor, no secrets on disk)."""
        source = os.environ if env is None else env

        def read_int(name: str, default: int) -> int:
            raw = source.get(name)
            if raw is None or str(raw).strip() == '':
                return default
            return int(str(raw).strip())

        return cls(
            window_ms=read_int('GW_CB_WINDOW_MS', 60_000),
            min_failures=read_int('GW_CB_MIN_FAILURES', 5),
            failure_rate_permille=read_int('GW_CB_FAILURE_RATE_PERMILLE', 500),
            base_open_ms=read_int('GW_CB_BASE_OPEN_MS', 30_000),
            max_open_ms=read_int('GW_CB_MAX_OPEN_MS', 300_000),
            max_probes=read_int('GW_CB_MAX_PROBES', 2),
            probe_timeout_ms=read_int('GW_CB_PROBE_TIMEOUT_MS', 120_000),
            key_prefix=source.get('GW_CB_KEY_PREFIX', 'gw:cb:'),
            events_key=source.get('GW_CB_EVENTS_KEY', 'gw:cb:events'),
        )
