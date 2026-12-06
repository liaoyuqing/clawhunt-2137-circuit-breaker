"""Failure classification: which upstream outcomes count against a (provider, model)."""
from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import Iterable


class Outcome(str, Enum):
    """Normalised outcome of one upstream call."""

    SUCCESS = 'success'
    FAILURE = 'failure'
    IGNORED = 'ignored'


@dataclass(frozen=True)
class Classification:
    outcome: Outcome
    error_code: str | None
    counts_as_failure: bool
    reason: str


FAILURE_ERROR_KINDS = frozenset({
    'timeout',
    'read_timeout',
    'connect_timeout',
    'connection',
    'connection_reset',
    'dns',
    'tls',
})

TRANSIENT_ERROR_CODES = {
    'timeout': 'UPSTREAM_TIMEOUT',
    'read_timeout': 'UPSTREAM_TIMEOUT',
    'connect_timeout': 'UPSTREAM_TIMEOUT',
    'connection': 'UPSTREAM_CONNECTION',
    'connection_reset': 'UPSTREAM_CONNECTION',
    'dns': 'UPSTREAM_CONNECTION',
    'tls': 'UPSTREAM_CONNECTION',
}

CONTENT_BLOCK_FLAGS = frozenset({'content_blocked', 'content_filter', 'safety_blocked'})
QUOTA_FLAGS = frozenset({'quota_exceeded', 'quota_rejected', 'insufficient_quota'})

IGNORED_CLIENT_STATUSES = frozenset({400, 401, 403})


def classify_response(
    status_code: int | None = None,
    *,
    flags: Iterable[str] = (),
    error_kind: str | None = None,
) -> Classification:
    """Map one upstream result to a count / do-not-count decision.

    Rules, in evaluation order:

    * transport errors (timeout, connection reset, DNS, TLS) count as failures;
    * a content-safety block never counts, whatever the HTTP status says;
    * a quota rejection never counts (billing/entitlement problem, not availability);
    * 400 / 401 / 403 never count (client or credential problem);
    * 408 counts (upstream timeout);
    * 5xx counts;
    * 429 counts by default, because a plain rate limit is an overload signal;
      add the ``quota_exceeded`` flag to turn it into an ignored quota rejection;
    * any other 4xx is ignored; 2xx and 3xx are successes.
    """
    flag_set = {str(f).lower() for f in flags}
    if error_kind is not None:
        kind = str(error_kind).lower()
        if kind in FAILURE_ERROR_KINDS:
            return Classification(
                outcome=Outcome.FAILURE,
                error_code=TRANSIENT_ERROR_CODES[kind],
                counts_as_failure=True,
                reason=f'transport:{kind}',
            )
        return Classification(
            outcome=Outcome.FAILURE,
            error_code='UPSTREAM_UNKNOWN_ERROR',
            counts_as_failure=True,
            reason=f'unknown error kind:{kind}',
        )

    if status_code is None:
        return Classification(
            outcome=Outcome.FAILURE,
            error_code='UPSTREAM_UNKNOWN_ERROR',
            counts_as_failure=True,
            reason='no status code',
        )

    status = int(status_code)

    if flag_set & CONTENT_BLOCK_FLAGS:
        return Classification(
            outcome=Outcome.IGNORED,
            error_code='CONTENT_BLOCKED',
            counts_as_failure=False,
            reason='content safety block',
        )
    if flag_set & QUOTA_FLAGS:
        return Classification(
            outcome=Outcome.IGNORED,
            error_code='QUOTA_EXCEEDED',
            counts_as_failure=False,
            reason='quota rejected',
        )
    if status in IGNORED_CLIENT_STATUSES:
        return Classification(
            outcome=Outcome.IGNORED,
            error_code='CLIENT_ERROR',
            counts_as_failure=False,
            reason=f'http {status} is a caller-side error',
        )
    if status == 408:
        return Classification(
            outcome=Outcome.FAILURE,
            error_code='UPSTREAM_TIMEOUT',
            counts_as_failure=True,
            reason='http 408 request timeout',
        )
    if 500 <= status <= 599:
        return Classification(
            outcome=Outcome.FAILURE,
            error_code='UPSTREAM_5XX',
            counts_as_failure=True,
            reason=f'http {status} server error',
        )
    if status == 429:
        return Classification(
            outcome=Outcome.FAILURE,
            error_code='UPSTREAM_RATE_LIMIT',
            counts_as_failure=True,
            reason='http 429 without quota flag',
        )
    if 400 <= status <= 499:
        return Classification(
            outcome=Outcome.IGNORED,
            error_code='CLIENT_ERROR',
            counts_as_failure=False,
            reason=f'http {status} caller-side error',
        )
    return Classification(
        outcome=Outcome.SUCCESS,
        error_code=None,
        counts_as_failure=False,
        reason=f'http {status}',
    )
