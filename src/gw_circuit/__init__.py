"""gw_circuit: Redis-backed three-state circuit breaker for model gateways."""
from .breaker import CircuitBreaker, Decision, RecordResult
from .calllog import CallLogEntry, CallLogSink, InMemoryCallLog
from .classify import Classification, Outcome, classify_response
from .config import CircuitConfig
from .events import CircuitEvent, EventBus, InMemoryEventBus, NullEventBus
from .fallback import FallbackResult, FallbackRouter, StaticFallbackRouter
from .gateway import (
    GatewayResult,
    ModelGateway,
    VendorClient,
    VendorConnectionError,
    VendorError,
    VendorResponse,
    VendorTimeout,
)

__all__ = [
    'CircuitBreaker',
    'CircuitConfig',
    'Decision',
    'RecordResult',
    'Classification',
    'Outcome',
    'classify_response',
    'CircuitEvent',
    'EventBus',
    'InMemoryEventBus',
    'NullEventBus',
    'CallLogEntry',
    'CallLogSink',
    'InMemoryCallLog',
    'FallbackResult',
    'FallbackRouter',
    'StaticFallbackRouter',
    'ModelGateway',
    'GatewayResult',
    'VendorClient',
    'VendorError',
    'VendorTimeout',
    'VendorConnectionError',
    'VendorResponse',
]

__version__ = '1.0.0'
