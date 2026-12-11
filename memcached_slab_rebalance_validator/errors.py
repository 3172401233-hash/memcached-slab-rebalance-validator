"""Typed errors for the slab rebalance validator."""

from __future__ import annotations


class CacheValidatorError(Exception):
    """Base class for all modeled cache protocol errors."""

    code = "CACHE_VALIDATOR_ERROR"

    def __init__(self, message: str = "", *, code: str | None = None):
        super().__init__(message or self.__class__.__name__)
        if code is not None:
            self.code = code


class CapacityExceeded(CacheValidatorError):
    code = "CAPACITY_EXCEEDED"


class CasConflict(CacheValidatorError):
    code = "CAS_CONFLICT"


class StaleFenceError(CacheValidatorError):
    code = "STALE_FENCE"


class TenantIsolationError(CacheValidatorError):
    code = "TENANT_ISOLATION"


class RebalanceError(CacheValidatorError):
    code = "REBALANCE_ERROR"


class NodeRestartedError(CacheValidatorError):
    code = "NODE_RESTARTED"


class InvariantViolation(CacheValidatorError):
    code = "INVARIANT_VIOLATION"
