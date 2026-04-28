"""Temporal configuration for the Registration Orchestrator.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §2
Task queue: registration-orchestrator
Namespace: adia-platform

Configurable via environment variables with sensible defaults matching the spec.
"""

from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class RetryPolicyConfig:
    """Default retry policy for activities.

    Spec: initial=1s, backoff=2x, max_interval=30s, max_attempts=5
    """

    initial_interval_ms: int = 1000
    backoff_coefficient: float = 2.0
    max_interval_ms: int = 30000
    max_attempts: int = 5


@dataclass(frozen=True)
class TimeoutConfig:
    """Workflow execution timeouts per spec.

    OrgOnboardingSaga: 45 days
    ClinicianRegistrationSaga: 20 days
    """

    org_onboarding_timeout_days: int = 45
    clinician_registration_timeout_days: int = 20


@dataclass(frozen=True)
class TemporalConfig:
    """Complete Temporal connection and worker configuration.

    All values are overridable via environment variables for deployment
    flexibility (ADR-005: keep worker config minimal).
    """

    namespace: str = "adia-platform"
    task_queue: str = "registration-orchestrator"
    target_host: str = "localhost:7233"
    retry_policy: RetryPolicyConfig = None
    timeouts: TimeoutConfig = None

    def __post_init__(self) -> None:
        if self.retry_policy is None:
            object.__setattr__(self, "retry_policy", RetryPolicyConfig())
        if self.timeouts is None:
            object.__setattr__(self, "timeouts", TimeoutConfig())

    @classmethod
    def from_env(cls) -> TemporalConfig:
        """Build config from environment variables.

        Env vars:
            TEMPORAL_HOST — Temporal server host:port
            TEMPORAL_NAMESPACE — Namespace (default: adia-platform)
            TEMPORAL_TASK_QUEUE — Task queue name
            TEMPORAL_RETRY_INITIAL_MS — Initial retry interval
            TEMPORAL_RETRY_BACKOFF — Backoff coefficient
            TEMPORAL_RETRY_MAX_INTERVAL_MS — Max retry interval
            TEMPORAL_RETRY_MAX_ATTEMPTS — Max retry attempts
            TEMPORAL_ORG_TIMEOUT_DAYS — OrgOnboardingSaga timeout
            TEMPORAL_CLINICIAN_TIMEOUT_DAYS — ClinicianRegistrationSaga timeout
        """
        retry = RetryPolicyConfig(
            initial_interval_ms=int(os.environ.get("TEMPORAL_RETRY_INITIAL_MS", "1000")),
            backoff_coefficient=float(os.environ.get("TEMPORAL_RETRY_BACKOFF", "2.0")),
            max_interval_ms=int(os.environ.get("TEMPORAL_RETRY_MAX_INTERVAL_MS", "30000")),
            max_attempts=int(os.environ.get("TEMPORAL_RETRY_MAX_ATTEMPTS", "5")),
        )
        timeouts = TimeoutConfig(
            org_onboarding_timeout_days=int(os.environ.get("TEMPORAL_ORG_TIMEOUT_DAYS", "45")),
            clinician_registration_timeout_days=int(
                os.environ.get("TEMPORAL_CLINICIAN_TIMEOUT_DAYS", "20")
            ),
        )
        return cls(
            namespace=os.environ.get("TEMPORAL_NAMESPACE", "adia-platform"),
            task_queue=os.environ.get("TEMPORAL_TASK_QUEUE", "registration-orchestrator"),
            target_host=os.environ.get("TEMPORAL_HOST", "localhost:7233"),
            retry_policy=retry,
            timeouts=timeouts,
        )
