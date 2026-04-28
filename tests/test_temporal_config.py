"""Tests for Temporal configuration.

Covers F-001 acceptance criteria:
- Retry policy: initial=1s, backoff=2x, max_interval=30s, max_attempts=5
- Timeout: OrgOnboardingSaga=45d, ClinicianRegistrationSaga=20d
- Namespace: adia-platform
- Task queue: registration-orchestrator
"""

import os

import pytest

from registration_orchestrator.temporal import (
    RetryPolicyConfig,
    TemporalConfig,
    TimeoutConfig,
)


class TestRetryPolicyConfig:
    """Tests for default retry policy matching spec §2."""

    def test_default_initial_interval(self) -> None:
        policy = RetryPolicyConfig()
        assert policy.initial_interval_ms == 1000  # 1s

    def test_default_backoff_coefficient(self) -> None:
        policy = RetryPolicyConfig()
        assert policy.backoff_coefficient == 2.0  # 2x

    def test_default_max_interval(self) -> None:
        policy = RetryPolicyConfig()
        assert policy.max_interval_ms == 30000  # 30s

    def test_default_max_attempts(self) -> None:
        policy = RetryPolicyConfig()
        assert policy.max_attempts == 5

    def test_custom_values(self) -> None:
        policy = RetryPolicyConfig(
            initial_interval_ms=2000,
            backoff_coefficient=3.0,
            max_interval_ms=60000,
            max_attempts=10,
        )
        assert policy.initial_interval_ms == 2000
        assert policy.backoff_coefficient == 3.0
        assert policy.max_interval_ms == 60000
        assert policy.max_attempts == 10


class TestTimeoutConfig:
    """Tests for workflow timeout defaults matching spec §2."""

    def test_default_org_onboarding_timeout(self) -> None:
        config = TimeoutConfig()
        assert config.org_onboarding_timeout_days == 45

    def test_default_clinician_registration_timeout(self) -> None:
        config = TimeoutConfig()
        assert config.clinician_registration_timeout_days == 20


class TestTemporalConfig:
    """Tests for TemporalConfig defaults and env override."""

    def test_default_namespace(self) -> None:
        config = TemporalConfig()
        assert config.namespace == "adia-platform"

    def test_default_task_queue(self) -> None:
        config = TemporalConfig()
        assert config.task_queue == "registration-orchestrator"

    def test_default_retry_policy(self) -> None:
        config = TemporalConfig()
        assert config.retry_policy is not None
        assert config.retry_policy.initial_interval_ms == 1000
        assert config.retry_policy.backoff_coefficient == 2.0
        assert config.retry_policy.max_interval_ms == 30000
        assert config.retry_policy.max_attempts == 5

    def test_default_timeouts(self) -> None:
        config = TemporalConfig()
        assert config.timeouts is not None
        assert config.timeouts.org_onboarding_timeout_days == 45
        assert config.timeouts.clinician_registration_timeout_days == 20

    def test_from_env_defaults(self) -> None:
        # Clear any env overrides
        env_vars = [
            "TEMPORAL_HOST",
            "TEMPORAL_NAMESPACE",
            "TEMPORAL_TASK_QUEUE",
        ]
        saved = {}
        for var in env_vars:
            saved[var] = os.environ.pop(var, None)

        try:
            config = TemporalConfig.from_env()
            assert config.namespace == "adia-platform"
            assert config.task_queue == "registration-orchestrator"
        finally:
            for var, val in saved.items():
                if val is not None:
                    os.environ[var] = val

    def test_from_env_override(self) -> None:
        os.environ["TEMPORAL_NAMESPACE"] = "test-namespace"
        os.environ["TEMPORAL_TASK_QUEUE"] = "test-queue"
        os.environ["TEMPORAL_HOST"] = "temporal.test:7233"
        os.environ["TEMPORAL_RETRY_MAX_ATTEMPTS"] = "10"

        try:
            config = TemporalConfig.from_env()
            assert config.namespace == "test-namespace"
            assert config.task_queue == "test-queue"
            assert config.target_host == "temporal.test:7233"
            assert config.retry_policy.max_attempts == 10
        finally:
            del os.environ["TEMPORAL_NAMESPACE"]
            del os.environ["TEMPORAL_TASK_QUEUE"]
            del os.environ["TEMPORAL_HOST"]
            del os.environ["TEMPORAL_RETRY_MAX_ATTEMPTS"]

    def test_frozen(self) -> None:
        """TemporalConfig is frozen (immutable)."""
        config = TemporalConfig()
        with pytest.raises(AttributeError):
            config.namespace = "other"  # type: ignore[misc]
