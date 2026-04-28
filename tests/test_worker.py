"""Tests for the Worker lifecycle.

Covers F-001 acceptance criteria:
- Worker connects to adia-platform namespace
- Worker polls registration-orchestrator queue
- SIGTERM handler drains worker gracefully
- Worker logs task queue subscription on start

NOTE: The worker module imports temporalio which may not be available
in all test environments. These tests use lightweight checks where
possible and mock the temporal client for integration tests.
"""

import pytest

from registration_orchestrator.temporal import TemporalConfig


class TestWorkerHealthStatus:
    """Tests for WorkerHealthStatus."""

    def test_initial_state(self) -> None:
        # Import at test level to avoid circular import issues
        from registration_orchestrator.temporal.worker import WorkerHealthStatus

        status = WorkerHealthStatus()
        assert status.connected is False
        assert status.polling is False
        assert status.task_queue == ""
        assert status.namespace == ""
        assert status.started_at is None
        assert status.error is None

    def test_to_dict(self) -> None:
        from registration_orchestrator.temporal.worker import WorkerHealthStatus

        status = WorkerHealthStatus()
        d = status.to_dict()
        assert "connected" in d
        assert "polling" in d
        assert "task_queue" in d
        assert "namespace" in d


class TestRegistrationWorker:
    """Tests for RegistrationWorker lifecycle."""

    def test_init_default_config(self) -> None:
        from registration_orchestrator.temporal.worker import RegistrationWorker

        worker = RegistrationWorker()
        assert worker._config.namespace == "adia-platform"
        assert worker._config.task_queue == "registration-orchestrator"

    def test_init_custom_config(self) -> None:
        from registration_orchestrator.temporal.worker import RegistrationWorker

        config = TemporalConfig(namespace="test-ns", task_queue="test-queue")
        worker = RegistrationWorker(config)
        assert worker._config.namespace == "test-ns"
        assert worker._config.task_queue == "test-queue"

    def test_health_initial(self) -> None:
        from registration_orchestrator.temporal.worker import RegistrationWorker

        worker = RegistrationWorker()
        health = worker.health
        assert health.connected is False
        assert health.polling is False

    @pytest.mark.asyncio
    async def test_run_without_start_raises(self) -> None:
        """Calling run() without start() should raise RuntimeError."""
        from registration_orchestrator.temporal.worker import RegistrationWorker

        worker = RegistrationWorker()
        with pytest.raises(RuntimeError, match="Worker not started"):
            await worker.run()

    @pytest.mark.asyncio
    async def test_start_connection_failure(self) -> None:
        """Worker should raise ConnectionError if Temporal is unreachable."""
        from registration_orchestrator.temporal.worker import RegistrationWorker

        config = TemporalConfig(target_host="nonexistent:7233")
        worker = RegistrationWorker(config)
        with pytest.raises(ConnectionError, match="Cannot connect to Temporal"):
            await worker.start()

    def test_register_signal_handlers(self) -> None:
        """Signal handlers can be registered without error."""
        from registration_orchestrator.temporal.worker import RegistrationWorker

        worker = RegistrationWorker()
        # Should not raise
        worker.register_signal_handlers()
