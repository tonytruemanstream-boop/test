"""Temporal Worker lifecycle management for the Registration Orchestrator.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §2
Implements: Worker initialization, graceful shutdown (SIGTERM), health check.

The worker connects to the `adia-platform` namespace and polls the
`registration-orchestrator` task queue. Activity and workflow registrations
happen here; workflow logic lives in separate modules.
"""

from __future__ import annotations

import asyncio
import logging
import signal
from datetime import UTC, timedelta
from typing import Any

from temporalio import workflow
from temporalio.client import Client
from temporalio.worker import Worker

from registration_orchestrator.temporal import TemporalConfig

logger = logging.getLogger(__name__)

# With workflow.unsafe.imports_passed_through(), we can import activity
# modules at the workflow level. Workflows and activities are registered
# on the worker instance.
with workflow.unsafe.imports_passed_through():
    from registration_orchestrator.activities import (
        activate_org,
        activate_provider,
        create_org_profile,
        create_practices,
        create_provider_stub,
        dispatch_clinician_invitations,
        dispatch_staff_invitations,
        send_auth_invitation,
        test_ehr_connectivity,
        write_org_affiliation,
    )
    from registration_orchestrator.compensation import (
        delete_org_node,
        delete_practice_nodes,
        delete_provider_stub,
        remove_org_affiliation,
        revert_org_to_provisioning,
        revert_provider_to_provisional,
        revoke_auth_invitation,
    )
    from registration_orchestrator.workflows import (
        ClinicianRegistrationSaga,
        OrgOnboardingSaga,
    )


class WorkerHealthStatus:
    """Tracks worker health for the health check endpoint."""

    def __init__(self) -> None:
        self.connected: bool = False
        self.polling: bool = False
        self.task_queue: str = ""
        self.namespace: str = ""
        self.started_at: str | None = None
        self.last_activity_at: str | None = None
        self.error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "connected": self.connected,
            "polling": self.polling,
            "task_queue": self.task_queue,
            "namespace": self.namespace,
            "started_at": self.started_at,
            "last_activity_at": self.last_activity_at,
            "error": self.error,
        }


class RegistrationWorker:
    """Manages the Temporal Worker lifecycle for the registration orchestrator.

    Responsibilities:
    - Connect to Temporal server on the configured namespace
    - Create a Worker polling the registration-orchestrator task queue
    - Register all workflows and activities
    - Handle SIGTERM for graceful shutdown
    - Expose health check status
    """

    def __init__(self, config: TemporalConfig | None = None) -> None:
        self._config = config or TemporalConfig.from_env()
        self._client: Client | None = None
        self._worker: Worker | None = None
        self._health = WorkerHealthStatus()
        self._shutdown_event = asyncio.Event()

    @property
    def health(self) -> WorkerHealthStatus:
        return self._health

    async def start(self) -> None:
        """Connect to Temporal and start the worker.

        Raises:
            ConnectionError: If unable to connect to the Temporal server.
        """
        from datetime import datetime

        self._health.task_queue = self._config.task_queue
        self._health.namespace = self._config.namespace
        self._health.started_at = datetime.now(UTC).isoformat()

        # Connect to Temporal
        try:
            self._client = await Client.connect(
                target_host=self._config.target_host,
                namespace=self._config.namespace,
            )
            self._health.connected = True
            logger.info(
                "Connected to Temporal at %s, namespace=%s",
                self._config.target_host,
                self._config.namespace,
            )
        except Exception as e:
            self._health.error = str(e)
            logger.error("Failed to connect to Temporal: %s", e)
            raise ConnectionError(f"Cannot connect to Temporal: {e}") from e

        # Build activity list with retry policy from config
        retry = self._config.retry_policy
        from temporalio.common import RetryPolicy

        temporal_retry = RetryPolicy(
            initial_interval=timedelta(milliseconds=retry.initial_interval_ms),
            backoff_coefficient=retry.backoff_coefficient,
            maximum_interval=timedelta(milliseconds=retry.max_interval_ms),
            maximum_attempts=retry.max_attempts,
        )

        activities = [
            # OrgOnboardingSaga activities
            create_org_profile.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            create_practices.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            test_ehr_connectivity.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=15),
            ),
            dispatch_clinician_invitations.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=60),
            ),
            dispatch_staff_invitations.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=60),
            ),
            activate_org.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            # ClinicianRegistrationSaga activities
            create_provider_stub.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            send_auth_invitation.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=15),
            ),
            write_org_affiliation.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            activate_provider.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            # Compensation activities
            delete_org_node.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            delete_practice_nodes.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            delete_provider_stub.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            revoke_auth_invitation.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=15),
            ),
            remove_org_affiliation.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            revert_org_to_provisioning.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
            revert_provider_to_provisional.with_options(
                retry_policy=temporal_retry,
                start_to_close_timeout=timedelta(seconds=30),
            ),
        ]

        # Create the worker
        self._worker = Worker(
            client=self._client,
            task_queue=self._config.task_queue,
            workflows=[OrgOnboardingSaga, ClinicianRegistrationSaga],
            activities=activities,
            graceful_shutdown_timeout=timedelta(seconds=30),
        )

        self._health.polling = True
        logger.info(
            "Worker started on task_queue=%s, registered %d activities, %d workflows",
            self._config.task_queue,
            len(activities),
            2,
        )

    async def run(self) -> None:
        """Run the worker until shutdown is requested.

        This blocks until the worker shuts down (via SIGTERM or
        explicit cancel).
        """
        if self._worker is None:
            raise RuntimeError("Worker not started. Call start() first.")

        try:
            await self._worker.run()
        except Exception as e:
            self._health.error = str(e)
            logger.error("Worker error: %s", e)
            raise
        finally:
            self._health.polling = False
            from datetime import datetime

            self._health.last_activity_at = datetime.now(UTC).isoformat()

    async def shutdown(self) -> None:
        """Request graceful shutdown of the worker."""
        logger.info("Shutdown requested — draining worker")
        self._shutdown_event.set()
        # The worker's graceful_shutdown_timeout handles in-flight
        # activity drain automatically.

    def register_signal_handlers(self) -> None:
        """Register OS signal handlers for graceful shutdown.

        Catches SIGTERM and triggers the shutdown sequence.
        SIGINT is also caught for local development convenience.
        """
        loop = asyncio.get_event_loop()

        def _signal_handler() -> None:
            logger.info("Received shutdown signal")
            asyncio.ensure_future(self.shutdown())

        try:
            loop.add_signal_handler(signal.SIGTERM, _signal_handler)
            loop.add_signal_handler(signal.SIGINT, _signal_handler)
        except NotImplementedError:
            # Windows doesn't support add_signal_handler; fall back
            signal.signal(signal.SIGTERM, lambda *_: _signal_handler())
            signal.signal(signal.SIGINT, lambda *_: _signal_handler())


async def run_worker(config: TemporalConfig | None = None) -> None:
    """Entry point: create, start, and run the registration worker.

    Usage:
        asyncio.run(run_worker())
    """
    worker = RegistrationWorker(config)
    worker.register_signal_handlers()
    await worker.start()
    await worker.run()
