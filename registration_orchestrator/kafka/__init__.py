"""Kafka event emission for the Registration Orchestrator.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §6

Five events emitted by the Temporal worker:
1. admin.provider.invited — after sendAuthInvitation completes
2. admin.bulk_job.progress — per child workflow completion/failure
3. admin.org.onboarding_complete — after activateOrg completes
4. provider.registered — after activateProvider completes
5. admin.provider.org_linked — after writeOrgAffiliation (multi-org path)

PHI constraint: payloads contain IDs only — no email, no NPI values
(npi is the identifier, not PHI per spec).
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from registration_orchestrator.models import (
    BulkJobProgressPayload,
    OrgOnboardingCompletePayload,
    ProviderInvitedPayload,
    ProviderOrgLinkedPayload,
    ProviderRegisteredPayload,
)

logger = logging.getLogger(__name__)

# Topic names follow KAFKA-TOP-02: snake_case segments, lowercase.dot.separated
TOPIC_ADMIN_PROVIDER_INVITED = "admin.provider.invited"
TOPIC_ADMIN_BULK_JOB_PROGRESS = "admin.bulk_job.progress"
TOPIC_ADMIN_ORG_ONBOARDING_COMPLETE = "admin.org.onboarding_complete"
TOPIC_PROVIDER_REGISTERED = "provider.registered"
TOPIC_ADMIN_PROVIDER_ORG_LINKED = "admin.provider.org_linked"


class RegistrationEventPublisher:
    """Publishes registration-related Kafka events.

    This extends (does not replace) the existing ProvisioningEventPublisher.
    It adds provider.registered and updates payload shapes to match the
    REGISTRATION-ORCHESTRATOR-01 spec.

    Usage:
        publisher = RegistrationEventPublisher(producer=my_kafka_producer)
        publisher.emit_provider_invited(payload)
    """

    def __init__(self, producer: Any = None) -> None:
        """Initialize with an optional Kafka producer.

        Args:
            producer: A confluent_kafka Producer or compatible object.
                If None, events are logged but not published (dry-run mode
                for testing).
        """
        self._producer = producer
        self._dry_run = producer is None

    def _publish(
        self,
        topic: str,
        key: str,
        payload: dict[str, Any],
    ) -> None:
        """Publish a message to Kafka or log it in dry-run mode."""
        message = {
            "topic": topic,
            "key": key,
            "payload": payload,
            "timestamp": datetime.now(UTC).isoformat(),
        }

        if self._dry_run:
            logger.info("[DRY-RUN] Would publish: %s", json.dumps(message, default=str))
            return

        try:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8") if isinstance(key, str) else key,
                value=json.dumps(payload, default=str).encode("utf-8"),
            )
            self._producer.flush(timeout=5.0)
            logger.info("Published to %s: key=%s", topic, key)
        except Exception:
            logger.exception("Failed to publish to %s", topic)
            raise

    def emit_provider_invited(self, payload: ProviderInvitedPayload) -> None:
        """Emit admin.provider.invited after sendAuthInvitation completes.

        Payload: {provider_id, org_id, practice_id, npi,
                  is_existing_provider, invited_by}
        """
        self._publish(
            topic=TOPIC_ADMIN_PROVIDER_INVITED,
            key=payload.provider_id,
            payload={
                "provider_id": payload.provider_id,
                "org_id": payload.org_id,
                "practice_id": payload.practice_id,
                "npi": payload.npi,
                "is_existing_provider": payload.is_existing_provider,
                "invited_by": payload.invited_by,
            },
        )

    def emit_bulk_job_progress(self, payload: BulkJobProgressPayload) -> None:
        """Emit admin.bulk_job.progress per child workflow completion/failure.

        Payload: {job_id, total, succeeded, failed}
        """
        self._publish(
            topic=TOPIC_ADMIN_BULK_JOB_PROGRESS,
            key=payload.job_id,
            payload={
                "job_id": payload.job_id,
                "total": payload.total,
                "succeeded": payload.succeeded,
                "failed": payload.failed,
            },
        )

    def emit_org_onboarding_complete(self, payload: OrgOnboardingCompletePayload) -> None:
        """Emit admin.org.onboarding_complete after activateOrg completes.

        Payload: {org_id, practice_ids[], provider_invites_sent,
                  staff_invites_sent}
        """
        self._publish(
            topic=TOPIC_ADMIN_ORG_ONBOARDING_COMPLETE,
            key=payload.org_id,
            payload={
                "org_id": payload.org_id,
                "practice_ids": payload.practice_ids,
                "provider_invites_sent": payload.provider_invites_sent,
                "staff_invites_sent": payload.staff_invites_sent,
            },
        )

    def emit_provider_registered(self, payload: ProviderRegisteredPayload) -> None:
        """Emit provider.registered after activateProvider completes.

        This is a NEW event not present in the existing
        ProvisioningEventPublisher.

        Payload: {provider_id, org_id, practice_id, npi, status,
                  auth0_user_id, completed_at}
        """
        self._publish(
            topic=TOPIC_PROVIDER_REGISTERED,
            key=payload.provider_id,
            payload={
                "provider_id": payload.provider_id,
                "org_id": payload.org_id,
                "practice_id": payload.practice_id,
                "npi": payload.npi,
                "status": payload.status,
                "auth0_user_id": payload.auth0_user_id,
                "completed_at": payload.completed_at,
            },
        )

    def emit_provider_org_linked(self, payload: ProviderOrgLinkedPayload) -> None:
        """Emit admin.provider.org_linked after writeOrgAffiliation (multi-org).

        Payload: {provider_id, org_id, practice_id, linked_at,
                  initiated_by}
        """
        self._publish(
            topic=TOPIC_ADMIN_PROVIDER_ORG_LINKED,
            key=payload.provider_id,
            payload={
                "provider_id": payload.provider_id,
                "org_id": payload.org_id,
                "practice_id": payload.practice_id,
                "linked_at": payload.linked_at,
                "initiated_by": payload.initiated_by,
            },
        )
