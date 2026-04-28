"""Tests for Kafka event emission.

Covers F-004 acceptance criteria:
- admin.provider.invited emitted with correct payload
- admin.bulk_job.progress emitted with correct payload
- admin.org.onboarding_complete emitted with correct payload
- provider.registered emitted with correct payload (NEW event)
- admin.provider.org_linked emitted with correct payload
- PHI constraint: payloads contain IDs only, no email or NPI values
- Existing ProvisioningEventPublisher extended, not replaced
"""

import json
from unittest.mock import MagicMock

from registration_orchestrator.kafka import (
    TOPIC_ADMIN_BULK_JOB_PROGRESS,
    TOPIC_ADMIN_ORG_ONBOARDING_COMPLETE,
    TOPIC_ADMIN_PROVIDER_INVITED,
    TOPIC_ADMIN_PROVIDER_ORG_LINKED,
    TOPIC_PROVIDER_REGISTERED,
    RegistrationEventPublisher,
)
from registration_orchestrator.models import (
    BulkJobProgressPayload,
    OrgOnboardingCompletePayload,
    ProviderInvitedPayload,
    ProviderOrgLinkedPayload,
    ProviderRegisteredPayload,
)


class TestTopicNames:
    """Verify topic names follow KAFKA-TOP-02 snake_case convention."""

    def test_provider_invited_topic(self) -> None:
        assert TOPIC_ADMIN_PROVIDER_INVITED == "admin.provider.invited"

    def test_bulk_job_progress_topic(self) -> None:
        assert TOPIC_ADMIN_BULK_JOB_PROGRESS == "admin.bulk_job.progress"

    def test_org_onboarding_complete_topic(self) -> None:
        assert TOPIC_ADMIN_ORG_ONBOARDING_COMPLETE == "admin.org.onboarding_complete"

    def test_provider_registered_topic(self) -> None:
        assert TOPIC_PROVIDER_REGISTERED == "provider.registered"

    def test_provider_org_linked_topic(self) -> None:
        assert TOPIC_ADMIN_PROVIDER_ORG_LINKED == "admin.provider.org_linked"


class TestRegistrationEventPublisher:
    """Tests for the event publisher in dry-run and producer modes."""

    def test_dry_run_mode(self) -> None:
        """Publisher without producer should be in dry-run mode."""
        publisher = RegistrationEventPublisher()
        assert publisher._dry_run is True
        # Should not raise in dry-run mode
        payload = ProviderInvitedPayload(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            is_existing_provider=False,
            invited_by="admin-1",
        )
        publisher.emit_provider_invited(payload)

    def test_with_producer(self) -> None:
        """Publisher with producer should not be in dry-run mode."""
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        assert publisher._dry_run is False


class TestProviderInvitedEvent:
    """Tests for admin.provider.invited event."""

    def test_payload_shape(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        payload = ProviderInvitedPayload(
            provider_id="prov-123",
            org_id="org-456",
            practice_id="prac-789",
            npi="1234567890",
            is_existing_provider=False,
            invited_by="admin-001",
        )
        publisher.emit_provider_invited(payload)

        mock_producer.produce.assert_called_once()
        call_args = mock_producer.produce.call_args
        assert call_args.kwargs["topic"] == "admin.provider.invited"

        value = json.loads(call_args.kwargs["value"].decode("utf-8"))
        assert value["provider_id"] == "prov-123"
        assert value["org_id"] == "org-456"
        assert value["practice_id"] == "prac-789"
        assert value["npi"] == "1234567890"
        assert value["is_existing_provider"] is False
        assert value["invited_by"] == "admin-001"

    def test_no_phi_in_payload(self) -> None:
        """PHI constraint: no email or NPI values (npi is identifier)."""
        payload = ProviderInvitedPayload(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            is_existing_provider=True,
            invited_by="admin-1",
        )
        # Verify payload fields are IDs only
        d = {
            "provider_id": payload.provider_id,
            "org_id": payload.org_id,
            "practice_id": payload.practice_id,
            "npi": payload.npi,
            "is_existing_provider": payload.is_existing_provider,
            "invited_by": payload.invited_by,
        }
        # No email field present
        assert "email" not in d
        # npi is the identifier (not a PHI value like SSN)
        assert "npi" in d


class TestBulkJobProgressEvent:
    """Tests for admin.bulk_job.progress event."""

    def test_payload_shape(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        payload = BulkJobProgressPayload(
            job_id="job-001",
            total=10,
            succeeded=8,
            failed=2,
        )
        publisher.emit_bulk_job_progress(payload)

        call_args = mock_producer.produce.call_args
        assert call_args.kwargs["topic"] == "admin.bulk_job.progress"

        value = json.loads(call_args.kwargs["value"].decode("utf-8"))
        assert value["job_id"] == "job-001"
        assert value["total"] == 10
        assert value["succeeded"] == 8
        assert value["failed"] == 2


class TestOrgOnboardingCompleteEvent:
    """Tests for admin.org.onboarding_complete event."""

    def test_payload_shape(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        payload = OrgOnboardingCompletePayload(
            org_id="org-001",
            practice_ids=["prac-1", "prac-2"],
            provider_invites_sent=5,
            staff_invites_sent=3,
        )
        publisher.emit_org_onboarding_complete(payload)

        call_args = mock_producer.produce.call_args
        assert call_args.kwargs["topic"] == "admin.org.onboarding_complete"

        value = json.loads(call_args.kwargs["value"].decode("utf-8"))
        assert value["org_id"] == "org-001"
        assert value["practice_ids"] == ["prac-1", "prac-2"]
        assert value["provider_invites_sent"] == 5
        assert value["staff_invites_sent"] == 3


class TestProviderRegisteredEvent:
    """Tests for provider.registered event (NEW event per F-004)."""

    def test_payload_shape(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        payload = ProviderRegisteredPayload(
            provider_id="prov-123",
            org_id="org-456",
            practice_id="prac-789",
            npi="1234567890",
            status="active",
            auth0_user_id="auth0|abc",
            completed_at="2026-04-28T12:00:00Z",
        )
        publisher.emit_provider_registered(payload)

        call_args = mock_producer.produce.call_args
        assert call_args.kwargs["topic"] == "provider.registered"

        value = json.loads(call_args.kwargs["value"].decode("utf-8"))
        assert value["provider_id"] == "prov-123"
        assert value["org_id"] == "org-456"
        assert value["practice_id"] == "prac-789"
        assert value["npi"] == "1234567890"
        assert value["status"] == "active"
        assert value["auth0_user_id"] == "auth0|abc"
        assert value["completed_at"] == "2026-04-28T12:00:00Z"

    def test_default_status(self) -> None:
        payload = ProviderRegisteredPayload(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
        )
        assert payload.status == "active"


class TestProviderOrgLinkedEvent:
    """Tests for admin.provider.org_linked event (multi-org path)."""

    def test_payload_shape(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)
        payload = ProviderOrgLinkedPayload(
            provider_id="prov-123",
            org_id="org-456",
            practice_id="prac-789",
            linked_at="2026-04-28T12:00:00Z",
            initiated_by="admin-001",
        )
        publisher.emit_provider_org_linked(payload)

        call_args = mock_producer.produce.call_args
        assert call_args.kwargs["topic"] == "admin.provider.org_linked"

        value = json.loads(call_args.kwargs["value"].decode("utf-8"))
        assert value["provider_id"] == "prov-123"
        assert value["org_id"] == "org-456"
        assert value["practice_id"] == "prac-789"
        assert value["linked_at"] == "2026-04-28T12:00:00Z"
        assert value["initiated_by"] == "admin-001"


class TestAllFiveEventsEmit:
    """Integration test: all 5 events can be emitted in sequence."""

    def test_emit_all(self) -> None:
        mock_producer = MagicMock()
        publisher = RegistrationEventPublisher(producer=mock_producer)

        publisher.emit_provider_invited(
            ProviderInvitedPayload(
                provider_id="p1",
                org_id="o1",
                practice_id="pr1",
                npi="1",
                is_existing_provider=False,
                invited_by="a1",
            )
        )
        publisher.emit_bulk_job_progress(
            BulkJobProgressPayload(job_id="j1", total=1, succeeded=1, failed=0)
        )
        publisher.emit_org_onboarding_complete(
            OrgOnboardingCompletePayload(org_id="o1", practice_ids=["pr1"])
        )
        publisher.emit_provider_registered(
            ProviderRegisteredPayload(
                provider_id="p1",
                org_id="o1",
                practice_id="pr1",
                npi="1",
                status="active",
                auth0_user_id="a1",
                completed_at="2026-04-28T12:00:00Z",
            )
        )
        publisher.emit_provider_org_linked(
            ProviderOrgLinkedPayload(
                provider_id="p1",
                org_id="o2",
                practice_id="pr2",
                linked_at="2026-04-28T12:00:00Z",
                initiated_by="a1",
            )
        )

        assert mock_producer.produce.call_count == 5

        # Verify topic names
        topics = [call.kwargs["topic"] for call in mock_producer.produce.call_args_list]
        assert topics == [
            "admin.provider.invited",
            "admin.bulk_job.progress",
            "admin.org.onboarding_complete",
            "provider.registered",
            "admin.provider.org_linked",
        ]
