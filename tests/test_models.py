"""Tests for data models.

Covers F-001 input schema validation and F-004 payload shapes.
"""

import pytest

from registration_orchestrator.models import (
    AgreementType,
    ClinicianRegistrationSagaInput,
    OrgOnboardingSagaInput,
    OrgStatus,
    ProviderOrgLinkedPayload,
    ProviderRegisteredPayload,
    ProviderStatus,
    RegistrationFlow,
)


class TestOrgOnboardingSagaInput:
    """Tests for OrgOnboardingSaga input schema (§3)."""

    def test_required_fields(self) -> None:
        inp = OrgOnboardingSagaInput(
            org_id="org-1",
            initiated_by="admin-1",
            wizard_session_id="session-1",
        )
        assert inp.org_id == "org-1"
        assert inp.initiated_by == "admin-1"
        assert inp.wizard_session_id == "session-1"

    def test_frozen(self) -> None:
        inp = OrgOnboardingSagaInput(
            org_id="org-1",
            initiated_by="admin-1",
            wizard_session_id="session-1",
        )
        with pytest.raises(AttributeError):
            inp.org_id = "other"  # type: ignore[misc]


class TestClinicianRegistrationSagaInput:
    """Tests for ClinicianRegistrationSaga input schema (§4)."""

    def test_required_fields(self) -> None:
        inp = ClinicianRegistrationSagaInput(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            invited_by="admin-1",
        )
        assert inp.provider_id == "prov-1"
        assert inp.org_id == "org-1"
        assert inp.npi == "1234567890"

    def test_default_registration_flow(self) -> None:
        inp = ClinicianRegistrationSagaInput(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            invited_by="admin-1",
        )
        assert inp.registration_flow == RegistrationFlow.STANDARD

    def test_skip_to_step_none_by_default(self) -> None:
        inp = ClinicianRegistrationSagaInput(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            invited_by="admin-1",
        )
        assert inp.skip_to_step is None

    def test_skip_to_step_3_multi_org(self) -> None:
        """§7: Existing active provider added to new org → skip_to_step=3."""
        inp = ClinicianRegistrationSagaInput(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            invited_by="admin-1",
            registration_flow=RegistrationFlow.MULTI_ORG,
            skip_to_step=3,
        )
        assert inp.skip_to_step == 3
        assert inp.registration_flow == RegistrationFlow.MULTI_ORG

    def test_skip_to_step_6_provisionally_active(self) -> None:
        """§7: Existing provisionally_active provider → skip_to_step=6."""
        inp = ClinicianRegistrationSagaInput(
            provider_id="prov-1",
            org_id="org-1",
            practice_id="prac-1",
            npi="1234567890",
            invited_by="admin-1",
            registration_flow=RegistrationFlow.MULTI_ORG,
            skip_to_step=6,
        )
        assert inp.skip_to_step == 6


class TestEnums:
    """Tests for enum values matching spec."""

    def test_agreement_types(self) -> None:
        assert AgreementType.ORG_MSA.value == "ORG_MSA"
        assert AgreementType.ORG_BAA.value == "ORG_BAA"
        assert AgreementType.CLINICIAN_TOS.value == "CLINICIAN_TOS"
        assert AgreementType.CLINICIAN_ESIGN.value == "CLINICIAN_ESIGN"

    def test_provider_statuses(self) -> None:
        assert ProviderStatus.INVITED.value == "invited"
        assert ProviderStatus.PROVISIONALLY_ACTIVE.value == "provisionally_active"
        assert ProviderStatus.ACTIVE.value == "active"
        assert ProviderStatus.ABANDONED.value == "abandoned"

    def test_org_statuses(self) -> None:
        assert OrgStatus.PROVISIONING.value == "provisioning"
        assert OrgStatus.ACTIVE.value == "active"

    def test_registration_flows(self) -> None:
        assert RegistrationFlow.STANDARD.value == "standard"
        assert RegistrationFlow.MULTI_ORG.value == "multi_org"


class TestKafkaPayloads:
    """Tests for Kafka payload dataclasses (F-004)."""

    def test_provider_invited_payload(self) -> None:
        from registration_orchestrator.models import ProviderInvitedPayload

        payload = ProviderInvitedPayload(
            provider_id="p1",
            org_id="o1",
            practice_id="pr1",
            npi="1234567890",
            is_existing_provider=True,
            invited_by="a1",
        )
        assert payload.is_existing_provider is True

    def test_bulk_job_progress_payload(self) -> None:
        from registration_orchestrator.models import BulkJobProgressPayload

        payload = BulkJobProgressPayload(job_id="j1", total=5, succeeded=3, failed=2)
        assert payload.total == 5
        assert payload.succeeded == 3
        assert payload.failed == 2

    def test_org_onboarding_complete_payload(self) -> None:
        from registration_orchestrator.models import OrgOnboardingCompletePayload

        payload = OrgOnboardingCompletePayload(
            org_id="o1",
            practice_ids=["pr1", "pr2"],
            provider_invites_sent=3,
            staff_invites_sent=2,
        )
        assert len(payload.practice_ids) == 2
        assert payload.provider_invites_sent == 3

    def test_provider_registered_payload_default_status(self) -> None:
        payload = ProviderRegisteredPayload(
            provider_id="p1",
            org_id="o1",
            practice_id="pr1",
            npi="1",
        )
        assert payload.status == "active"

    def test_provider_org_linked_payload(self) -> None:
        payload = ProviderOrgLinkedPayload(
            provider_id="p1",
            org_id="o1",
            practice_id="pr1",
            linked_at="2026-04-28T12:00:00Z",
            initiated_by="a1",
        )
        assert payload.linked_at == "2026-04-28T12:00:00Z"
