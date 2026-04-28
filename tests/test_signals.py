"""Tests for signal definitions.

Covers signal contract validation for OrgOnboardingSaga and
ClinicianRegistrationSaga.
"""

from registration_orchestrator.models import AgreementType
from registration_orchestrator.signals import (
    SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND,
    SIGNAL_AUTH_INVITATION_ACCEPTED,
    SIGNAL_CONSENT_AGREEMENT_ACCEPTED,
    SIGNAL_ORG_CDD_CLEARED,
    AdminProviderDeviceBoundSignal,
    AuthInvitationAcceptedSignal,
    ConsentAgreementAcceptedSignal,
    OrgCddClearedSignal,
)


class TestSignalNames:
    """Verify signal names match the spec."""

    def test_consent_agreement_accepted(self) -> None:
        assert SIGNAL_CONSENT_AGREEMENT_ACCEPTED == "consent.agreement_accepted"

    def test_org_cdd_cleared(self) -> None:
        assert SIGNAL_ORG_CDD_CLEARED == "org.cdd.cleared"

    def test_auth_invitation_accepted(self) -> None:
        assert SIGNAL_AUTH_INVITATION_ACCEPTED == "auth.invitation_accepted"

    def test_admin_provider_device_bound(self) -> None:
        assert SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND == "admin.provider.device_bound"


class TestSignalPayloads:
    """Tests for signal payload dataclasses."""

    def test_consent_agreement_accepted_signal(self) -> None:
        signal = ConsentAgreementAcceptedSignal(
            agreement_type=AgreementType.ORG_MSA,
            entity_id="org-1",
            accepted_by="admin-1",
            accepted_at="2026-04-28T12:00:00Z",
            version="2.0",
        )
        assert signal.agreement_type == AgreementType.ORG_MSA
        assert signal.entity_id == "org-1"
        assert signal.version == "2.0"

    def test_org_cdd_cleared_signal(self) -> None:
        signal = OrgCddClearedSignal(
            org_id="org-1",
            cleared_at="2026-04-28T12:00:00Z",
            cdd_result="verified",
        )
        assert signal.org_id == "org-1"
        assert signal.cdd_result == "verified"

    def test_auth_invitation_accepted_signal(self) -> None:
        signal = AuthInvitationAcceptedSignal(
            provider_id="prov-1",
            auth0_user_id="auth0|abc",
            accepted_at="2026-04-28T12:00:00Z",
        )
        assert signal.provider_id == "prov-1"
        assert signal.auth0_user_id == "auth0|abc"

    def test_device_bound_signal(self) -> None:
        signal = AdminProviderDeviceBoundSignal(
            provider_id="prov-1",
            device_id="device-1",
            bound_at="2026-04-28T12:00:00Z",
            attestation_type="secure_enclave",
        )
        assert signal.provider_id == "prov-1"
        assert signal.attestation_type == "secure_enclave"

    def test_cdd_cleared_signal_optional_result(self) -> None:
        signal = OrgCddClearedSignal(
            org_id="org-1",
            cleared_at="2026-04-28T12:00:00Z",
        )
        assert signal.cdd_result is None
