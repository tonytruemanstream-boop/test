"""Signal definitions for Registration Orchestrator workflows.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §§3-4

Signal naming follows Kafka-style dot notation matching the event names
that trigger them. Each signal has a well-defined contract so that
workflow and activity code can await or emit them consistently.
"""

from __future__ import annotations

from dataclasses import dataclass

from registration_orchestrator.models import AgreementType

# --- Signal names (constants) ---

SIGNAL_CONSENT_AGREEMENT_ACCEPTED = "consent.agreement_accepted"
SIGNAL_ORG_CDD_CLEARED = "org.cdd.cleared"
SIGNAL_AUTH_INVITATION_ACCEPTED = "auth.invitation_accepted"
SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND = "admin.provider.device_bound"


# --- Signal payload dataclasses ---


@dataclass(frozen=True)
class ConsentAgreementAcceptedSignal:
    """Payload for consent.agreement_accepted signal.

    Emitted by: Agreement Service
    Consumed by: OrgOnboardingSaga (Step 6), ClinicianRegistrationSaga (Step 6)
    """

    agreement_type: AgreementType
    entity_id: str  # org_id or provider_id depending on context
    accepted_by: str  # user UUID
    accepted_at: str  # ISO8601 timestamp
    version: str = ""  # agreement version string


@dataclass(frozen=True)
class OrgCddClearedSignal:
    """Payload for org.cdd.cleared signal.

    Emitted by: CDD Service (v2.1)
    Consumed by: OrgOnboardingSaga — unblocks activateOrg
    """

    org_id: str
    cleared_at: str  # ISO8601 timestamp
    cdd_result: str | None = None  # summary or reference ID


@dataclass(frozen=True)
class AuthInvitationAcceptedSignal:
    """Payload for auth.invitation_accepted signal.

    Emitted by: Auth0 Post-Login Action
    Consumed by: ClinicianRegistrationSaga (Step 3)
    """

    provider_id: str
    auth0_user_id: str
    accepted_at: str  # ISO8601 timestamp


@dataclass(frozen=True)
class AdminProviderDeviceBoundSignal:
    """Payload for admin.provider.device_bound signal.

    Emitted by: Provisioning Service (device attestation)
    Consumed by: ClinicianRegistrationSaga (Step 5)
    """

    provider_id: str
    device_id: str
    bound_at: str  # ISO8601 timestamp
    attestation_type: str = "secure_enclave"
