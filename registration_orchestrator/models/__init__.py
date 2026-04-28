"""Data models for Registration Orchestrator workflows.

Implements the input schemas from REGISTRATION-ORCHESTRATOR-01 §§3-4 as
Python dataclasses. The spec uses TypeScript-style interface syntax for
readability; these are the canonical Python implementations.

See SOUL.md §Target Repository: "PRD specs that show interface Foo {...}
syntax are expressing the data contract in pseudo-TypeScript for readability
— implement them as Python dataclasses."
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class RegistrationFlow(Enum):
    """Registration flow enum matching lgl:agreement_acceptance."""

    STANDARD = "standard"
    MULTI_ORG = "multi_org"
    RE_INVITATION = "re_invitation"


class AgreementType(Enum):
    """Agreement types for signal filtering."""

    ORG_MSA = "ORG_MSA"
    ORG_BAA = "ORG_BAA"
    CLINICIAN_TOS = "CLINICIAN_TOS"
    CLINICIAN_ESIGN = "CLINICIAN_ESIGN"


class ProviderStatus(Enum):
    """Provider lifecycle statuses."""

    INVITED = "invited"
    PROVISIONALLY_ACTIVE = "provisionally_active"
    ACTIVE = "active"
    ABANDONED = "abandoned"


class OrgStatus(Enum):
    """Organization lifecycle statuses."""

    PROVISIONING = "provisioning"
    ACTIVE = "active"


@dataclass(frozen=True)
class OrgOnboardingSagaInput:
    """Input schema for OrgOnboardingSaga.

    Spec reference: REGISTRATION-ORCHESTRATOR-01 §3
    """

    org_id: str  # admin:organization:uuid (pre-minted by wizard session)
    initiated_by: str  # adia_admin_id (uo:user:uuid)
    wizard_session_id: str  # ops:registration_session:uuid


@dataclass(frozen=True)
class ClinicianRegistrationSagaInput:
    """Input schema for ClinicianRegistrationSaga.

    Spec reference: REGISTRATION-ORCHESTRATOR-01 §4
    skip_to_step implements multi-org skip logic (§7):
      - 3: existing active provider added to new org
      - 6: existing provisionally_active provider added to new org
    """

    provider_id: str  # prov:provider:uuid (may be pre-existing for multi-org)
    org_id: str  # admin:organization:uuid
    practice_id: str  # prov:practice:uuid
    npi: str
    invited_by: str  # uo:user:uuid of inviting admin
    registration_flow: RegistrationFlow = RegistrationFlow.STANDARD
    skip_to_step: int | None = None


# --- Kafka Event Payloads (F-004) ---


@dataclass(frozen=True)
class ProviderInvitedPayload:
    """Payload for admin.provider.invited event.

    Emitted after sendAuthInvitation completes.
    Spec reference: REGISTRATION-ORCHESTRATOR-01 §6
    """

    provider_id: str
    org_id: str
    practice_id: str
    npi: str
    is_existing_provider: bool
    invited_by: str


@dataclass(frozen=True)
class BulkJobProgressPayload:
    """Payload for admin.bulk_job.progress event.

    Emitted per child workflow completion or failure.
    Spec reference: REGISTRATION-ORCHESTRATOR-01 §6
    """

    job_id: str
    total: int
    succeeded: int
    failed: int


@dataclass(frozen=True)
class OrgOnboardingCompletePayload:
    """Payload for admin.org.onboarding_complete event.

    Emitted after activateOrg completes.
    Spec reference: REGISTRATION-ORCHESTRATOR-01 §6
    """

    org_id: str
    practice_ids: list[str] = field(default_factory=list)
    provider_invites_sent: int = 0
    staff_invites_sent: int = 0


@dataclass(frozen=True)
class ProviderRegisteredPayload:
    """Payload for provider.registered event.

    Emitted after activateProvider completes.
    Spec reference: REGISTRATION-ORCHESTRATOR-01 §6
    """

    provider_id: str
    org_id: str
    practice_id: str
    npi: str
    status: str = "active"
    auth0_user_id: str = ""
    completed_at: str = ""


@dataclass(frozen=True)
class ProviderOrgLinkedPayload:
    """Payload for admin.provider.org_linked event.

    Emitted after writeOrgAffiliation completes (multi-org path).
    Spec reference: REGISTRATION-ORCHESTRATOR-01 §6
    """

    provider_id: str
    org_id: str
    practice_id: str
    linked_at: str = ""
    initiated_by: str = ""
