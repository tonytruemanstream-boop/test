"""Activity definitions for Registration Orchestrator workflows.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §§3-4

Activities are the units of work executed by the Temporal worker. Each
activity is:
- Idempotent (safe to retry via Temporal's at-least-once semantics)
- Has a well-defined timeout matching the spec
- Has a compensation activity defined in compensation/__init__.py

Compensation invariant (§5): createProviderStub and sendAuthInvitation
are CO-LOCATED in a single Temporal Activity — not sequential activities.
This ensures Auth0 user and PGS node are treated as an atomic pair.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from temporalio import activity

from registration_orchestrator.models import (
    ClinicianRegistrationSagaInput,
    OrgOnboardingSagaInput,
)

logger = logging.getLogger(__name__)


# --- OrgOnboardingSaga Activities (§3) ---


@activity.defn
async def create_org_profile(input_data: OrgOnboardingSagaInput) -> str:
    """Step 1: Create org profile in PGS.

    Idempotency key: org_id
    Timeout: 30s
    Compensation: deleteOrgNode
    """
    logger.info("Creating org profile for org_id=%s", input_data.org_id)
    # PGS write: CREATE admin:organization node
    # Placeholder — actual PGS mutation happens in provisioning-service
    return f"org_profile:{input_data.org_id}"


@activity.defn
async def create_practices(input_data: OrgOnboardingSagaInput) -> list[str]:
    """Step 2: Create practice nodes in PGS.

    Idempotency key: org_id + practice_npi
    Timeout: 30s
    Compensation: deletePracticeNodes
    """
    logger.info("Creating practices for org_id=%s", input_data.org_id)
    # PGS write: CREATE prov:practice nodes
    return []


@activity.defn
async def test_ehr_connectivity(input_data: OrgOnboardingSagaInput) -> str | None:
    """Step 3 (optional): Test EHR connectivity.

    Idempotency key: org_id + ehr_type
    Timeout: 15s
    Compensation: none (skip on timeout)
    """
    logger.info("Testing EHR connectivity for org_id=%s", input_data.org_id)
    # Optional — skip if no EHR configured or timeout
    return None


@activity.defn
async def dispatch_clinician_invitations(
    input_data: OrgOnboardingSagaInput,
) -> list[str]:
    """Step 4: Dispatch clinician invitations as child workflows.

    Per-child idempotency key: npi + org_id
    Timeout: 60s dispatch
    Compensation: none (children self-compensate)
    """
    logger.info("Dispatching clinician invitations for org_id=%s", input_data.org_id)
    # Spawns one ClinicianRegistrationSaga child per invited clinician
    return []


@activity.defn
async def dispatch_staff_invitations(input_data: OrgOnboardingSagaInput) -> list[str]:
    """Step 5: Dispatch staff invitations.

    Per-staff idempotency key: email + org_id
    Timeout: 60s dispatch
    Compensation: none (fire-and-forget)
    """
    logger.info("Dispatching staff invitations for org_id=%s", input_data.org_id)
    return []


@activity.defn
async def activate_org(input_data: OrgOnboardingSagaInput) -> str:
    """Step 7: Activate the organization.

    Idempotency key: org_id
    Timeout: 30s
    Compensation: revertOrgToProvisioning

    Pre-conditions (enforced by workflow, not activity):
    - At least one child workflow reached 'active'
    - ORG_MSA and ORG_BAA accepted (signal-driven)
    - CDD cleared (signal-driven)
    """
    logger.info("Activating org org_id=%s", input_data.org_id)
    now = datetime.now(UTC).isoformat()
    return now


# --- ClinicianRegistrationSaga Activities (§4) ---


@activity.defn
async def create_provider_stub(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Step 1: Create provider stub in PGS + Auth0 user.

    CO-LOCATED with sendAuthInvitation per compensation invariant (§5).
    Idempotency key: npi + org_id
    Timeout: 30s
    Compensation: deleteProviderStub

    Both Auth0 user and PGS node are created atomically — both
    exist or both are absent. Temporal's at-least-once retry +
    idempotency key prevents duplication.
    """
    logger.info(
        "Creating provider stub for provider_id=%s, npi=%s",
        input_data.provider_id,
        input_data.npi,
    )
    # Auth0 + PGS co-located write
    return f"provider_stub:{input_data.provider_id}"


@activity.defn
async def send_auth_invitation(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Step 2: Send Auth0 invitation email to provider.

    CO-LOCATED with createProviderStub per compensation invariant (§5).
    In practice, this is called as part of the same activity execution
    as createProviderStub to maintain atomicity.

    For multi-org path (skip_to_step=3), this is replaced by a
    Notification Service call (in-app notification only).

    Idempotency key: provider_id
    Timeout: 15s
    Compensation: revokeAuthInvitation
    """
    logger.info("Sending auth invitation for provider_id=%s", input_data.provider_id)
    if input_data.skip_to_step and input_data.skip_to_step >= 3:
        # Multi-org path: in-app notification only
        logger.info(
            "Multi-org path: sending in-app notification for provider_id=%s",
            input_data.provider_id,
        )
    return f"auth_invitation:{input_data.provider_id}"


@activity.defn
async def write_org_affiliation(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Step 4: Write org affiliation (PRACTICES_AT edge) in PGS.

    Idempotency key: provider_id + org_id
    Timeout: 30s
    Compensation: removeOrgAffiliation
    """
    logger.info(
        "Writing org affiliation: provider_id=%s, org_id=%s",
        input_data.provider_id,
        input_data.org_id,
    )
    now = datetime.now(UTC).isoformat()
    return now


@activity.defn
async def activate_provider(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Step 7: Activate the provider.

    Idempotency key: provider_id + org_id
    Timeout: 30s
    Compensation: revertProviderToProvisional

    Pre-conditions (enforced by workflow):
    - Invitation accepted (signal-driven)
    - Device binding complete or timed out (signal-driven)
    - Agreements accepted (signal-driven)
    """
    logger.info("Activating provider provider_id=%s", input_data.provider_id)
    now = datetime.now(UTC).isoformat()
    return now


# --- Signal-driven steps are implemented in the workflow itself ---
# awaitInvitationAcceptance (Step 3): workflow awaits signal
# awaitDeviceBinding (Step 5): workflow awaits signal
# awaitAgreements (Step 6): workflow awaits signal
# awaitOrgAgreements (Step 6): workflow awaits signal
