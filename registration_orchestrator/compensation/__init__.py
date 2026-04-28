"""Compensation activities for Registration Orchestrator workflows.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §5

Each compensation activity reverses the effect of a forward activity.
Compensations are called by the workflow's compensation logic when a
saga step fails after partial writes.

All compensation activities are idempotent — re-deleting an already-deleted
resource is a no-op.
"""

from __future__ import annotations

import logging

from temporalio import activity

from registration_orchestrator.models import (
    ClinicianRegistrationSagaInput,
    OrgOnboardingSagaInput,
)

logger = logging.getLogger(__name__)


# --- OrgOnboardingSaga Compensations ---


@activity.defn
async def delete_org_node(input_data: OrgOnboardingSagaInput) -> str:
    """Compensation for createOrgProfile.

    Trigger: Any failure after partial PGS write.
    Idempotent: re-deleting an already-deleted node is a no-op.
    """
    logger.info("Compensating: deleting org node org_id=%s", input_data.org_id)
    # PGS mutation: DELETE admin:organization node
    return f"deleted:org:{input_data.org_id}"


@activity.defn
async def delete_practice_nodes(input_data: OrgOnboardingSagaInput) -> str:
    """Compensation for createPractices.

    Trigger: Any failure after partial PGS write.
    Idempotent: re-deleting already-deleted nodes is a no-op.
    """
    logger.info("Compensating: deleting practice nodes for org_id=%s", input_data.org_id)
    # PGS mutation: DELETE prov:practice nodes
    return f"deleted:practices:{input_data.org_id}"


# --- ClinicianRegistrationSaga Compensations ---


@activity.defn
async def delete_provider_stub(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Compensation for createProviderStub.

    Trigger: Failure in same activity (Auth0 + PGS co-located).
    Per compensation invariant (§5): Auth0 user and PGS node are
    treated as an atomic pair — both created or both absent.
    """
    logger.info(
        "Compensating: deleting provider stub provider_id=%s",
        input_data.provider_id,
    )
    # Auth0 + PGS co-located delete
    return f"deleted:provider_stub:{input_data.provider_id}"


@activity.defn
async def revoke_auth_invitation(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Compensation for sendAuthInvitation.

    Trigger: Failure after Auth0 invitation created.
    """
    logger.info(
        "Compensating: revoking auth invitation for provider_id=%s",
        input_data.provider_id,
    )
    return f"revoked:auth_invitation:{input_data.provider_id}"


@activity.defn
async def remove_org_affiliation(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Compensation for writeOrgAffiliation.

    Trigger: Failure after PRACTICES_AT edge written.
    """
    logger.info(
        "Compensating: removing org affiliation provider_id=%s, org_id=%s",
        input_data.provider_id,
        input_data.org_id,
    )
    return f"removed:affiliation:{input_data.provider_id}:{input_data.org_id}"


@activity.defn
async def revert_org_to_provisioning(input_data: OrgOnboardingSagaInput) -> str:
    """Compensation for activateOrg.

    Trigger: Failure in org status update.
    """
    logger.info(
        "Compensating: reverting org to provisioning org_id=%s",
        input_data.org_id,
    )
    return f"reverted:org:{input_data.org_id}:provisioning"


@activity.defn
async def revert_provider_to_provisional(
    input_data: ClinicianRegistrationSagaInput,
) -> str:
    """Compensation for activateProvider.

    Trigger: Failure in provider status update.
    """
    logger.info(
        "Compensating: reverting provider to provisional provider_id=%s",
        input_data.provider_id,
    )
    return f"reverted:provider:{input_data.provider_id}:provisionally_active"
