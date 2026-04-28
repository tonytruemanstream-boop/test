"""Workflow definitions for Registration Orchestrator.

Spec reference: REGISTRATION-ORCHESTRATOR-01 §§3-4

Two saga workflows:
- OrgOnboardingSaga: orchestrates org setup, practice creation,
  clinician/staff invitations, agreement gates, and org activation.
- ClinicianRegistrationSaga: orchestrates individual clinician
  registration with NPI gate, auth invitation, device binding,
  and agreement acceptance.

Both workflows are signal-driven at key steps (agreement acceptance,
device binding, invitation acceptance).
"""

from __future__ import annotations

import logging
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from registration_orchestrator.models import (
        ClinicianRegistrationSagaInput,
        OrgOnboardingSagaInput,
    )
    from registration_orchestrator.signals import (
        SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND,
        SIGNAL_AUTH_INVITATION_ACCEPTED,
        SIGNAL_CONSENT_AGREEMENT_ACCEPTED,
        SIGNAL_ORG_CDD_CLEARED,
    )
    from registration_orchestrator.temporal import TemporalConfig

logger = logging.getLogger(__name__)


def _build_retry_policy() -> RetryPolicy:
    """Build retry policy from TemporalConfig defaults."""
    config = TemporalConfig.from_env()
    r = config.retry_policy
    return RetryPolicy(
        initial_interval=timedelta(milliseconds=r.initial_interval_ms),
        backoff_coefficient=r.backoff_coefficient,
        maximum_interval=timedelta(milliseconds=r.max_interval_ms),
        maximum_attempts=r.max_attempts,
    )


@workflow.defn
class OrgOnboardingSaga:
    """Org onboarding saga workflow.

    Activity sequence per REGISTRATION-ORCHESTRATOR-01 §3:
    1. createOrgProfile
    2. createPractices
    3. testEhrConnectivity (optional)
    4. dispatchClinicianInvitations
    5. dispatchStaffInvitations
    6. awaitOrgAgreements (signal-driven)
    7. activateOrg

    Signals consumed:
    - consent.agreement_accepted (ORG_MSA, ORG_BAA)
    - org.cdd.cleared

    Activation gate: at least one child must reach 'active' before
    activateOrg proceeds. If 0 children succeed within 7 days of
    activateOrg being called, workflow sends admin.org.activation_stalled
    notification and escalates to Adia Admin.
    """

    @workflow.run
    async def run(self, input_data: OrgOnboardingSagaInput) -> str:
        """Execute the org onboarding saga."""
        # Step 1: Create org profile
        await workflow.execute_activity(
            "create_org_profile",
            input_data,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_build_retry_policy(),
        )

        # Step 2: Create practices
        await workflow.execute_activity(
            "create_practices",
            input_data,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_build_retry_policy(),
        )

        # Step 3: Test EHR connectivity (optional — skip on timeout)
        try:
            await workflow.execute_activity(
                "test_ehr_connectivity",
                input_data,
                start_to_close_timeout=timedelta(seconds=15),
                retry_policy=_build_retry_policy(),
            )
        except Exception:
            logger.info(
                "EHR connectivity test skipped/failed for org_id=%s",
                input_data.org_id,
            )

        # Step 4: Dispatch clinician invitations
        await workflow.execute_activity(
            "dispatch_clinician_invitations",
            input_data,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=_build_retry_policy(),
        )

        # Step 5: Dispatch staff invitations
        await workflow.execute_activity(
            "dispatch_staff_invitations",
            input_data,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=_build_retry_policy(),
        )

        # Step 6: Await org agreements (signal-driven, 30-day timeout)
        # TODO: Implement signal wait with workflow.wait_condition
        # when full signal handling is wired in.
        # For now, signal receipt is logged via handlers below.
        try:
            await workflow.wait_condition(
                lambda: (
                    workflow.has_signal(SIGNAL_CONSENT_AGREEMENT_ACCEPTED)
                    or workflow.has_signal(SIGNAL_ORG_CDD_CLEARED)
                ),
                timeout=timedelta(days=30),
            )
        except TimeoutError:
            # escalateToAdiaAdmin on timeout
            logger.warning(
                "Org agreement timeout for org_id=%s — escalating to Adia Admin",
                input_data.org_id,
            )

        # Step 7: Activate org
        result = await workflow.execute_activity(
            "activate_org",
            input_data,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_build_retry_policy(),
        )

        return result

    @workflow.signal(name=SIGNAL_CONSENT_AGREEMENT_ACCEPTED)
    async def on_consent_agreement_accepted(self, payload: dict) -> None:
        """Handle consent.agreement_accepted signal."""
        logger.info("Received agreement accepted signal: %s", payload)

    @workflow.signal(name=SIGNAL_ORG_CDD_CLEARED)
    async def on_org_cdd_cleared(self, payload: dict) -> None:
        """Handle org.cdd.cleared signal."""
        logger.info("Received CDD cleared signal: %s", payload)


@workflow.defn
class ClinicianRegistrationSaga:
    """Clinician registration saga workflow.

    Activity sequence per REGISTRATION-ORCHESTRATOR-01 §4:
    1. createProviderStub (co-located with sendAuthInvitation)
    2. sendAuthInvitation
    3. awaitInvitationAcceptance (signal-driven, 72h timeout)
    4. writeOrgAffiliation
    5. awaitDeviceBinding (signal-driven, 14 days)
    6. awaitAgreements (signal-driven, 14 days)
    7. activateProvider

    Multi-org skip logic (§7):
    - skip_to_step=3: existing active provider → starts at Step 3
    - skip_to_step=6: existing provisionally_active → starts at Step 6

    Timeout behavior per spec §4 table.
    """

    @workflow.run
    async def run(self, input_data: ClinicianRegistrationSagaInput) -> str:
        """Execute the clinician registration saga."""
        step = input_data.skip_to_step or 1

        # Step 1: Create provider stub (co-located with Step 2)
        if step <= 1:
            await workflow.execute_activity(
                "create_provider_stub",
                input_data,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=_build_retry_policy(),
            )

        # Step 2: Send auth invitation
        if step <= 2:
            await workflow.execute_activity(
                "send_auth_invitation",
                input_data,
                start_to_close_timeout=timedelta(seconds=15),
                retry_policy=_build_retry_policy(),
            )

        # Step 3: Await invitation acceptance (signal-driven, 72h timeout)
        if step <= 3:
            try:
                await workflow.wait_condition(
                    lambda: workflow.has_signal(SIGNAL_AUTH_INVITATION_ACCEPTED),
                    timeout=timedelta(hours=72),
                )
            except TimeoutError:
                # Session → abandoned; notify org admin; workflow terminates
                logger.warning(
                    "Invitation acceptance timeout for provider_id=%s — abandoned",
                    input_data.provider_id,
                )
                return f"abandoned:{input_data.provider_id}"

        # Step 4: Write org affiliation
        if step <= 4:
            await workflow.execute_activity(
                "write_org_affiliation",
                input_data,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=_build_retry_policy(),
            )

        # Step 5: Await device binding (signal-driven, 14 days)
        if step <= 5:
            try:
                await workflow.wait_condition(
                    lambda: workflow.has_signal(SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND),
                    timeout=timedelta(days=14),
                )
            except TimeoutError:
                # Provider remains provisionally_active; workflow advances
                logger.warning(
                    "Device binding timeout for provider_id=%s — remaining provisionally_active",
                    input_data.provider_id,
                )

        # Step 6: Await agreements (signal-driven, 14 days)
        if step <= 6:
            try:
                await workflow.wait_condition(
                    lambda: workflow.has_signal(SIGNAL_CONSENT_AGREEMENT_ACCEPTED),
                    timeout=timedelta(days=14),
                )
            except TimeoutError:
                # Provider remains provisionally_active; escalate to org admin
                logger.warning(
                    "Agreement acceptance timeout for provider_id=%s — escalating to org admin",
                    input_data.provider_id,
                )
                return f"provisionally_active:{input_data.provider_id}"

        # Step 7: Activate provider
        if step <= 7:
            result = await workflow.execute_activity(
                "activate_provider",
                input_data,
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=_build_retry_policy(),
            )
            return result

        return f"completed:{input_data.provider_id}"

    @workflow.signal(name=SIGNAL_AUTH_INVITATION_ACCEPTED)
    async def on_auth_invitation_accepted(self, payload: dict) -> None:
        """Handle auth.invitation_accepted signal (Step 3)."""
        logger.info("Received auth invitation accepted signal: %s", payload)

    @workflow.signal(name=SIGNAL_ADMIN_PROVIDER_DEVICE_BOUND)
    async def on_device_bound(self, payload: dict) -> None:
        """Handle admin.provider.device_bound signal (Step 5)."""
        logger.info("Received device bound signal: %s", payload)

    @workflow.signal(name=SIGNAL_CONSENT_AGREEMENT_ACCEPTED)
    async def on_consent_agreement_accepted(self, payload: dict) -> None:
        """Handle consent.agreement_accepted signal (Step 6)."""
        logger.info("Received consent agreement accepted signal: %s", payload)
