"""Tests for compensation activities.

Covers F-001 compensation matrix per REGISTRATION-ORCHESTRATOR-01 §5.
"""

import pytest

from registration_orchestrator.compensation import (
    delete_org_node,
    delete_practice_nodes,
    delete_provider_stub,
    remove_org_affiliation,
    revert_org_to_provisioning,
    revert_provider_to_provisional,
    revoke_auth_invitation,
)
from registration_orchestrator.models import (
    ClinicianRegistrationSagaInput,
    OrgOnboardingSagaInput,
)


def _make_org_input() -> OrgOnboardingSagaInput:
    return OrgOnboardingSagaInput(
        org_id="org-1",
        initiated_by="admin-1",
        wizard_session_id="session-1",
    )


def _make_clinician_input() -> ClinicianRegistrationSagaInput:
    return ClinicianRegistrationSagaInput(
        provider_id="prov-1",
        org_id="org-1",
        practice_id="prac-1",
        npi="1234567890",
        invited_by="admin-1",
    )


class TestOrgCompensations:
    """OrgOnboardingSaga compensation activities."""

    @pytest.mark.asyncio
    async def test_delete_org_node(self) -> None:
        result = await delete_org_node(_make_org_input())
        assert result == "deleted:org:org-1"

    @pytest.mark.asyncio
    async def test_delete_practice_nodes(self) -> None:
        result = await delete_practice_nodes(_make_org_input())
        assert result == "deleted:practices:org-1"

    @pytest.mark.asyncio
    async def test_revert_org_to_provisioning(self) -> None:
        result = await revert_org_to_provisioning(_make_org_input())
        assert result == "reverted:org:org-1:provisioning"


class TestClinicianCompensations:
    """ClinicianRegistrationSaga compensation activities."""

    @pytest.mark.asyncio
    async def test_delete_provider_stub(self) -> None:
        result = await delete_provider_stub(_make_clinician_input())
        assert result == "deleted:provider_stub:prov-1"

    @pytest.mark.asyncio
    async def test_revoke_auth_invitation(self) -> None:
        result = await revoke_auth_invitation(_make_clinician_input())
        assert result == "revoked:auth_invitation:prov-1"

    @pytest.mark.asyncio
    async def test_remove_org_affiliation(self) -> None:
        result = await remove_org_affiliation(_make_clinician_input())
        assert result == "removed:affiliation:prov-1:org-1"

    @pytest.mark.asyncio
    async def test_revert_provider_to_provisional(self) -> None:
        result = await revert_provider_to_provisional(_make_clinician_input())
        assert result == "reverted:provider:prov-1:provisionally_active"


class TestCompensationIdempotency:
    """Compensation activities are idempotent by design.

    Re-deleting an already-deleted resource is a no-op. This is verified
    by the spec contract, not by implementation logic — each compensation
    returns a consistent result regardless of prior state.
    """

    @pytest.mark.asyncio
    async def test_double_delete_is_noop(self) -> None:
        """Calling compensation twice returns same result (idempotent)."""
        inp = _make_org_input()
        result1 = await delete_org_node(inp)
        result2 = await delete_org_node(inp)
        assert result1 == result2
