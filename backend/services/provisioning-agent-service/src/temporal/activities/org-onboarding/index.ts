/**
 * Activity implementations for OrgOnboardingSaga.
 * Each activity wraps an existing ProvisioningService method with idempotency
 * guarantees and timeout enforcement per PRD §3.
 *
 * Activities are co-located in the provisioning-service Temporal worker.
 * Source: REGISTRATION-ORCHESTRATOR-01 §3, §5, §6
 */

import type {
  OrgOnboardingSagaInput,
  PractitionerInvite,
  StaffInvite,
  EhrConfig,
  ActivityResult,
  OrgOnboardingCompletePayload,
  BulkJobProgressPayload,
  ProviderInvitedPayload,
  AgreementType,
} from '../../shared/types';

// ─── Step 1: createOrgProfile ─────────────────────────────────────────

export interface CreateOrgProfileInput {
  org_id: string;
  initiated_by: string;
  wizard_session_id: string;
}

/**
 * Creates the org profile node in the Property Graph Store (PGS).
 * Idempotency key: org_id
 * Timeout: 30s
 */
export async function createOrgProfile(
  input: CreateOrgProfileInput,
): Promise<ActivityResult<{ org_id: string; profile_created: boolean }>> {
  // TODO: Integrate with ProvisioningService.createOrgProfile()
  // The activity must be idempotent — re-creating with the same org_id
  // should return success without side effects.
  return {
    success: true,
    data: { org_id: input.org_id, profile_created: true },
  };
}

// ─── Step 2: createPractices ──────────────────────────────────────────

export interface CreatePracticesInput {
  org_id: string;
  practices: Array<{
    practice_npi: string;
    name: string;
    address?: string;
  }>;
}

/**
 * Creates practice nodes in PGS for the organization.
 * Idempotency key: org_id + practice_npi (per practice)
 * Timeout: 30s
 */
export async function createPractices(
  input: CreatePracticesInput,
): Promise<ActivityResult<{ practice_ids: string[] }>> {
  // TODO: Integrate with ProvisioningService.createPractices()
  // Each practice creation uses org_id + practice_npi as idempotency key.
  return {
    success: true,
    data: { practice_ids: input.practices.map(() => `practice-${Date.now()}`) },
  };
}

// ─── Step 3: testEhrConnectivity (optional) ──────────────────────────

export interface TestEhrConnectivityInput {
  org_id: string;
  ehr_config: EhrConfig;
}

/**
 * Tests EHR connectivity for the organization.
 * Optional step — skip on timeout, no compensation.
 * Idempotency key: org_id + ehr_type
 * Timeout: 15s
 */
export async function testEhrConnectivity(
  input: TestEhrConnectivityInput,
): Promise<ActivityResult<{ connected: boolean }>> {
  // TODO: Integrate with ProvisioningService.testEhrConnectivity()
  // This is optional — on timeout, the workflow proceeds without EHR setup.
  // No compensation needed for this step.
  return {
    success: true,
    data: { connected: true },
  };
}

// ─── Step 4: dispatchClinicianInvitations ─────────────────────────────

export interface DispatchClinicianInvitationsInput {
  org_id: string;
  clinicians: PractitionerInvite[];
  initiated_by: string;
}

/**
 * Dispatches clinician invitations — spawns one ClinicianRegistrationSaga
 * child workflow per invited clinician.
 * Idempotency key: npi + org_id (per child)
 * Timeout: 60s dispatch
 *
 * NOTE: The actual child workflow spawning happens in the workflow code,
 * not in this activity. This activity prepares the dispatch data and
 * validates inputs. The workflow layer handles child workflow creation.
 */
export async function dispatchClinicianInvitations(
  input: DispatchClinicianInvitationsInput,
): Promise<ActivityResult<{ dispatched_count: number; clinician_ids: string[] }>> {
  // TODO: Integrate with ProvisioningService.inviteClinician() for each clinician.
  // The activity validates and prepares the dispatch. Child workflow
  // spawning is handled by the workflow orchestrator.
  return {
    success: true,
    data: {
      dispatched_count: input.clinicians.length,
      clinician_ids: input.clinicians.map((c) => c.provider_id || `pending-${c.npi}`),
    },
  };
}

// ─── Step 5: dispatchStaffInvitations ─────────────────────────────────

export interface DispatchStaffInvitationsInput {
  org_id: string;
  staff: StaffInvite[];
}

/**
 * Dispatches staff invitations (fire-and-forget).
 * Idempotency key: email + org_id (per staff)
 * Timeout: 60s dispatch
 *
 * Staff invitations are fire-and-forget — no child workflow tracking.
 */
export async function dispatchStaffInvitations(
  input: DispatchStaffInvitationsInput,
): Promise<ActivityResult<{ dispatched_count: number }>> {
  // TODO: Integrate with ProvisioningService.dispatchStaffInvitations()
  return {
    success: true,
    data: { dispatched_count: input.staff.length },
  };
}

// ─── Step 6: awaitOrgAgreements (signal-driven) ──────────────────────

// This step is signal-driven within the workflow; no separate activity.
// The workflow awaits signals directly. See workflow implementation.

// ─── Step 7: activateOrg ──────────────────────────────────────────────

export interface ActivateOrgInput {
  org_id: string;
}

/**
 * Activates the organization, transitioning it from provisioning to active.
 * Idempotency key: org_id
 * Timeout: 30s
 */
export async function activateOrg(
  input: ActivateOrgInput,
): Promise<ActivityResult<OrgOnboardingCompletePayload>> {
  // TODO: Integrate with ProvisioningService.activateOrg()
  return {
    success: true,
    data: {
      org_id: input.org_id,
      practice_ids: [],
      provider_invites_sent: 0,
      staff_invites_sent: 0,
    },
  };
}

// ─── Escalation Activity ──────────────────────────────────────────────

export interface EscalateToAdiaAdminInput {
  org_id: string;
  reason: string;
  details?: string;
}

/**
 * Escalates to Adia Admin when agreements are not accepted within timeout.
 * Used as compensation for awaitOrgAgreements timeout.
 */
export async function escalateToAdiaAdmin(
  input: EscalateToAdiaAdminInput,
): Promise<ActivityResult<{ escalated: boolean }>> {
  // TODO: Integrate with notification service to alert Adia admins.
  return {
    success: true,
    data: { escalated: true },
  };
}

/**
 * Sends an activation_stalled notification when 0 children succeed within
 * 7 days of activateOrg being called.
 */
export interface NotifyActivationStalledInput {
  org_id: string;
  reason: string;
  days_elapsed: number;
}

export async function notifyActivationStalled(
  input: NotifyActivationStalledInput,
): Promise<ActivityResult<{ notified: boolean }>> {
  // TODO: Integrate with notification service to emit admin.org.activation_stalled
  return {
    success: true,
    data: { notified: true },
  };
}
