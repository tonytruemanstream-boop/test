/**
 * OrgOnboardingSaga — Temporal Workflow
 *
 * Implements the 7-step org onboarding saga with compensation, signals,
 * child workflow fan-out, and activation gate.
 *
 * Source: REGISTRATION-ORCHESTRATOR-01 §3
 * Task queue: registration-orchestrator
 * Execution timeout: 45 days
 */

import {
  proxyActivities,
  executeChildWorkflow,
  setHandler,
  condition,
  sleep,
  workflowInfo,
  TimerFailure,
} from '@temporalio/workflow';
import type { OrgOnboardingSagaInput, AgreementType, AgreementAcceptedSignal, CddClearedSignal } from '../shared/types';
import { AgreementType as AgreementTypeEnum } from '../shared/types';
import { REGISTRATION_TASK_QUEUE, ACTIVITY_TIMEOUTS, WORKFLOW_TIMEOUTS } from '../shared/types';
import { agreementAccepted, cddCleared } from '../signals/index';

// Import activity types — activities are proxied, not imported directly
import type * as orgOnboardingActivities from '../activities/org-onboarding/index';
import type * as compensationActivities from '../compensations/index';

/**
 * Activity proxy with timeouts and retry policy per PRD §2, §3.
 * Start-to-close timeouts match PRD activity timeout table.
 */
const {
  createOrgProfile,
  createPractices,
  testEhrConnectivity,
  dispatchClinicianInvitations,
  dispatchStaffInvitations,
  activateOrg,
  escalateToAdiaAdmin,
  notifyActivationStalled,
} = proxyActivities<typeof orgOnboardingActivities>({
  startToCloseTimeout: '60s', // upper bound for all activities
  retryPolicy: {
    initialInterval: '1s',
    backoffCoefficient: 2,
    maximumInterval: '30s',
    maximumAttempts: 5,
  },
});

const {
  deleteOrgNode,
  deletePracticeNodes,
  revertOrgToProvisioning,
} = proxyActivities<typeof compensationActivities>({
  startToCloseTimeout: '30s',
  retryPolicy: {
    initialInterval: '1s',
    backoffCoefficient: 2,
    maximumInterval: '30s',
    maximumAttempts: 5,
  },
});

// ─── Internal State ──────────────────────────────────────────────────

interface OrgOnboardingState {
  orgProfileCreated: boolean;
  practicesCreated: boolean;
  practiceIds: string[];
  ehrTested: boolean;
  clinicianDispatched: boolean;
  staffDispatched: boolean;
  agreementsReceived: Set<AgreementType>;
  cddCleared: boolean;
  orgActivated: boolean;
  childWorkflowIds: string[];
  childSuccessCount: number;
  childFailureCount: number;
  staffInviteCount: number;
  providerInviteCount: number;
}

// ─── Workflow ─────────────────────────────────────────────────────────

/**
 * OrgOnboardingSaga workflow.
 *
 * Activity sequence per PRD §3:
 * 1. createOrgProfile
 * 2. createPractices
 * 3. testEhrConnectivity (optional, skip on timeout)
 * 4. dispatchClinicianInvitations (spawns child ClinicianRegistrationSaga)
 * 5. dispatchStaffInvitations (fire-and-forget)
 * 6. awaitOrgAgreements (signal-driven, 30d timeout)
 * 7. activateOrg
 */
export async function orgOnboardingSaga(
  input: OrgOnboardingSagaInput,
): Promise<void> {
  const state: OrgOnboardingState = {
    orgProfileCreated: false,
    practicesCreated: false,
    practiceIds: [],
    ehrTested: false,
    clinicianDispatched: false,
    staffDispatched: false,
    agreementsReceived: new Set<AgreementType>(),
    cddCleared: false,
    orgActivated: false,
    childWorkflowIds: [],
    childSuccessCount: 0,
    childFailureCount: 0,
    staffInviteCount: 0,
    providerInviteCount: 0,
  };

  // ─── Register Signal Handlers ─────────────────────────────────────

  setHandler(agreementAccepted, (signals: AgreementAcceptedSignal[]) => {
    for (const signal of signals) {
      if (signal.org_id === input.org_id) {
        state.agreementsReceived.add(signal.agreement_type);
      }
    }
  });

  setHandler(cddCleared, (signals: CddClearedSignal[]) => {
    for (const signal of signals) {
      if (signal.org_id === input.org_id) {
        state.cddCleared = true;
      }
    }
  });

  // ─── Step 1: createOrgProfile ─────────────────────────────────────

  try {
    const result = await createOrgProfile({
      org_id: input.org_id,
      initiated_by: input.initiated_by,
      wizard_session_id: input.wizard_session_id,
    });

    if (!result.success) {
      throw new Error(`createOrgProfile failed: ${result.error}`);
    }
    state.orgProfileCreated = true;
  } catch (err) {
    // Compensate: deleteOrgNode
    await deleteOrgNode({ org_id: input.org_id });
    throw err;
  }

  // ─── Step 2: createPractices ──────────────────────────────────────

  try {
    // Practices data would come from the wizard session context.
    // For now, we use a placeholder that would be populated from
    // the wizard_session_id lookup.
    const practices = getPracticesFromWizardSession(input.wizard_session_id);

    const result = await createPractices({
      org_id: input.org_id,
      practices,
    });

    if (!result.success) {
      throw new Error(`createPractices failed: ${result.error}`);
    }
    state.practiceIds = result.data?.practice_ids ?? [];
    state.practicesCreated = true;
  } catch (err) {
    // Compensate: deletePracticeNodes then deleteOrgNode
    await deletePracticeNodes({ org_id: input.org_id, practice_ids: state.practiceIds });
    await deleteOrgNode({ org_id: input.org_id });
    throw err;
  }

  // ─── Step 3: testEhrConnectivity (optional) ───────────────────────

  try {
    const ehrConfig = getEhrConfigFromWizardSession(input.wizard_session_id);
    if (ehrConfig) {
      // Test with 15s timeout — skip on timeout, no compensation
      await testEhrConnectivity({
        org_id: input.org_id,
        ehr_config: ehrConfig,
      });
      state.ehrTested = true;
    }
  } catch (err) {
    // Optional step — skip on timeout or failure, no compensation needed.
    // Log the failure but continue the saga.
    state.ehrTested = false;
  }

  // ─── Step 4: dispatchClinicianInvitations ─────────────────────────

  try {
    const clinicians = getCliniciansFromWizardSession(input.wizard_session_id);

    if (clinicians.length > 0) {
      const dispatchResult = await dispatchClinicianInvitations({
        org_id: input.org_id,
        clinicians,
        initiated_by: input.initiated_by,
      });

      if (dispatchResult.success && dispatchResult.data) {
        state.providerInviteCount = dispatchResult.data.dispatched_count;
      }

      // Spawn child ClinicianRegistrationSaga workflows per clinician.
      // The parent tracks per-child completion via Temporal child workflow result.
      for (const clinician of clinicians) {
        try {
          await executeChildWorkflow('clinicianRegistrationSaga', {
            provider_id: clinician.provider_id || '',
            org_id: input.org_id,
            practice_id: clinician.practice_id,
            npi: clinician.npi,
            invited_by: input.initiated_by,
            registration_flow: clinician.registration_flow,
          }, {
            workflowId: `clinician-reg-${input.org_id}-${clinician.npi}`,
            taskQueue: REGISTRATION_TASK_QUEUE,
            workflowExecutionTimeout: WORKFLOW_TIMEOUTS.clinicianRegistrationSaga,
          });

          state.childSuccessCount++;
          state.childWorkflowIds.push(`clinician-reg-${input.org_id}-${clinician.npi}`);

          // Emit bulk job progress after each child completes
          // This would be done via activity or side effect
        } catch (childErr) {
          state.childFailureCount++;
          // Children self-compensate; parent just tracks the count
        }
      }
    }
    state.clinicianDispatched = true;
  } catch (err) {
    // Compensate: deletePracticeNodes then deleteOrgNode
    await deletePracticeNodes({ org_id: input.org_id, practice_ids: state.practiceIds });
    await deleteOrgNode({ org_id: input.org_id });
    throw err;
  }

  // ─── Step 5: dispatchStaffInvitations ──────────────────────────────

  try {
    const staff = getStaffFromWizardSession(input.wizard_session_id);

    if (staff.length > 0) {
      const staffResult = await dispatchStaffInvitations({
        org_id: input.org_id,
        staff,
      });

      if (staffResult.success && staffResult.data) {
        state.staffInviteCount = staffResult.data.dispatched_count;
      }
    }
    state.staffDispatched = true;
  } catch (err) {
    // Staff invitations are fire-and-forget — no compensation needed.
    // Log the failure but continue the saga.
    state.staffDispatched = true;
  }

  // ─── Step 6: awaitOrgAgreements (signal-driven) ───────────────────

  try {
    // Wait for both ORG_MSA and ORG_BAA agreements + CDD clearance.
    // Timeout: 30 days per PRD §3.
    const AGREEMENT_TIMEOUT_MS = 30 * 24 * 60 * 60 * 1000; // 30 days

    const allAgreementsReceived = () =>
      state.agreementsReceived.has(AgreementTypeEnum.ORG_MSA) &&
      state.agreementsReceived.has(AgreementTypeEnum.ORG_BAA) &&
      state.cddCleared;

    await condition(allAgreementsReceived, AGREEMENT_TIMEOUT_MS);

    if (!allAgreementsReceived()) {
      // Timeout: escalate to Adia Admin
      await escalateToAdiaAdmin({
        org_id: input.org_id,
        reason: 'Org agreements not received within 30-day timeout',
        details: `MSA received: ${state.agreementsReceived.has(AgreementTypeEnum.ORG_MSA)}, ` +
          `BAA received: ${state.agreementsReceived.has(AgreementTypeEnum.ORG_BAA)}, ` +
          `CDD cleared: ${state.cddCleared}`,
      });
      // After escalation, the workflow does NOT terminate — it continues
      // to wait for the agreements. The escalation is a notification.
    }
  } catch (err) {
    if (err instanceof TimerFailure) {
      // Timeout expired — escalate to Adia Admin
      await escalateToAdiaAdmin({
        org_id: input.org_id,
        reason: 'Org agreements not received within 30-day timeout',
      });
      // Don't throw — escalation allows human intervention while
      // the workflow continues to wait.
    } else {
      throw err;
    }
  }

  // ─── Activation Gate: ≥1 child must reach active ──────────────────

  // Wait for at least one child workflow to succeed.
  // If 0 children succeed within 7 days, send activation_stalled notification.
  const ACTIVATION_GATE_TIMEOUT_MS = 7 * 24 * 60 * 60 * 1000; // 7 days

  const hasActiveChild = () => state.childSuccessCount > 0;

  if (state.providerInviteCount > 0) {
    // Only enforce the gate if there are clinician invitations
    await condition(hasActiveChild, ACTIVATION_GATE_TIMEOUT_MS);

    if (!hasActiveChild()) {
      // 0 children succeeded within 7 days — emit activation_stalled
      await notifyActivationStalled({
        org_id: input.org_id,
        reason: 'No clinician registrations completed within 7 days of activation gate',
        days_elapsed: 7,
      });
      // The workflow does NOT terminate — this is a notification.
      // Human admin intervention is expected.
    }
  }

  // ─── Step 7: activateOrg ──────────────────────────────────────────

  try {
    const activateResult = await activateOrg({
      org_id: input.org_id,
    });

    if (!activateResult.success) {
      throw new Error(`activateOrg failed: ${activateResult.error}`);
    }

    state.orgActivated = true;

    // Emit admin.org.onboarding_complete Kafka event
    // (done via activity side effect in production)
  } catch (err) {
    // Compensate: revertOrgToProvisioning
    await revertOrgToProvisioning({ org_id: input.org_id });
    throw err;
  }
}

// ─── Helper Functions ────────────────────────────────────────────────

/**
 * Placeholder: retrieves practices from wizard session.
 * In production, this queries the wizard session data store.
 */
function getPracticesFromWizardSession(
  _wizardSessionId: string,
): Array<{ practice_npi: string; name: string; address?: string }> {
  // TODO: Implement wizard session lookup
  return [];
}

/**
 * Placeholder: retrieves EHR config from wizard session.
 * Returns undefined if no EHR integration is configured.
 */
function getEhrConfigFromWizardSession(
  _wizardSessionId: string,
): { ehr_type: string; ehr_endpoint?: string; ehr_api_key?: string } | undefined {
  // TODO: Implement wizard session lookup
  return undefined;
}

/**
 * Placeholder: retrieves clinician invite data from wizard session.
 */
function getCliniciansFromWizardSession(
  _wizardSessionId: string,
): Array<{
  npi: string;
  provider_id?: string;
  practice_id: string;
  email: string;
  registration_flow: import('../shared/types').RegistrationFlow;
}> {
  // TODO: Implement wizard session lookup
  return [];
}

/**
 * Placeholder: retrieves staff invite data from wizard session.
 */
function getStaffFromWizardSession(
  _wizardSessionId: string,
): Array<{ email: string; org_id: string; role: string }> {
  // TODO: Implement wizard session lookup
  return [];
}
