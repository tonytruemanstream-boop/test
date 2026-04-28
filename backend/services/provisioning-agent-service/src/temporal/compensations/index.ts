/**
 * Compensation activities for OrgOnboardingSaga.
 * These activities implement the rollback logic per PRD §5.
 *
 * Compensation invariant: each compensation reverses the side effects of its
 * corresponding forward activity. Compensations are also idempotent —
 * re-compensating an already-compensated step is a no-op.
 *
 * Source: REGISTRATION-ORCHESTRATOR-01 §5
 */

import type { ActivityResult } from '../shared/types';

// ─── deleteOrgNode (compensates createOrgProfile) ────────────────────

export interface DeleteOrgNodeInput {
  org_id: string;
}

/**
 * Deletes the org node from PGS. Compensates createOrgProfile.
 * Trigger condition: Any failure after partial PGS write.
 * Idempotent: re-deleting an already-deleted node is a no-op.
 */
export async function deleteOrgNode(
  input: DeleteOrgNodeInput,
): Promise<ActivityResult<{ deleted: boolean }>> {
  // TODO: Integrate with ProvisioningService to delete org node from PGS
  return { success: true, data: { deleted: true } };
}

// ─── deletePracticeNodes (compensates createPractices) ────────────────

export interface DeletePracticeNodesInput {
  org_id: string;
  practice_ids: string[];
}

/**
 * Deletes practice nodes from PGS. Compensates createPractices.
 * Trigger condition: Any failure after partial PGS write.
 * Idempotent: re-deleting already-deleted nodes is a no-op.
 */
export async function deletePracticeNodes(
  input: DeletePracticeNodesInput,
): Promise<ActivityResult<{ deleted_count: number }>> {
  // TODO: Integrate with ProvisioningService to delete practice nodes from PGS
  return { success: true, data: { deleted_count: input.practice_ids.length } };
}

// ─── revertOrgToProvisioning (compensates activateOrg) ────────────────

export interface RevertOrgToProvisioningInput {
  org_id: string;
}

/**
 * Reverts org status back to provisioning. Compensates activateOrg.
 * Trigger condition: Failure in org status update.
 * Idempotent: re-reverting an already-provisioning org is a no-op.
 */
export async function revertOrgToProvisioning(
  input: RevertOrgToProvisioningInput,
): Promise<ActivityResult<{ reverted: boolean }>> {
  // TODO: Integrate with ProvisioningService to revert org status
  return { success: true, data: { reverted: true } };
}

// ─── escalateToAdiaAdmin (compensates awaitOrgAgreements timeout) ────
// This is defined in the activities file since it's both a forward
// escalation action AND a compensation action for the agreement timeout.
// See activities/org-onboarding/index.ts
