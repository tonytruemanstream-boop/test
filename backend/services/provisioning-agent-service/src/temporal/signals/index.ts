/**
 * Signal definitions for OrgOnboardingSaga.
 * Signals are the async communication mechanism between external services
 * and the Temporal workflow.
 * Source: REGISTRATION-ORCHESTRATOR-01 §3
 */

import { defineSignal } from '@temporalio/workflow';
import type { AgreementAcceptedSignal, CddClearedSignal } from '../shared/types';

/**
 * Emitted by Agreement Service when ORG_MSA or ORG_BAA is accepted.
 * The workflow filters by agreement_type to determine if both required
 * agreements have been received before proceeding.
 */
export const agreementAccepted = defineSignal<AgreementAcceptedSignal[]>(
  'consent.agreement_accepted',
);

/**
 * Emitted by CDD Service (v2.1) when the CDD gate is cleared.
 * Unblocks the activateOrg step.
 */
export const cddCleared = defineSignal<CddClearedSignal[]>(
  'org.cdd.cleared',
);
