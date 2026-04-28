/**
 * OrphanReconciliationCron — Temporal Cron Workflow
 *
 * Runs every 5 minutes on the registration-orchestrator task queue
 * with a 4-minute execution timeout. Detects and cleans up orphaned
 * Auth0 users and PGS stubs from failed registration sessions.
 *
 * In migration mode (MIGRATION_RECONCILIATION=true), the window
 * expands from 10 minutes to 24 hours for one-time backfill.
 *
 * REGISTRATION-ORCHESTRATOR-01 — OrphanReconciliationCron section.
 *
 * NOTE: Temporal workflows must be deterministic. The migration mode
 * flag is read inside activities (not the workflow) to avoid
 * non-determinism. The workflow passes the flag through to the
 * queryPendingSessions activity.
 */

import { proxyActivities } from '@temporalio/workflow';
import type * as activities from '../activities/orphan-reconciliation';

/**
 * Proxy activities with retry policies per REGISTRATION-ORCHESTRATOR-01
 * OrphanReconciliationCron activity table.
 */
const {
  queryPendingSessions,
  checkAuth0UserExists,
  deleteOrphanedAuth0User,
  deleteOrphanedGraphStubs,
  writeComplianceAuditTrail,
  emitOrphanSpikeAlert,
  writeReconciliationReport,
} = proxyActivities<typeof activities>({
  startToCloseTimeout: '10 seconds',
  retry: {
    initialIntervalInSeconds: 1,
    backoffCoefficient: 2,
    maximumIntervalInSeconds: 30,
    maximumAttempts: 3,
  },
});

/** Types for reconciliation results */
export interface ReconciliationResult {
  sessionId: string;
  auth0Deleted: boolean;
  graphStubsDeleted: boolean;
  status: 'reconciled' | 'error';
  error?: string;
}

export interface OrphanReconciliationReport {
  timestamp: string;
  isMigrationMode: boolean;
  totalSessions: number;
  results: ReconciliationResult[];
}

/**
 * OrphanReconciliationCron workflow.
 *
 * Reads migration mode from env at the activity level (activities are
 * non-deterministic by design) and orchestrates the cleanup pipeline.
 */
export async function orphanReconciliationCron(): Promise<void> {
  // Step 1: Query pending sessions.
  // The activity reads MIGRATION_RECONCILIATION env and adjusts
  // the cutoff window (10 min normal, 24h migration).
  const pendingSessions = await queryPendingSessions();

  if (pendingSessions.length === 0) {
    return;
  }

  const reconciliationResults: ReconciliationResult[] = [];

  // Step 2–3: Per session — check Auth0 user, delete if orphaned,
  // then delete PGS stubs
  for (const session of pendingSessions) {
    try {
      const auth0User = await checkAuth0UserExists(session.email);

      if (auth0User.exists) {
        await deleteOrphanedAuth0User(auth0User.userId);
      }

      await deleteOrphanedGraphStubs(session.sessionId, session.providerStubId);

      reconciliationResults.push({
        sessionId: session.sessionId,
        auth0Deleted: auth0User.exists,
        graphStubsDeleted: true,
        status: 'reconciled',
      });
    } catch (err) {
      reconciliationResults.push({
        sessionId: session.sessionId,
        auth0Deleted: false,
        graphStubsDeleted: false,
        status: 'error',
        error: String(err),
      });
    }
  }

  // Step 4: Write compliance audit trail
  await writeComplianceAuditTrail(reconciliationResults);

  // Step 5: Emit orphan spike alert if count > 10
  if (pendingSessions.length > 10) {
    await emitOrphanSpikeAlert(pendingSessions.length);
  }

  // Step 6: Write reconciliation report
  const report: OrphanReconciliationReport = {
    timestamp: new Date().toISOString(),
    isMigrationMode: false, // Set by the report activity from env
    totalSessions: pendingSessions.length,
    results: reconciliationResults,
  };
  await writeReconciliationReport(report);
}
