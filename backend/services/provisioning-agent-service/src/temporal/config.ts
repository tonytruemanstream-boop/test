/**
 * Temporal configuration for the Registration Orchestrator.
 *
 * Governs namespace, task queue, retry policies, and workflow timeouts
 * per REGISTRATION-ORCHESTRATOR-01 §2.
 */

export const TEMPORAL_NAMESPACE = 'adia-platform';
export const REGISTRATION_TASK_QUEUE = 'registration-orchestrator';

/** Default retry policy for all registration activities.
 *  Initial: 1s, backoff: 2x, max interval: 30s, max attempts: 5
 *  (REGISTRATION-ORCHESTRATOR-01 §2)
 */
export const DEFAULT_RETRY_POLICY = {
  initialIntervalInSeconds: 1,
  backoffCoefficient: 2,
  maximumIntervalInSeconds: 30,
  maximumAttempts: 5,
} as const;

/** Workflow execution timeouts per REGISTRATION-ORCHESTRATOR-01 §2 */
export const WORKFLOW_TIMEOUTS = {
  orgOnboardingSaga: { days: 45 },
  clinicianRegistrationSaga: { days: 20 },
  orphanReconciliationCron: { minutes: 4 },
} as const;

/** Orphan reconciliation cron schedule (every 5 minutes) */
export const ORPHAN_CRON_SCHEDULE = '*/5 * * * *';

/** Migration mode env var name */
export const MIGRATION_RECONCILIATION_ENV = 'MIGRATION_RECONCILIATION';

/** Temporal connection options */
export const TEMPORAL_CONNECTION_OPTIONS = {
  address: process.env.TEMPORAL_ADDRESS || 'localhost:7233',
  namespace: TEMPORAL_NAMESPACE,
} as const;
