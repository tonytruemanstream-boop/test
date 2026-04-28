/**
 * Unit tests for Temporal configuration (F-001).
 *
 * REGISTRATION-ORCHESTRATOR-01 §2:
 * - Task queue name: registration-orchestrator
 * - Namespace: adia-platform
 * - Retry policy: initial=1s, backoff=2x, max_interval=30s, max_attempts=5
 * - Workflow timeouts: OrgOnboardingSaga=45d, ClinicianRegistrationSaga=20d
 */

import {
  TEMPORAL_NAMESPACE,
  REGISTRATION_TASK_QUEUE,
  DEFAULT_RETRY_POLICY,
  WORKFLOW_TIMEOUTS,
  ORPHAN_CRON_SCHEDULE,
  MIGRATION_RECONCILIATION_ENV,
} from './config';

describe('Temporal Configuration', () => {
  it('should use adia-platform namespace', () => {
    expect(TEMPORAL_NAMESPACE).toBe('adia-platform');
  });

  it('should use registration-orchestrator task queue', () => {
    expect(REGISTRATION_TASK_QUEUE).toBe('registration-orchestrator');
  });

  describe('Default Retry Policy', () => {
    it('should have initial interval of 1 second', () => {
      expect(DEFAULT_RETRY_POLICY.initialIntervalInSeconds).toBe(1);
    });

    it('should have backoff coefficient of 2', () => {
      expect(DEFAULT_RETRY_POLICY.backoffCoefficient).toBe(2);
    });

    it('should have max interval of 30 seconds', () => {
      expect(DEFAULT_RETRY_POLICY.maximumIntervalInSeconds).toBe(30);
    });

    it('should have max attempts of 5', () => {
      expect(DEFAULT_RETRY_POLICY.maximumAttempts).toBe(5);
    });
  });

  describe('Workflow Timeouts', () => {
    it('should set OrgOnboardingSaga timeout to 45 days', () => {
      expect(WORKFLOW_TIMEOUTS.orgOnboardingSaga.days).toBe(45);
    });

    it('should set ClinicianRegistrationSaga timeout to 20 days', () => {
      expect(WORKFLOW_TIMEOUTS.clinicianRegistrationSaga.days).toBe(20);
    });

    it('should set OrphanReconciliationCron timeout to 4 minutes', () => {
      expect(WORKFLOW_TIMEOUTS.orphanReconciliationCron.minutes).toBe(4);
    });
  });

  it('should set orphan cron schedule to every 5 minutes', () => {
    expect(ORPHAN_CRON_SCHEDULE).toBe('*/5 * * * *');
  });

  it('should define migration reconciliation env var name', () => {
    expect(MIGRATION_RECONCILIATION_ENV).toBe('MIGRATION_RECONCILIATION');
  });
});
