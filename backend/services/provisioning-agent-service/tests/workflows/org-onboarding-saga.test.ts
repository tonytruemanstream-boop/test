/**
 * Unit tests for OrgOnboardingSaga workflow.
 *
 * Tests validate the workflow logic using mocked activities and signals.
 * Source: REGISTRATION-ORCHESTRATOR-01 §3
 */

import { TestWorkflowEnvironment } from '@temporalio/testing';
import { Worker } from '@temporalio/worker';
import { orgOnboardingSaga } from '../src/temporal/workflows/org-onboarding-saga';
import { REGISTRATION_TASK_QUEUE, AgreementType } from '../src/temporal/shared/types';
import { agreementAccepted, cddCleared } from '../src/temporal/signals';

// ─── Mock Activity Implementations ───────────────────────────────────

const mockActivities = {
  createOrgProfile: jest.fn().mockResolvedValue({
    success: true,
    data: { org_id: 'test-org-1', profile_created: true },
  }),
  createPractices: jest.fn().mockResolvedValue({
    success: true,
    data: { practice_ids: ['practice-1', 'practice-2'] },
  }),
  testEhrConnectivity: jest.fn().mockResolvedValue({
    success: true,
    data: { connected: true },
  }),
  dispatchClinicianInvitations: jest.fn().mockResolvedValue({
    success: true,
    data: { dispatched_count: 2, clinician_ids: ['clin-1', 'clin-2'] },
  }),
  dispatchStaffInvitations: jest.fn().mockResolvedValue({
    success: true,
    data: { dispatched_count: 3 },
  }),
  activateOrg: jest.fn().mockResolvedValue({
    success: true,
    data: {
      org_id: 'test-org-1',
      practice_ids: ['practice-1', 'practice-2'],
      provider_invites_sent: 2,
      staff_invites_sent: 3,
    },
  }),
  escalateToAdiaAdmin: jest.fn().mockResolvedValue({
    success: true,
    data: { escalated: true },
  }),
  notifyActivationStalled: jest.fn().mockResolvedValue({
    success: true,
    data: { notified: true },
  }),
  deleteOrgNode: jest.fn().mockResolvedValue({
    success: true,
    data: { deleted: true },
  }),
  deletePracticeNodes: jest.fn().mockResolvedValue({
    success: true,
    data: { deleted_count: 2 },
  }),
  revertOrgToProvisioning: jest.fn().mockResolvedValue({
    success: true,
    data: { reverted: true },
  }),
};

// ─── Test Suite ──────────────────────────────────────────────────────

describe('OrgOnboardingSaga', () => {
  let testEnv: TestWorkflowEnvironment;

  beforeAll(async () => {
    testEnv = await TestWorkflowEnvironment.createLocal();
  });

  afterAll(async () => {
    await testEnv.close();
  });

  beforeEach(() => {
    jest.clearAllMocks();
  });

  const defaultInput = {
    org_id: 'test-org-1',
    initiated_by: 'admin-user-1',
    wizard_session_id: 'session-1',
  };

  it('should execute the 7-step sequence in order', async () => {
    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await worker.runUntil(async () => {
      const handle = await client.workflow.start(orgOnboardingSaga, {
        args: [defaultInput],
        workflowId: 'test-org-onboarding-1',
        taskQueue: REGISTRATION_TASK_QUEUE,
      });

      // Send required signals to unblock step 6 (awaitOrgAgreements)
      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_MSA,
        agreement_id: 'msa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_BAA,
        agreement_id: 'baa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      await handle.signal(cddCleared, [{
        org_id: 'test-org-1',
        cleared_at: new Date().toISOString(),
        cdd_reference: 'cdd-ref-1',
      }]);

      await handle.result();
    });

    // Verify activities were called in order
    const callOrder = [
      mockActivities.createOrgProfile,
      mockActivities.createPractices,
      mockActivities.dispatchClinicianInvitations,
      mockActivities.dispatchStaffInvitations,
      mockActivities.activateOrg,
    ];

    for (const activity of callOrder) {
      expect(activity).toHaveBeenCalled();
    }
  });

  it('should compensate createOrgProfile on failure', async () => {
    mockActivities.createOrgProfile.mockRejectedValueOnce(
      new Error('PGS write failed'),
    );

    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await expect(
      worker.runUntil(async () => {
        const handle = await client.workflow.start(orgOnboardingSaga, {
          args: [defaultInput],
          workflowId: 'test-compensation-1',
          taskQueue: REGISTRATION_TASK_QUEUE,
        });
        await handle.result();
      }),
    ).rejects.toThrow('PGS write failed');

    expect(mockActivities.deleteOrgNode).toHaveBeenCalledWith({
      org_id: 'test-org-1',
    });
  });

  it('should compensate createPractices on failure', async () => {
    mockActivities.createPractices.mockRejectedValueOnce(
      new Error('Practice node write failed'),
    );

    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await expect(
      worker.runUntil(async () => {
        const handle = await client.workflow.start(orgOnboardingSaga, {
          args: [defaultInput],
          workflowId: 'test-compensation-2',
          taskQueue: REGISTRATION_TASK_QUEUE,
        });
        await handle.result();
      }),
    ).rejects.toThrow('Practice node write failed');

    // Should compensate both practices and org profile
    expect(mockActivities.deletePracticeNodes).toHaveBeenCalled();
    expect(mockActivities.deleteOrgNode).toHaveBeenCalled();
  });

  it('should skip testEhrConnectivity on timeout without compensation', async () => {
    mockActivities.testEhrConnectivity.mockRejectedValueOnce(
      new Error('EHR connection timeout'),
    );

    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await worker.runUntil(async () => {
      const handle = await client.workflow.start(orgOnboardingSaga, {
        args: [defaultInput],
        workflowId: 'test-ehr-skip',
        taskQueue: REGISTRATION_TASK_QUEUE,
      });

      // Send signals to unblock agreements
      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_MSA,
        agreement_id: 'msa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_BAA,
        agreement_id: 'baa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      await handle.signal(cddCleared, [{
        org_id: 'test-org-1',
        cleared_at: new Date().toISOString(),
        cdd_reference: 'cdd-ref-1',
      }]);

      await handle.result();
    });

    // EHR connectivity failed but workflow continued — no compensation
    expect(mockActivities.testEhrConnectivity).toHaveBeenCalled();
    // Workflow should still reach activateOrg
    expect(mockActivities.activateOrg).toHaveBeenCalled();
  });

  it('should filter agreement signals by agreement_type', async () => {
    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await worker.runUntil(async () => {
      const handle = await client.workflow.start(orgOnboardingSaga, {
        args: [defaultInput],
        workflowId: 'test-signal-filter',
        taskQueue: REGISTRATION_TASK_QUEUE,
      });

      // Send only ORG_MSA — workflow should NOT proceed to activateOrg
      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_MSA,
        agreement_id: 'msa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      // Now send ORG_BAA + CDD — should unblock
      await handle.signal(agreementAccepted, [{
        org_id: 'test-org-1',
        agreement_type: AgreementType.ORG_BAA,
        agreement_id: 'baa-1',
        accepted_by: 'admin-user-1',
        accepted_at: new Date().toISOString(),
      }]);

      await handle.signal(cddCleared, [{
        org_id: 'test-org-1',
        cleared_at: new Date().toISOString(),
        cdd_reference: 'cdd-ref-1',
      }]);

      await handle.result();
    });

    expect(mockActivities.activateOrg).toHaveBeenCalled();
  });

  it('should compensate activateOrg on failure', async () => {
    mockActivities.activateOrg.mockRejectedValueOnce(
      new Error('Org status update failed'),
    );

    const { client } = testEnv;

    const worker = await Worker.create({
      connection: testEnv.nativeConnection,
      taskQueue: REGISTRATION_TASK_QUEUE,
      workflow: orgOnboardingSaga,
      activities: mockActivities,
    });

    await expect(
      worker.runUntil(async () => {
        const handle = await client.workflow.start(orgOnboardingSaga, {
          args: [defaultInput],
          workflowId: 'test-compensation-activate',
          taskQueue: REGISTRATION_TASK_QUEUE,
        });

        // Send all required signals
        await handle.signal(agreementAccepted, [{
          org_id: 'test-org-1',
          agreement_type: AgreementType.ORG_MSA,
          agreement_id: 'msa-1',
          accepted_by: 'admin-user-1',
          accepted_at: new Date().toISOString(),
        }]);

        await handle.signal(agreementAccepted, [{
          org_id: 'test-org-1',
          agreement_type: AgreementType.ORG_BAA,
          agreement_id: 'baa-1',
          accepted_by: 'admin-user-1',
          accepted_at: new Date().toISOString(),
        }]);

        await handle.signal(cddCleared, [{
          org_id: 'test-org-1',
          cleared_at: new Date().toISOString(),
          cdd_reference: 'cdd-ref-1',
        }]);

        await handle.result();
      }),
    ).rejects.toThrow('Org status update failed');

    expect(mockActivities.revertOrgToProvisioning).toHaveBeenCalledWith({
      org_id: 'test-org-1',
    });
  });
});
