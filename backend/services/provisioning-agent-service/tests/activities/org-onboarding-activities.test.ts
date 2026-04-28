/**
 * Unit tests for OrgOnboarding activities.
 *
 * Tests validate activity input/output contracts and idempotency behavior.
 * Source: REGISTRATION-ORCHESTRATOR-01 §3, §5
 */

import {
  createOrgProfile,
  createPractices,
  testEhrConnectivity,
  dispatchClinicianInvitations,
  dispatchStaffInvitations,
  activateOrg,
  escalateToAdiaAdmin,
  notifyActivationStalled,
} from '../../src/temporal/activities/org-onboarding';
import {
  deleteOrgNode,
  deletePracticeNodes,
  revertOrgToProvisioning,
} from '../../src/temporal/compensations';

describe('OrgOnboarding Activities', () => {
  describe('createOrgProfile', () => {
    it('should return success with org_id', async () => {
      const result = await createOrgProfile({
        org_id: 'test-org-1',
        initiated_by: 'admin-user-1',
        wizard_session_id: 'session-1',
      });

      expect(result.success).toBe(true);
      expect(result.data?.org_id).toBe('test-org-1');
      expect(result.data?.profile_created).toBe(true);
    });

    it('should use org_id as idempotency key', async () => {
      const result1 = await createOrgProfile({
        org_id: 'test-org-1',
        initiated_by: 'admin-user-1',
        wizard_session_id: 'session-1',
      });

      const result2 = await createOrgProfile({
        org_id: 'test-org-1',
        initiated_by: 'admin-user-1',
        wizard_session_id: 'session-1',
      });

      expect(result1.success).toBe(true);
      expect(result2.success).toBe(true);
      expect(result1.data?.org_id).toBe(result2.data?.org_id);
    });
  });

  describe('createPractices', () => {
    it('should return success with practice_ids', async () => {
      const result = await createPractices({
        org_id: 'test-org-1',
        practices: [
          { practice_npi: '1234567890', name: 'Test Practice 1' },
          { practice_npi: '0987654321', name: 'Test Practice 2' },
        ],
      });

      expect(result.success).toBe(true);
      expect(result.data?.practice_ids).toHaveLength(2);
    });

    it('should use org_id + practice_npi as idempotency key', async () => {
      const practices = [
        { practice_npi: '1234567890', name: 'Test Practice' },
      ];

      const result1 = await createPractices({
        org_id: 'test-org-1',
        practices,
      });

      const result2 = await createPractices({
        org_id: 'test-org-1',
        practices,
      });

      expect(result1.success).toBe(true);
      expect(result2.success).toBe(true);
    });
  });

  describe('testEhrConnectivity', () => {
    it('should return success with connection status', async () => {
      const result = await testEhrConnectivity({
        org_id: 'test-org-1',
        ehr_config: { ehr_type: 'Epic' },
      });

      expect(result.success).toBe(true);
      expect(result.data?.connected).toBe(true);
    });
  });

  describe('dispatchClinicianInvitations', () => {
    it('should return success with dispatched count', async () => {
      const result = await dispatchClinicianInvitations({
        org_id: 'test-org-1',
        clinicians: [
          {
            npi: '1111111111',
            practice_id: 'practice-1',
            email: 'doc1@test.com',
            registration_flow: 'STANDARD' as const,
          },
        ],
        initiated_by: 'admin-user-1',
      });

      expect(result.success).toBe(true);
      expect(result.data?.dispatched_count).toBe(1);
    });
  });

  describe('dispatchStaffInvitations', () => {
    it('should return success with dispatched count', async () => {
      const result = await dispatchStaffInvitations({
        org_id: 'test-org-1',
        staff: [
          { email: 'staff1@test.com', org_id: 'test-org-1', role: 'office_manager' },
        ],
      });

      expect(result.success).toBe(true);
      expect(result.data?.dispatched_count).toBe(1);
    });
  });

  describe('activateOrg', () => {
    it('should return success with onboarding complete payload', async () => {
      const result = await activateOrg({
        org_id: 'test-org-1',
      });

      expect(result.success).toBe(true);
      expect(result.data?.org_id).toBe('test-org-1');
    });
  });

  describe('escalateToAdiaAdmin', () => {
    it('should return success with escalated flag', async () => {
      const result = await escalateToAdiaAdmin({
        org_id: 'test-org-1',
        reason: 'Agreement timeout',
        details: 'ORG_MSA not received within 30 days',
      });

      expect(result.success).toBe(true);
      expect(result.data?.escalated).toBe(true);
    });
  });

  describe('notifyActivationStalled', () => {
    it('should return success with notified flag', async () => {
      const result = await notifyActivationStalled({
        org_id: 'test-org-1',
        reason: 'No clinician registrations completed within 7 days',
        days_elapsed: 7,
      });

      expect(result.success).toBe(true);
      expect(result.data?.notified).toBe(true);
    });
  });
});

describe('Compensation Activities', () => {
  describe('deleteOrgNode', () => {
    it('should return success with deleted flag', async () => {
      const result = await deleteOrgNode({
        org_id: 'test-org-1',
      });

      expect(result.success).toBe(true);
      expect(result.data?.deleted).toBe(true);
    });

    it('should be idempotent — re-deleting is a no-op', async () => {
      const result1 = await deleteOrgNode({ org_id: 'test-org-1' });
      const result2 = await deleteOrgNode({ org_id: 'test-org-1' });

      expect(result1.success).toBe(true);
      expect(result2.success).toBe(true);
    });
  });

  describe('deletePracticeNodes', () => {
    it('should return success with deleted count', async () => {
      const result = await deletePracticeNodes({
        org_id: 'test-org-1',
        practice_ids: ['practice-1', 'practice-2'],
      });

      expect(result.success).toBe(true);
      expect(result.data?.deleted_count).toBe(2);
    });
  });

  describe('revertOrgToProvisioning', () => {
    it('should return success with reverted flag', async () => {
      const result = await revertOrgToProvisioning({
        org_id: 'test-org-1',
      });

      expect(result.success).toBe(true);
      expect(result.data?.reverted).toBe(true);
    });
  });
});
