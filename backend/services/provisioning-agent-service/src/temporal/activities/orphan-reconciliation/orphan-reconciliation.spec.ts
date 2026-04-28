/**
 * Unit tests for Orphan Reconciliation Activities (F-004).
 *
 * Tests the activity function signatures and idempotent behavior
 * per REGISTRATION-ORCHESTRATOR-01 OrphanReconciliationCron section.
 */

import {
  queryPendingSessions,
  checkAuth0UserExists,
  deleteOrphanedAuth0User,
  deleteOrphanedGraphStubs,
  writeComplianceAuditTrail,
  emitOrphanSpikeAlert,
  writeReconciliationReport,
  registerServices,
  type PendingSession,
  type Auth0UserCheckResult,
  type ReconciliationResult,
  type OrphanReconciliationReport,
} from './orphan-reconciliation';

// ---------------------------------------------------------------------------
// Mock services
// ---------------------------------------------------------------------------

const mockPendingSessions: PendingSession[] = [
  {
    sessionId: 'session-1',
    email: 'orphan@test.com',
    providerStubId: 'stub-1',
    createdAt: new Date(Date.now() - 20 * 60 * 1000).toISOString(),
  },
  {
    sessionId: 'session-2',
    email: 'orphan2@test.com',
    providerStubId: 'stub-2',
    createdAt: new Date(Date.now() - 30 * 60 * 1000).toISOString(),
  },
];

let mockSessionQueryService: {
  queryPendingSessions: jest.Mock;
};
let mockAuth0ManagementService: {
  getUserByEmail: jest.Mock;
  deleteUser: jest.Mock;
};
let mockGraphMutationService: {
  deleteOrphanedStubs: jest.Mock;
  appendComplianceAuditTrail: jest.Mock;
};
let mockKafkaEventProducer: {
  emitOrphanSpikeAlert: jest.Mock;
};
let mockReportWriterService: {
  appendReport: jest.Mock;
};

beforeEach(() => {
  mockSessionQueryService = {
    queryPendingSessions: jest.fn().mockResolvedValue(mockPendingSessions),
  };
  mockAuth0ManagementService = {
    getUserByEmail: jest.fn().mockResolvedValue({
      exists: true,
      userId: 'auth0|123',
    }),
    deleteUser: jest.fn().mockResolvedValue(undefined),
  };
  mockGraphMutationService = {
    deleteOrphanedStubs: jest.fn().mockResolvedValue(undefined),
    appendComplianceAuditTrail: jest.fn().mockResolvedValue(undefined),
  };
  mockKafkaEventProducer = {
    emitOrphanSpikeAlert: jest.fn().mockResolvedValue(undefined),
  };
  mockReportWriterService = {
    appendReport: jest.fn().mockResolvedValue(undefined),
  };

  registerServices({
    sessionQueryService: mockSessionQueryService,
    auth0ManagementService: mockAuth0ManagementService,
    graphMutationService: mockGraphMutationService,
    kafkaEventProducer: mockKafkaEventProducer,
    reportWriterService: mockReportWriterService,
  });
});

describe('queryPendingSessions', () => {
  it('should return pending sessions from the query service', async () => {
    const sessions = await queryPendingSessions();
    expect(sessions).toEqual(mockPendingSessions);
    expect(mockSessionQueryService.queryPendingSessions).toHaveBeenCalled();
  });

  it('should use 10-minute cutoff in normal mode', async () => {
    delete process.env.MIGRATION_RECONCILIATION;
    await queryPendingSessions();
    expect(mockSessionQueryService.queryPendingSessions).toHaveBeenCalledWith(10);
  });

  it('should use 1440-minute (24h) cutoff in migration mode', async () => {
    process.env.MIGRATION_RECONCILIATION = 'true';
    try {
      await queryPendingSessions();
      expect(mockSessionQueryService.queryPendingSessions).toHaveBeenCalledWith(1440);
    } finally {
      delete process.env.MIGRATION_RECONCILIATION;
    }
  });
});

describe('checkAuth0UserExists', () => {
  it('should check Auth0 for user by email', async () => {
    const result = await checkAuth0UserExists('orphan@test.com');
    expect(result).toEqual({ exists: true, userId: 'auth0|123' });
    expect(mockAuth0ManagementService.getUserByEmail).toHaveBeenCalledWith(
      'orphan@test.com',
    );
  });

  it('should return exists=false when user not found', async () => {
    mockAuth0ManagementService.getUserByEmail.mockResolvedValue({
      exists: false,
    });
    const result = await checkAuth0UserExists('nonexistent@test.com');
    expect(result.exists).toBe(false);
  });
});

describe('deleteOrphanedAuth0User', () => {
  it('should delete the Auth0 user by ID', async () => {
    await deleteOrphanedAuth0User('auth0|123');
    expect(mockAuth0ManagementService.deleteUser).toHaveBeenCalledWith(
      'auth0|123',
    );
  });

  it('should treat 404 as idempotent success', async () => {
    const notFoundError = new Error('404 Not Found');
    mockAuth0ManagementService.deleteUser.mockRejectedValue(notFoundError);
    // Should not throw
    await expect(deleteOrphanedAuth0User('auth0|deleted')).resolves.toBeUndefined();
  });
});

describe('deleteOrphanedGraphStubs', () => {
  it('should delete PGS stubs by session and provider IDs', async () => {
    await deleteOrphanedGraphStubs('session-1', 'stub-1');
    expect(mockGraphMutationService.deleteOrphanedStubs).toHaveBeenCalledWith(
      'session-1',
      'stub-1',
    );
  });

  it('should treat not-found as idempotent success', async () => {
    mockGraphMutationService.deleteOrphanedStubs.mockRejectedValue(
      new Error('Not found'),
    );
    await expect(
      deleteOrphanedGraphStubs('gone', 'gone'),
    ).resolves.toBeUndefined();
  });
});

describe('writeComplianceAuditTrail', () => {
  it('should append reconciliation results to audit trail', async () => {
    const results: ReconciliationResult[] = [
      {
        sessionId: 's1',
        auth0Deleted: true,
        graphStubsDeleted: true,
        status: 'reconciled',
      },
    ];
    await writeComplianceAuditTrail(results);
    expect(mockGraphMutationService.appendComplianceAuditTrail).toHaveBeenCalledWith(results);
  });
});

describe('emitOrphanSpikeAlert', () => {
  it('should emit Kafka alert with orphan count', async () => {
    await emitOrphanSpikeAlert(15);
    expect(mockKafkaEventProducer.emitOrphanSpikeAlert).toHaveBeenCalledWith(15);
  });
});

describe('writeReconciliationReport', () => {
  it('should write the reconciliation report', async () => {
    const report: OrphanReconciliationReport = {
      timestamp: new Date().toISOString(),
      isMigrationMode: false,
      totalSessions: 2,
      results: [],
    };
    await writeReconciliationReport(report);
    expect(mockReportWriterService.appendReport).toHaveBeenCalledWith(report);
  });
});
