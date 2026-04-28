/**
 * Orphan Reconciliation Activities for the Registration Orchestrator.
 *
 * Implements the 7 activities defined in REGISTRATION-ORCHESTRATOR-01
 * OrphanReconciliationCron section. All activities are idempotent:
 * re-deleting an already-deleted resource is a no-op.
 *
 * Activities are non-deterministic by design (they interact with
 * external services), so reading env vars here is safe.
 */

import { MIGRATION_RECONCILIATION_ENV } from '../../config';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export interface PendingSession {
  sessionId: string;
  email: string;
  providerStubId: string;
  createdAt: string;
}

export interface Auth0UserCheckResult {
  exists: boolean;
  userId?: string;
}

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

// ---------------------------------------------------------------------------
// External service interfaces (to be implemented by consuming service)
// ---------------------------------------------------------------------------

/** FalkorDB / graph query interface */
export interface SessionQueryService {
  queryPendingSessions(cutoffMinutes: number): Promise<PendingSession[]>;
}

/** Auth0 Management API interface */
export interface Auth0ManagementService {
  getUserByEmail(email: string): Promise<Auth0UserCheckResult>;
  deleteUser(userId: string): Promise<void>;
}

/** PGS (Provisioning Graph Service) mutation interface */
export interface GraphMutationService {
  deleteOrphanedStubs(sessionId: string, providerStubId: string): Promise<void>;
  appendComplianceAuditTrail(results: ReconciliationResult[]): Promise<void>;
}

/** Kafka producer interface */
export interface KafkaEventProducer {
  emitOrphanSpikeAlert(count: number): Promise<void>;
}

/** Report writer interface */
export interface ReportWriterService {
  appendReport(report: OrphanReconciliationReport): Promise<void>;
}

// ---------------------------------------------------------------------------
// Activities
// ---------------------------------------------------------------------------

/**
 * Activity: queryPendingSessions
 *
 * Queries FalkorDB for sessions with status=pending and created_at
 * older than the cutoff window (10 min normal, 24h in migration mode).
 *
 * Timeout: 10s, Retry: 3x
 */
export async function queryPendingSessions(): Promise<PendingSession[]> {
  const isMigrationMode =
    process.env[MIGRATION_RECONCILIATION_ENV] === 'true';
  const cutoffMinutes = isMigrationMode ? 1440 : 10;

  // Delegate to session query service (injected at worker registration)
  // In production, this is resolved via NestJS DI.
  const sessionService = getSessionQueryService();
  return sessionService.queryPendingSessions(cutoffMinutes);
}

/**
 * Activity: checkAuth0UserExists
 *
 * Checks Auth0 Management API for a user by email.
 *
 * Timeout: 5s per user, Retry: 3x
 */
export async function checkAuth0UserExists(
  email: string,
): Promise<Auth0UserCheckResult> {
  const auth0Service = getAuth0ManagementService();
  return auth0Service.getUserByEmail(email);
}

/**
 * Activity: deleteOrphanedAuth0User
 *
 * Deletes an Auth0 user by ID. Idempotent — deleting a non-existent
 * user is a no-op.
 *
 * Timeout: 5s, Retry: 3x
 */
export async function deleteOrphanedAuth0User(userId: string): Promise<void> {
  const auth0Service = getAuth0ManagementService();
  try {
    await auth0Service.deleteUser(userId);
  } catch (err: unknown) {
    // Idempotent: 404 means already deleted — treat as success
    if (isNotFoundError(err)) {
      return;
    }
    throw err;
  }
}

/**
 * Activity: deleteOrphanedGraphStubs
 *
 * Deletes prov:provider + uo:user stubs from PGS.
 * Idempotent — deleting already-deleted nodes is a no-op.
 *
 * Timeout: 10s, Retry: 3x
 */
export async function deleteOrphanedGraphStubs(
  sessionId: string,
  providerStubId: string,
): Promise<void> {
  const graphService = getGraphMutationService();
  try {
    await graphService.deleteOrphanedStubs(sessionId, providerStubId);
  } catch (err: unknown) {
    if (isNotFoundError(err)) {
      return;
    }
    throw err;
  }
}

/**
 * Activity: writeComplianceAuditTrail
 *
 * Appends a tr:compliance_audit_trail entry to PGS.
 *
 * Timeout: 5s, Retry: 5x (higher retry for compliance — must succeed)
 */
export async function writeComplianceAuditTrail(
  results: ReconciliationResult[],
): Promise<void> {
  const graphService = getGraphMutationService();
  await graphService.appendComplianceAuditTrail(results);
}

/**
 * Activity: emitOrphanSpikeAlert
 *
 * Emits admin.system.orphan_spike Kafka event when orphan count > 10.
 *
 * Timeout: 2s, Retry: 2x
 */
export async function emitOrphanSpikeAlert(count: number): Promise<void> {
  const kafkaProducer = getKafkaEventProducer();
  await kafkaProducer.emitOrphanSpikeAlert(count);
}

/**
 * Activity: writeReconciliationReport
 *
 * Appends to analysis/orphan-reconciliation-{date}.json.
 *
 * Timeout: 5s, Retry: 3x
 */
export async function writeReconciliationReport(
  report: OrphanReconciliationReport,
): Promise<void> {
  const reportWriter = getReportWriterService();
  await reportWriter.appendReport(report);
}

// ---------------------------------------------------------------------------
// Service resolution helpers
// ---------------------------------------------------------------------------

/**
 * Service locator pattern for activity dependencies.
 *
 * In a NestJS application, these would be injected via DI.
 * For Temporal activities (which must be plain functions),
 * we use a module-level registry that the NestJS module
 * populates during onModuleInit.
 */

let _sessionService: SessionQueryService | null = null;
let _auth0Service: Auth0ManagementService | null = null;
let _graphService: GraphMutationService | null = null;
let _kafkaProducer: KafkaEventProducer | null = null;
let _reportWriter: ReportWriterService | null = null;

export function registerServices(services: {
  sessionQueryService: SessionQueryService;
  auth0ManagementService: Auth0ManagementService;
  graphMutationService: GraphMutationService;
  kafkaEventProducer: KafkaEventProducer;
  reportWriterService: ReportWriterService;
}): void {
  _sessionService = services.sessionQueryService;
  _auth0Service = services.auth0ManagementService;
  _graphService = services.graphMutationService;
  _kafkaProducer = services.kafkaEventProducer;
  _reportWriter = services.reportWriterService;
}

function getSessionQueryService(): SessionQueryService {
  if (!_sessionService) {
    throw new Error(
      'SessionQueryService not registered. Call registerServices() during module init.',
    );
  }
  return _sessionService;
}

function getAuth0ManagementService(): Auth0ManagementService {
  if (!_auth0Service) {
    throw new Error(
      'Auth0ManagementService not registered. Call registerServices() during module init.',
    );
  }
  return _auth0Service;
}

function getGraphMutationService(): GraphMutationService {
  if (!_graphService) {
    throw new Error(
      'GraphMutationService not registered. Call registerServices() during module init.',
    );
  }
  return _graphService;
}

function getKafkaEventProducer(): KafkaEventProducer {
  if (!_kafkaProducer) {
    throw new Error(
      'KafkaEventProducer not registered. Call registerServices() during module init.',
    );
  }
  return _kafkaProducer;
}

function getReportWriterService(): ReportWriterService {
  if (!_reportWriter) {
    throw new Error(
      'ReportWriterService not registered. Call registerServices() during module init.',
    );
  }
  return _reportWriter;
}

function isNotFoundError(err: unknown): boolean {
  if (err instanceof Error) {
    return (
      err.message.includes('404') ||
      err.message.toLowerCase().includes('not found')
    );
  }
  return false;
}
