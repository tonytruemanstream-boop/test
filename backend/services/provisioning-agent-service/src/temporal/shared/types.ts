/**
 * Shared type definitions for the Registration Orchestrator Temporal workflows.
 * Source: REGISTRATION-ORCHESTRATOR-01
 */

/** Input for OrgOnboardingSaga workflow. */
export interface OrgOnboardingSagaInput {
  /** admin:organization:uuid — pre-minted by wizard session */
  org_id: string;
  /** adia_admin_id (uo:user:uuid) */
  initiated_by: string;
  /** ops:registration_session:uuid */
  wizard_session_id: string;
}

/** Input for ClinicianRegistrationSaga workflow (child). */
export interface ClinicianRegistrationSagaInput {
  /** prov:provider:uuid (may be pre-existing for multi-org) */
  provider_id: string;
  /** admin:organization:uuid */
  org_id: string;
  /** prov:practice:uuid */
  practice_id: string;
  /** National Provider Identifier */
  npi: string;
  /** uo:user:uuid of inviting admin */
  invited_by: string;
  /** Registration flow enum */
  registration_flow: RegistrationFlow;
  /** Skip to step N (3 = multi-org existing-active, 6 = existing-provisionally_active) */
  skip_to_step?: number;
}

/** Agreement types for signal filtering. */
export enum AgreementType {
  ORG_MSA = 'ORG_MSA',
  ORG_BAA = 'ORG_BAA',
  CLINICIAN_TOS = 'CLINICIAN_TOS',
  CLINICIAN_ESIGN = 'CLINICIAN_ESIGN',
}

/** Registration flow enum. */
export enum RegistrationFlow {
  STANDARD = 'STANDARD',
  MULTI_ORG = 'MULTI_ORG',
  INVITATION = 'INVITATION',
}

/** Signal payload for consent.agreement_accepted. */
export interface AgreementAcceptedSignal {
  org_id: string;
  agreement_type: AgreementType;
  agreement_id: string;
  accepted_by: string;
  accepted_at: string; // ISO8601
}

/** Signal payload for org.cdd.cleared. */
export interface CddClearedSignal {
  org_id: string;
  cleared_at: string; // ISO8601
  cdd_reference: string;
}

/** Payload for admin.org.onboarding_complete Kafka event. */
export interface OrgOnboardingCompletePayload {
  org_id: string;
  practice_ids: string[];
  provider_invites_sent: number;
  staff_invites_sent: number;
}

/** Payload for admin.bulk_job.progress Kafka event. */
export interface BulkJobProgressPayload {
  job_id: string;
  total: number;
  succeeded: number;
  failed: number;
}

/** Payload for admin.provider.invited Kafka event. */
export interface ProviderInvitedPayload {
  provider_id: string;
  org_id: string;
  practice_id: string;
  npi: string;
  is_existing_provider: boolean;
  invited_by: string;
}

/** Practitioner data for dispatch activities. */
export interface PractitionerInvite {
  npi: string;
  provider_id?: string;
  practice_id: string;
  email: string;
  registration_flow: RegistrationFlow;
}

/** Staff invitation data. */
export interface StaffInvite {
  email: string;
  org_id: string;
  role: string;
}

/** EHR configuration for testEhrConnectivity. */
export interface EhrConfig {
  ehr_type: string;
  ehr_endpoint?: string;
  ehr_api_key?: string;
}

/** Result of an activity execution. */
export interface ActivityResult<T = unknown> {
  success: boolean;
  data?: T;
  error?: string;
}

/** Provider status enum. */
export enum ProviderStatus {
  STUB = 'stub',
  INVITED = 'invited',
  PROVISIONALLY_ACTIVE = 'provisionally_active',
  ACTIVE = 'active',
  ABANDONED = 'abandoned',
}

/** Org status enum. */
export enum OrgStatus {
  PROVISIONING = 'provisioning',
  ACTIVE = 'active',
  SUSPENDED = 'suspended',
}

/** Task queue name constant. */
export const REGISTRATION_TASK_QUEUE = 'registration-orchestrator';

/** Default retry policy per PRD §2. */
export const DEFAULT_RETRY_POLICY = {
  initialInterval: '1s',
  backoffCoefficient: 2,
  maximumInterval: '30s',
  maximumAttempts: 5,
};

/** Activity timeouts per PRD §3. */
export const ACTIVITY_TIMEOUTS = {
  createOrgProfile: '30s',
  createPractices: '30s',
  testEhrConnectivity: '15s',
  dispatchClinicianInvitations: '60s',
  dispatchStaffInvitations: '60s',
  awaitOrgAgreements: '30 days',
  activateOrg: '30s',
} as const;

/** Workflow execution timeouts per PRD §2. */
export const WORKFLOW_TIMEOUTS = {
  orgOnboardingSaga: '45 days',
  clinicianRegistrationSaga: '20 days',
} as const;
