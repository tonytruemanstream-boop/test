/**
 * Kafka event producer for the Registration Orchestrator.
 * Emits events as specified in REGISTRATION-ORCHESTRATOR-01 §6.
 *
 * Events emitted by the Temporal worker after specific activities complete.
 */

import type {
  OrgOnboardingCompletePayload,
  BulkJobProgressPayload,
  ProviderInvitedPayload,
} from '../temporal/shared/types';

/** Kafka topic names for registration orchestrator events. */
export const KAFKA_TOPICS = {
  ORG_ONBOARDING_COMPLETE: 'admin.org.onboarding_complete',
  BULK_JOB_PROGRESS: 'admin.bulk_job.progress',
  PROVIDER_INVITED: 'admin.provider.invited',
  PROVIDER_ORG_LINKED: 'admin.provider.org_linked',
  ACTIVATION_STALLED: 'admin.org.activation_stalled',
} as const;

/**
 * Kafka producer interface. In production, this wraps kafkajs producer.
 * For now, provides a typed interface that can be implemented with
 * any Kafka client.
 */
export interface RegistrationKafkaProducer {
  /** Emit after activateOrg completes. */
  emitOrgOnboardingComplete(payload: OrgOnboardingCompletePayload): Promise<void>;

  /** Emit after each child workflow completes or fails. */
  emitBulkJobProgress(payload: BulkJobProgressPayload): Promise<void>;

  /** Emit after sendAuthInvitation completes. */
  emitProviderInvited(payload: ProviderInvitedPayload): Promise<void>;

  /** Emit when 0 children succeed within 7 days. */
  emitActivationStalled(payload: { org_id: string; reason: string }): Promise<void>;
}

/**
 * Default implementation using kafkajs.
 * In production, the Kafka client is injected via dependency injection.
 */
export class DefaultRegistrationKafkaProducer implements RegistrationKafkaProducer {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private producer: any;

  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  constructor(kafkaProducer: any) {
    this.producer = kafkaProducer;
  }

  async emitOrgOnboardingComplete(payload: OrgOnboardingCompletePayload): Promise<void> {
    await this.producer.send({
      topic: KAFKA_TOPICS.ORG_ONBOARDING_COMPLETE,
      messages: [{ key: payload.org_id, value: JSON.stringify(payload) }],
    });
  }

  async emitBulkJobProgress(payload: BulkJobProgressPayload): Promise<void> {
    await this.producer.send({
      topic: KAFKA_TOPICS.BULK_JOB_PROGRESS,
      messages: [{ key: payload.job_id, value: JSON.stringify(payload) }],
    });
  }

  async emitProviderInvited(payload: ProviderInvitedPayload): Promise<void> {
    await this.producer.send({
      topic: KAFKA_TOPICS.PROVIDER_INVITED,
      messages: [{ key: payload.provider_id, value: JSON.stringify(payload) }],
    });
  }

  async emitActivationStalled(payload: { org_id: string; reason: string }): Promise<void> {
    await this.producer.send({
      topic: KAFKA_TOPICS.ACTIVATION_STALLED,
      messages: [{ key: payload.org_id, value: JSON.stringify(payload) }],
    });
  }
}
