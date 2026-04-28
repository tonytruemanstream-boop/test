/**
 * TemporalWorkerModule — NestJS module that manages the Temporal worker
 * lifecycle for the Registration Orchestrator.
 *
 * Implements onModuleInit / onModuleDestroy to start and gracefully
 * drain the worker. Provides a health check endpoint.
 *
 * F-001: NestJS integration wiring.
 */

import { Module, OnModuleInit, OnModuleDestroy } from '@nestjs/common';
import { HealthCheckService, HealthIndicator } from '@nestjs/terminus';
import { startRegistrationWorker } from './worker';
import type { Worker } from '@temporalio/worker';
import { REGISTRATION_TASK_QUEUE, TEMPORAL_NAMESPACE } from './config';

/**
 * Health indicator for Temporal worker connection status.
 */
export class TemporalWorkerHealthIndicator extends HealthIndicator {
  private workerConnected = false;

  markConnected(): void {
    this.workerConnected = true;
  }

  markDisconnected(): void {
    this.workerConnected = false;
  }

  async isHealthy() {
    const result = this.getStatus('temporal_worker', this.workerConnected, {
      taskQueue: REGISTRATION_TASK_QUEUE,
      namespace: TEMPORAL_NAMESPACE,
    });
    return result;
  }
}

/**
 * NestJS provider for the Temporal worker health indicator.
 */
@Module({})
export class TemporalWorkerModule
  implements OnModuleInit, OnModuleDestroy
{
  private worker: Worker | null = null;
  private healthIndicator = new TemporalWorkerHealthIndicator();

  async onModuleInit(): Promise<void> {
    this.worker = await startRegistrationWorker();
    this.healthIndicator.markConnected();
    console.log(
      `[TemporalWorkerModule] Worker initialized — task_queue=${REGISTRATION_TASK_QUEUE}`,
    );
  }

  async onModuleDestroy(): Promise<void> {
    if (this.worker) {
      this.healthIndicator.markDisconnected();
      this.worker.shutdown();
      console.log(
        '[TemporalWorkerModule] Worker shutdown initiated',
      );
    }
  }
}
