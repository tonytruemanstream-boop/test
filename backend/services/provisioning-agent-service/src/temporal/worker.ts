/**
 * Temporal Worker for the Registration Orchestrator.
 *
 * Connects to the adia-platform namespace and polls the
 * registration-orchestrator task queue. Handles SIGTERM for
 * graceful drain per REGISTRATION-ORCHESTRATOR-01 §2.
 *
 * F-001: Worker infrastructure setup.
 */

import {
  Worker,
  NativeConnection,
} from '@temporalio/worker';
import {
  TEMPORAL_NAMESPACE,
  REGISTRATION_TASK_QUEUE,
  DEFAULT_RETRY_POLICY,
  TEMPORAL_CONNECTION_OPTIONS,
} from './config';

/** Activity imports — F-004 orphan reconciliation activities */
import * as orphanReconciliationActivities from './activities/orphan-reconciliation';

export interface RegistrationWorkerConfig {
  taskQueue?: string;
  namespace?: string;
  address?: string;
}

/**
 * Create and start the Registration Orchestrator Temporal Worker.
 *
 * The worker:
 * - Connects to the adia-platform namespace
 * - Polls the registration-orchestrator task queue
 * - Registers all registration workflows and activities
 * - Handles SIGTERM for graceful shutdown
 */
export async function startRegistrationWorker(
  config: RegistrationWorkerConfig = {},
): Promise<Worker> {
  const namespace = config.namespace ?? TEMPORAL_NAMESPACE;
  const taskQueue = config.taskQueue ?? REGISTRATION_TASK_QUEUE;
  const address = config.address ?? TEMPORAL_CONNECTION_OPTIONS.address;

  const connection = await NativeConnection.connect({
    address,
  });

  const worker = await Worker.create({
    connection,
    namespace,
    taskQueue,
    workflowsPath: require.resolve('./workflows'),
    activities: {
      ...orphanReconciliationActivities,
    },
    retry: {
      initialIntervalInSeconds: DEFAULT_RETRY_POLICY.initialIntervalInSeconds,
      backoffCoefficient: DEFAULT_RETRY_POLICY.backoffCoefficient,
      maximumIntervalInSeconds: DEFAULT_RETRY_POLICY.maximumIntervalInSeconds,
      maximumAttempts: DEFAULT_RETRY_POLICY.maximumAttempts,
    },
  });

  const runPromise = worker.run();

  // Log task queue subscription on start
  console.log(
    `[RegistrationWorker] Connected to namespace=${namespace} task_queue=${taskQueue} — polling started`,
  );

  // SIGTERM handler: drain worker gracefully
  const shutdown = async () => {
    console.log('[RegistrationWorker] SIGTERM received — draining worker');
    worker.shutdown();
    try {
      await runPromise;
    } catch (err) {
      // Shutdown-induced rejection is expected
      if (!(err instanceof Error && err.message.includes('shutdown'))) {
        console.error('[RegistrationWorker] Error during shutdown:', err);
      }
    }
    console.log('[RegistrationWorker] Drain complete — exiting');
    process.exit(0);
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);

  return worker;
}
