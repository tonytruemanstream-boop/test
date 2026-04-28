/**
 * Provisioning Agent Service — Temporal Worker Entry Point.
 *
 * Registers workflows and activities with the Temporal worker
 * on the registration-orchestrator task queue.
 *
 * Source: REGISTRATION-ORCHESTRATOR-01 §2
 */

import { Worker } from '@temporalio/worker';
import * as workflows from './temporal/workflows';
import * as orgOnboardingActivities from './temporal/activities/org-onboarding';
import * as compensationActivities from './temporal/compensations';
import { REGISTRATION_TASK_QUEUE } from './temporal/shared/types';

async function run(): Promise<void> {
  const worker = await Worker.create({
    workflowsPath: require.resolve('./temporal/workflows'),
    activities: {
      ...orgOnboardingActivities,
      ...compensationActivities,
    },
    taskQueue: REGISTRATION_TASK_QUEUE,
    namespace: 'adia-platform',
  });

  console.log(`Starting Temporal worker on task queue: ${REGISTRATION_TASK_QUEUE}`);
  await worker.run();
}

run().catch((err) => {
  console.error('Worker failed:', err);
  process.exit(1);
});
