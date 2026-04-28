# Provisioning Agent Service — Temporal Registration Orchestrator

NestJS service implementing Temporal workflow orchestration for org onboarding
and clinician registration per REGISTRATION-ORCHESTRATOR-01.

## Structure

```
src/temporal/
├── config.ts                    # Namespace, task queue, retry policies, timeouts
├── worker.ts                    # Temporal Worker lifecycle (connect, poll, drain)
├── temporal.module.ts           # NestJS module integration (onModuleInit/Destroy)
├── index.ts                     # Barrel export
├── workflows/
│   ├── orphan-reconciliation-cron.ts   # Cron workflow (*/5 * * * *)
│   └── index.ts
└── activities/
    └── orphan-reconciliation/
        ├── index.ts              # 7 idempotent reconciliation activities
        └── orphan-reconciliation.spec.ts
```

## Configuration

| Variable | Default | Description |
|---|---|---|
| `TEMPORAL_ADDRESS` | `localhost:7233` | Temporal server address |
| `MIGRATION_RECONCILIATION` | `false` | Expand orphan window to 24h for backfill |

## Task Queue

`registration-orchestrator` on namespace `adia-platform`.

## Retry Policy

Initial: 1s, backoff: 2×, max interval: 30s, max attempts: 5.

## Workflow Timeouts

| Workflow | Timeout |
|---|---|
| OrgOnboardingSaga | 45 days |
| ClinicianRegistrationSaga | 20 days |
| OrphanReconciliationCron | 4 minutes |
