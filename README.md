# AgentCircuit

AgentCircuit is a TypeScript execution queue for agent actions that can change external state. The MVP uses PostgreSQL for durable submissions, approval decisions, worker leases, and execution events.

## Setup

Run `npm ci && npm run build`. Apply [sql/schema.sql](sql/schema.sql) once to the PostgreSQL database using your migration runner. Use PostgreSQL 16 to match the integration tests. The application supplies a query client such as a `pg` pool. Use autocommit for the library's queries so a worker claim commits before the handler runs.

```ts
import { AgentCircuit } from '@amppire/agent-circuit';
import { Pool } from 'pg';

const pool = new Pool({ connectionString: process.env.DATABASE_URL });
const circuit = new AgentCircuit(pool, async (actor, action) => {
  return permissions.canApprove(actor, action.tenant, action.type);
});

circuit.register('issue-credit', {
  recovery: 'idempotent',
  maxAttempts: 3,
  leaseMs: 30_000,
  async execute(action) {
    const receipt = await billing.issueCredit(action.payload, {
      idempotencyKey: action.id,
    });
    return { status: 'succeeded', result: { receiptId: receipt.id } };
  },
});

const action = await circuit.submit({
  tenant: 'accounts',
  key: 'ticket-1842-credit',
  type: 'issue-credit',
  payload: { customer: 'cust-318', amountCents: 1_000 },
  approvalRequired: true,
});
```

In this example, `permissions` and `billing` are application services. Derive tenant and actor from authenticated server-side context and enforce submit permissions there. The example billing service must deduplicate across concurrent calls and retain the idempotency key for the entire recovery window.

- List pending work with `list(tenant, 'awaiting_approval')`. Pass the last returned ID to request the next page.
- After showing the reviewer the stored payload, fetch a token with `getApprovalToken(tenant, id, actor)`. Apply the decision with `review({ tenant, id, actor, token, decision })`. The library rechecks authorization and atomically consumes the token. Tokens expire 24 hours after submission. Keep tokens in trusted application code and out of logs.
- Run `runNext()` repeatedly in workers, backing off on `idle`. Workers recover up to 100 expired actions on each iteration and claim one available action. A separate sweeper can also call `recoverExpired()`.
- Use `get` for action details, `list` for the dead-letter and reconciliation queues, and `events(tenant, id, afterSequence)` for paginated per-action audit history. Events omit payloads, results, approval tokens, and raw exception messages.

## Execution states

| From | To | Trigger |
| --- | --- | --- |
| New submission | `awaiting_approval` or `queued` | Approval policy on submission |
| `awaiting_approval` | `queued` | Authorized approval |
| `awaiting_approval` | `rejected` | Authorized rejection or token expiry |
| `queued` | `running` | Worker claims an attempt and commits a lease |
| `running` | `succeeded` | Handler confirms success under the current lease |
| `running` | `queued` | Handler confirms it is safe to retry with attempts left, or the action supports idempotent replay and its outcome is unknown |
| `running` | `dead_letter` | Handler confirms terminal failure or confirmed retries exhaust the attempt budget |
| `running` | `needs_reconciliation` | Outcome is unknown and either replay is unsafe or attempts are exhausted |

Each tenant and submission key identifies one action. Reusing the key with a different type, JSON payload, or approval requirement fails. Retry policy and lease duration are captured when the action is submitted. PostgreSQL writes each state change and its audit event in the same transaction.

A thrown exception is treated as an unknown outcome. Return `failed` or `retry` only when the handler can establish that no effect for the action ID committed, including on earlier attempts. The default recovery mode is `manual`. With `idempotent` recovery, every attempt gets the same action ID for downstream deduplication. An expired lease prevents stale workers from finalizing database state. A handler can still be running after its lease expires, so bound handler calls and size leases for normal execution time.

Reconciliation is an operator workflow. Inspect the downstream system using the action ID before taking any corrective action. PostgreSQL transactions cover queue state and audit events. A database change inside a handler or a remote API call has its own commit boundary.

This release focuses on the PostgreSQL execution path. Dependency circuit breakers, memory and Redis adapters, lease renewal, automated reconciliation, and live trace streaming are follow-on work.

## Verify

Set `TEST_DATABASE_URL` to a disposable PostgreSQL database where the test user can create schemas, then run `npm test`. The suite uses isolated schemas and kills a separate worker process after its downstream effect commits. It checks both safe replay and reconciliation, stale-worker fencing, approval consumption and expiry, and retry exhaustion.
