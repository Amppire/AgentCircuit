import { randomUUID } from 'node:crypto';

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type State = 'awaiting_approval' | 'queued' | 'running' | 'succeeded'
  | 'rejected' | 'dead_letter' | 'needs_reconciliation';

export interface Database {
  query<Row>(sql: string, params?: unknown[]): Promise<{ rows: Row[] }>;
}

export interface Action {
  id: string;
  tenant: string;
  type: string;
  payload: Json;
  state: State;
  attempt: number;
  result: Json;
  reason: string | null;
}

export interface Submission {
  tenant: string;
  key: string;
  type: string;
  payload: Json;
  approvalRequired?: boolean;
}

export interface Handler {
  /** Choose idempotent only if replays are safe with the same action ID. */
  recovery?: 'manual' | 'idempotent';
  maxAttempts?: number;
  leaseMs?: number;
  execute(action: Action): Promise<Outcome>;
}

/** Failed and retry must establish that this action ID has no committed effect. */
export type Outcome =
  | { status: 'succeeded'; result: Json }
  | { status: 'failed' }
  | { status: 'retry'; afterMs?: number };

export interface ExecutionEvent {
  sequence: string;
  occurredAt: Date;
  previousState: State | null;
  state: State;
  attempt: number;
  actor: string | null;
  reason: string | null;
}

export type AuthorizeReviewer = (actor: string, action: Action) => boolean | Promise<boolean>;

const actionColumns = `id, tenant, action_type AS type, payload, state, attempt, result, reason`;
const maximumInteger = 2_147_483_647;

function integer(value: number, min: number): number {
  if (!Number.isInteger(value) || value < min || value > maximumInteger) {
    throw new RangeError(`Expected an integer between ${min} and ${maximumInteger}`);
  }
  return value;
}

export class AgentCircuit {
  private readonly handlers = new Map<string, Handler>();

  constructor(
    private readonly db: Database,
    private readonly authorizeReviewer: AuthorizeReviewer = () => false,
  ) {}

  register(type: string, handler: Handler): this {
    if (!type || this.handlers.has(type)) throw new Error('Action type must be unique and nonempty');
    integer(handler.maxAttempts ?? 3, 1);
    integer(handler.leaseMs ?? 60_000, 1);
    this.handlers.set(type, { ...handler });
    return this;
  }

  async submit(input: Submission): Promise<Action> {
    const handler = this.handlers.get(input.type);
    if (!handler) throw new Error('Unknown action type');
    if (!input.tenant || !input.key) throw new Error('Tenant and idempotency key are required');
    const approval = input.approvalRequired ?? false;
    const payload = JSON.stringify(input.payload);
    const { rows } = await this.db.query<Action>(`
      INSERT INTO agent_circuit_actions (id, tenant, idempotency_key, action_type, payload,
        approval_required, approval_token, approval_expires_at, recovery, max_attempts, lease_ms, state)
      VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7,
        CASE WHEN $6 THEN clock_timestamp() + interval '24 hours' END, $8, $9, $10,
        CASE WHEN $6 THEN 'awaiting_approval' ELSE 'queued' END)
      ON CONFLICT (tenant, idempotency_key) DO UPDATE SET idempotency_key = EXCLUDED.idempotency_key
      WHERE agent_circuit_actions.action_type = EXCLUDED.action_type
        AND agent_circuit_actions.payload = EXCLUDED.payload
        AND agent_circuit_actions.approval_required = EXCLUDED.approval_required
      RETURNING ${actionColumns}
    `, [randomUUID(), input.tenant, input.key, input.type, payload, approval,
      approval ? randomUUID() : null, handler.recovery ?? 'manual', handler.maxAttempts ?? 3,
      handler.leaseMs ?? 60_000]);
    if (!rows[0]) throw new Error('Idempotency key already belongs to a different submission');
    return rows[0];
  }

  async get(tenant: string, id: string): Promise<Action | undefined> {
    const { rows } = await this.db.query<Action>(`
      SELECT ${actionColumns} FROM agent_circuit_actions WHERE tenant = $1 AND id = $2
    `, [tenant, id]);
    return rows[0];
  }

  async list(tenant: string, state: State, afterId?: string): Promise<Action[]> {
    const { rows } = await this.db.query<Action>(`
      SELECT ${actionColumns} FROM agent_circuit_actions
      WHERE tenant = $1 AND state = $2 AND ($3::uuid IS NULL OR id > $3::uuid)
      ORDER BY id LIMIT 100
    `, [tenant, state, afterId ?? null]);
    return rows;
  }

  async getApprovalToken(tenant: string, id: string, actor: string): Promise<string | undefined> {
    const { rows } = await this.db.query<Action & { token: string }>(`
      SELECT ${actionColumns}, approval_token AS token FROM agent_circuit_actions
      WHERE tenant = $1 AND id = $2 AND state = 'awaiting_approval'
        AND approval_expires_at > clock_timestamp()
    `, [tenant, id]);
    const action = rows[0];
    if (!action) return undefined;
    const { token, ...review } = action;
    if (!await this.authorizeReviewer(actor, review)) return undefined;
    return token;
  }

  async review(input: {
    tenant: string; id: string; actor: string; token: string; decision: 'approve' | 'reject';
  }): Promise<Action | undefined> {
    const action = await this.get(input.tenant, input.id);
    if (action?.state !== 'awaiting_approval' ||
        !await this.authorizeReviewer(input.actor, action)) return undefined;
    const { rows } = await this.db.query<Action>(`
      UPDATE agent_circuit_actions SET state = $5, approval_token = NULL,
        approval_expires_at = NULL, reviewed_by = $4,
        reason = CASE WHEN $5 = 'rejected' THEN 'review_rejected' END
      WHERE tenant = $1 AND id = $2 AND approval_token = $3 AND state = 'awaiting_approval'
        AND approval_expires_at > clock_timestamp()
      RETURNING ${actionColumns}
    `, [input.tenant, input.id, input.token, input.actor,
      input.decision === 'approve' ? 'queued' : 'rejected']);
    return rows[0];
  }

  async recoverExpired(): Promise<Action[]> {
    const { rows } = await this.db.query<Action>(`
      WITH expired AS (
        SELECT id FROM agent_circuit_actions
        WHERE (state = 'running' AND lease_expires_at <= clock_timestamp())
           OR (state = 'awaiting_approval' AND approval_expires_at <= clock_timestamp())
        ORDER BY COALESCE(lease_expires_at, approval_expires_at), id
        LIMIT 100 FOR UPDATE SKIP LOCKED
      )
      UPDATE agent_circuit_actions SET
        state = CASE
          WHEN state = 'awaiting_approval' THEN 'rejected'
          WHEN recovery = 'idempotent' AND attempt < max_attempts THEN 'queued'
          ELSE 'needs_reconciliation'
        END,
        reason = CASE WHEN state = 'awaiting_approval' THEN 'approval_expired' ELSE 'lease_expired' END,
        available_at = clock_timestamp(), lease_id = NULL, lease_expires_at = NULL,
        approval_token = NULL, approval_expires_at = NULL
      WHERE id IN (SELECT id FROM expired)
      RETURNING ${actionColumns}
    `);
    return rows;
  }

  async runNext(): Promise<'idle' | 'processed' | 'lease_lost'> {
    await this.recoverExpired();
    const lease = randomUUID();
    const idempotentTypes = [...this.handlers]
      .filter(([, handler]) => handler.recovery === 'idempotent').map(([type]) => type);
    const { rows } = await this.db.query<Action>(`
      WITH candidate AS (
        SELECT id FROM agent_circuit_actions
        WHERE state = 'queued' AND available_at <= clock_timestamp() AND action_type = ANY($1::text[])
          AND (recovery = 'manual' OR action_type = ANY($3::text[]))
        ORDER BY available_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
      )
      UPDATE agent_circuit_actions SET state = 'running', attempt = attempt + 1, lease_id = $2,
        lease_expires_at = clock_timestamp() + lease_ms * interval '1 millisecond', reason = NULL
      WHERE id = (SELECT id FROM candidate) RETURNING ${actionColumns}
    `, [[...this.handlers.keys()], lease, idempotentTypes]);
    const action = rows[0];
    if (!action) return 'idle';

    let outcome: Outcome | undefined;
    let delay = 0;
    try {
      outcome = await this.handlers.get(action.type)!.execute(action);
      if (outcome.status === 'retry') delay = integer(outcome.afterMs ?? 1_000, 0);
      // Serialize inside the try so an invalid handler result follows the uncertain-outcome path.
      if (outcome.status === 'succeeded') outcome = { ...outcome, result: JSON.parse(JSON.stringify(outcome.result)) };
    } catch {
      outcome = undefined;
    }

    const completed = await this.db.query<{ id: string }>(`
      UPDATE agent_circuit_actions SET state = CASE
        WHEN $3 = 'succeeded' THEN 'succeeded'
        WHEN $3 = 'failed' THEN 'dead_letter'
        WHEN $3 = 'retry' AND attempt >= max_attempts THEN 'dead_letter'
        WHEN attempt < max_attempts AND ($3 = 'retry' OR recovery = 'idempotent') THEN 'queued'
        ELSE 'needs_reconciliation'
      END,
      reason = CASE
        WHEN $3 = 'succeeded' THEN NULL
        WHEN $3 = 'failed' THEN 'handler_failed'
        WHEN $3 = 'retry' AND attempt >= max_attempts THEN 'retry_limit'
        WHEN $3 = 'retry' THEN 'handler_retry'
        ELSE 'outcome_unknown'
      END,
      result = $4::jsonb, available_at = clock_timestamp() + $5 * interval '1 millisecond',
      lease_id = NULL, lease_expires_at = NULL
      WHERE id = $1 AND lease_id = $2 AND state = 'running' AND lease_expires_at > clock_timestamp()
      RETURNING id
    `, [action.id, lease, outcome?.status ?? 'unknown',
      outcome?.status === 'succeeded' ? JSON.stringify(outcome.result) : null,
      outcome ? delay : 1_000]);
    return completed.rows.length ? 'processed' : 'lease_lost';
  }

  async events(tenant: string, id: string, after = '0'): Promise<ExecutionEvent[]> {
    const { rows } = await this.db.query<ExecutionEvent>(`
      SELECT e.sequence::text, e.occurred_at AS "occurredAt", e.previous_state AS "previousState",
        e.state, e.attempt, e.actor, e.reason
      FROM agent_circuit_events e JOIN agent_circuit_actions a ON a.id = e.action_id
      WHERE a.tenant = $1 AND a.id = $2 AND e.sequence > $3::bigint
      ORDER BY e.sequence LIMIT 100
    `, [tenant, id, after]);
    return rows;
  }
}
