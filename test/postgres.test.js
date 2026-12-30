import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFile } from 'node:fs/promises';
import { test } from 'node:test';
import { Client } from 'pg';
import { AgentCircuit } from '../dist/index.js';

const url = process.env.TEST_DATABASE_URL;
assert.ok(url, 'Set TEST_DATABASE_URL to a disposable PostgreSQL database');
const schema = await readFile(new URL('../sql/schema.sql', import.meta.url), 'utf8');

async function setup(t) {
  const namespace = 'ac_' + randomUUID().replaceAll('-', '');
  const db = new Client({ connectionString: url });
  await db.connect();
  t.after(async () => {
    try {
      await db.query(`DROP SCHEMA ${namespace} CASCADE`);
    } finally {
      await db.end();
    }
  });
  await db.query(`CREATE SCHEMA ${namespace}; SET search_path TO ${namespace}`);
  await db.query(schema);
  await db.query('CREATE TABLE downstream_effects (action_id uuid PRIMARY KEY)');
  return { db, namespace };
}

const submission = { tenant: 'tenant', key: 'request', type: 'write', payload: { amount: 10 } };
const expire = (db, action) => db.query(`
  UPDATE agent_circuit_actions SET lease_expires_at = clock_timestamp() - interval '1 second'
  WHERE id = $1
`, [action.id]);

async function crashAfterEffect(t, namespace, recovery) {
  const worker = fork(new URL('./crash-worker.js', import.meta.url), [namespace, recovery]);
  const exited = once(worker, 'exit');
  t.after(async () => {
    worker.kill('SIGKILL');
    await exited;
  });
  const [status] = await Promise.race([
    once(worker, 'message'),
    exited.then(([code]) => { throw new Error(`Worker exited early with code ${code}`); }),
  ]);
  assert.equal(status, 'effect_committed');
  worker.kill('SIGKILL');
  assert.deepEqual(await exited, [null, 'SIGKILL']);
}

for (const recovery of ['manual', 'idempotent']) {
  test(`worker killed after a committed effect with ${recovery} recovery`, { timeout: 15_000 }, async t => {
    const { db, namespace } = await setup(t);
    let executions = 0;
    const circuit = new AgentCircuit(db).register('write', {
      recovery,
      async execute(action) {
        executions++;
        await db.query('INSERT INTO downstream_effects VALUES ($1) ON CONFLICT DO NOTHING', [action.id]);
        return { status: 'succeeded', result: { receipt: action.id } };
      },
    });
    const action = await circuit.submit(submission);
    await crashAfterEffect(t, namespace, recovery);
    assert.equal((await circuit.get(action.tenant, action.id)).state, 'running');
    assert.equal(await circuit.runNext(), 'idle');
    await expire(db, action);
    assert.equal(await circuit.runNext(), recovery === 'manual' ? 'idle' : 'processed');
    const current = await circuit.get(action.tenant, action.id);
    const events = await circuit.events(action.tenant, action.id);
    assert.deepEqual(events.map(event => event.state), recovery === 'manual'
      ? ['queued', 'running', 'needs_reconciliation']
      : ['queued', 'running', 'queued', 'running', 'succeeded']);
    assert.equal(current.state, events.at(-1).state);
    assert.equal(current.attempt, recovery === 'manual' ? 1 : 2);
    assert.equal(executions, recovery === 'manual' ? 0 : 1);
    assert.deepEqual((await db.query('SELECT * FROM downstream_effects')).rows, [{ action_id: action.id }]);
  });
}

test('a stale worker cannot overwrite a newer attempt', async t => {
  const { db } = await setup(t);
  const entered = Promise.withResolvers();
  const release = Promise.withResolvers();
  const first = new AgentCircuit(db).register('write', {
    recovery: 'idempotent',
    async execute() {
      entered.resolve();
      await release.promise;
      return { status: 'succeeded', result: 'stale' };
    },
  });
  const replacement = new AgentCircuit(db).register('write', {
    recovery: 'idempotent',
    async execute() { return { status: 'succeeded', result: 'replacement' }; },
  });
  const action = await first.submit(submission);
  const pending = first.runNext();
  try {
    await Promise.race([entered.promise, pending]);
    await expire(db, action);
    assert.equal(await replacement.runNext(), 'processed');
  } finally {
    release.resolve();
    assert.equal(await pending, 'lease_lost');
  }
  assert.equal((await first.get(action.tenant, action.id)).result, 'replacement');
});

test('approval is tenant scoped, authorized, and consumed once', async t => {
  const { db } = await setup(t);
  const circuit = new AgentCircuit(db, (actor, action) => actor === 'reviewer' && action.tenant === 'tenant')
    .register('write', { async execute() { return { status: 'succeeded', result: true }; } });
  const action = await circuit.submit({ ...submission, approvalRequired: true });
  assert.equal((await circuit.submit({ ...submission, approvalRequired: true })).id, action.id);
  await assert.rejects(circuit.submit({ ...submission, approvalRequired: true, payload: 42 }), /different submission/);
  assert.equal(await circuit.runNext(), 'idle');
  assert.equal(await circuit.getApprovalToken(action.tenant, action.id, 'other'), undefined);
  const token = await circuit.getApprovalToken(action.tenant, action.id, 'reviewer');
  assert.ok(token);
  const review = { tenant: action.tenant, id: action.id, actor: 'reviewer', token, decision: 'approve' };
  assert.equal(await circuit.review({ ...review, tenant: 'other' }), undefined);
  const decisions = await Promise.all([circuit.review(review), circuit.review(review)]);
  assert.equal(decisions.filter(Boolean).length, 1);
  assert.equal(await circuit.runNext(), 'processed');
  const events = await circuit.events(action.tenant, action.id);
  assert.equal(events[1].actor, 'reviewer');
  assert.equal(events.at(-1).state, 'succeeded');
});

test('confirmed retries exhaust into dead letter', async t => {
  const { db } = await setup(t);
  const circuit = new AgentCircuit(db).register('write', {
    maxAttempts: 2,
    async execute() { return { status: 'retry', afterMs: 0 }; },
  });
  const action = await circuit.submit(submission);
  await circuit.runNext();
  await circuit.runNext();
  assert.equal(await circuit.runNext(), 'idle');
  const final = await circuit.get(action.tenant, action.id);
  assert.equal(final.state, 'dead_letter');
  assert.equal(final.reason, 'retry_limit');
  assert.equal(final.attempt, 2);
});

test('an expired last attempt requires reconciliation even for an idempotent handler', async t => {
  const { db, namespace } = await setup(t);
  const circuit = new AgentCircuit(db).register('write', {
    recovery: 'idempotent',
    maxAttempts: 1,
    async execute() { assert.fail('The attempt budget is already exhausted'); },
  });
  const action = await circuit.submit(submission);
  await crashAfterEffect(t, namespace, 'idempotent');
  await expire(db, action);
  assert.equal(await circuit.runNext(), 'idle');
  assert.equal((await circuit.list(action.tenant, 'needs_reconciliation'))[0].id, action.id);
});

test('an expired approval cannot be consumed', async t => {
  const { db } = await setup(t);
  const circuit = new AgentCircuit(db, () => true)
    .register('write', { async execute() { assert.fail('Expired approval must never run'); } });
  const action = await circuit.submit({ ...submission, approvalRequired: true });
  const token = await circuit.getApprovalToken(action.tenant, action.id, 'reviewer');
  await db.query(`
    UPDATE agent_circuit_actions SET approval_expires_at = clock_timestamp() - interval '1 second'
    WHERE id = $1
  `, [action.id]);
  assert.equal(await circuit.review({
    tenant: action.tenant, id: action.id, actor: 'reviewer', token, decision: 'approve',
  }), undefined);
  assert.equal(await circuit.runNext(), 'idle');
  assert.equal((await circuit.get(action.tenant, action.id)).reason, 'approval_expired');
});
