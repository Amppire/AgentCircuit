import { Client } from 'pg';
import { AgentCircuit } from '../dist/index.js';

const db = new Client({ connectionString: process.env.TEST_DATABASE_URL });
await db.connect();
await db.query("SELECT set_config('search_path', $1, false)", [process.argv[2]]);
const circuit = new AgentCircuit(db).register('write', {
  recovery: process.argv[3],
  async execute(action) {
    await db.query('INSERT INTO downstream_effects VALUES ($1)', [action.id]);
    process.send('effect_committed');
    await new Promise(() => {});
  },
});
await circuit.runNext();
