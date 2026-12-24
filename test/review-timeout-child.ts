// Process 2 exits before waitTurn can deliver the timeout to the graph. No DB edits.
import { writeSync } from 'node:fs';
import { Harness } from '@earendil-works/pi-durable';
import { Workflows } from '../src/index.ts';
import { retryAfterSibling } from './graph-worker.ts';
import { scripted } from './support.ts';

const [directory, id, task] = process.argv.slice(2);
const script = scripted();
const open = Harness.open;
Harness.open = async (...args) => {
  const h = await open(...args);
  const get = h.getTask.bind(h), wait = h.waitForTask.bind(h);
  function boundary(method: string, taskId: number, status: string) {
    if (String(taskId) !== task || status !== 'aborted') return;
    writeSync(1, JSON.stringify({ method, taskId, state: 'terminal', status, calls: script.faux.state.callCount }));
    process.exit(73);
  }
  h.getTask = async (key, context) => {
    const row = await get(key, context);
    if (row?.state.status === 'terminal') boundary('getTask', row.id, row.state.outcome.status);
    return row;
  };
  h.waitForTask = async (key, context) => {
    const row = await wait(key, context);
    if (row.state.status === 'terminal') boundary('waitForTask', row.id, row.state.outcome.status);
    return row;
  };
  return h;
};
const owner = new Workflows({ ...script, directory, workflows: [retryAfterSibling(240_000)], now: () => 3_600_000 });
await (await owner.resume(id)).done;
throw new Error('Missed B terminal/aborted boundary');
