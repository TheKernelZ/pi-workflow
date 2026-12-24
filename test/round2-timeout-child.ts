// Q02: kill this process at the timeout boundary without editing durable state.
import { writeSync } from 'node:fs';
import { Harness } from '@earendil-works/pi-durable';
import { Workflows } from '../src/index.ts';
import { branches, retryAfterSibling } from './graph-worker.ts';
import { scripted } from './support.ts';

const [directory, id, task, variant, clock] = process.argv.slice(2);
if (variant !== 'sibling' && variant !== 'terminal') throw new Error('Unknown timeout boundary');
const sibling = variant === 'sibling';
const script = scripted();
const open = Harness.open;
Harness.open = async (...args) => {
  const h = await open(...args);
  function cut(method: string, taskId: number, status: string): never {
    writeSync(1, JSON.stringify({ method, taskId, state: sibling ? 'disposition' : 'terminal', status, calls: script.faux.state.callCount }));
    process.kill(process.pid, 'SIGKILL');
    throw new Error('Missed cut');
  }
  if (sibling) {
    h.abortTask = async key => cut('before-abort', key, 'dispositions-recorded');
    return h;
  }
  const get = h.getTask.bind(h), wait = h.waitForTask.bind(h);
  function boundary(method: string, taskId: number, status: string) {
    if (String(taskId) === task && status === 'aborted') cut(method, taskId, status);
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
const owner = new Workflows({ ...script, directory, workflows: [sibling ? branches() : retryAfterSibling(240_000)], now: () => Number(clock) });
await (await owner.resume(id)).done;
throw new Error('Missed B terminal/aborted boundary');
