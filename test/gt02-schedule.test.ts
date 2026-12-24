import assert from 'node:assert/strict';
import { fork } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import test, { type TestContext } from 'node:test';
import { type State } from '../src/index.ts';
import { matrix, until } from './matrix-support.ts';
import { temp } from './support.ts';
import { executeProbe, ids, type Job, type Mode, type Observation, type ProbeResult } from './gt02-workload.ts';

const observations = ['none', 'normal', 'slow'] as const;
const modes = ['serial', 'group', 'graph'] as const;
// These are an oracle, not the dispatch or release implementation. Column order: D01/D02/D03/D04/join[/slow].
const entryClock = { serial: [0, 100, 110, 150, 190], group: [0, 0, 100, 100, 140], graph: [0, 0, 10, 10, 100],
  'graph-limit1': [0, 100, 110, 150, 190], unrelated: [0, 0, 10, 10, 100, 0] };
const releaseClock = { serial: [100, 110, 150, 190, 195], group: [100, 10, 140, 140, 145], graph: [100, 10, 50, 50, 105],
  'graph-limit1': [100, 110, 150, 190, 195], unrelated: [100, 10, 50, 50, 105, 160] };
const virtualTest = (mode: Mode, observation: Observation, unrelated = false) => async (t: TestContext) => {
  const key = unrelated ? 'unrelated' : mode;
  const starts = entryClock[key], ends = releaseClock[key], jobs: Job[] = unrelated ? [...ids, 'slow'] : [...ids];
  const probe = await executeProbe(temp(t), mode, observation, { unrelated, async drive({ engine, run, tape, releases, clock }) {
    const resultIds = (state: State) => (state.graphs ? state.graphs[0].nodes : state.steps).filter(n => n.status === 'verified').map(n => n.id);
    const accepted = new Set<string>();
    while (accepted.size < jobs.length) {
      const ready = jobs.filter((_job, i) => starts[i] <= clock.tick);
      const entered = () => tape.filter(x => x.phase === 'enter');
      await until(entered, rows => ready.every(id => rows.some(x => x.job === id)), `GT02 ${key} verified frontier at ${clock.tick}`);
      assert.deepEqual(entered().map(e => e.job).toSorted(), [...ready].sort(), 'work must not enter a future frontier');
      const active = entered().filter(e => !accepted.has(e.job));
      assert.ok(active.length, 'real scheduler must produce at least one active job');
      clock.tick = Math.min(...active.map(e => releases.get(e.job as Job)!.due));
      const due = active.filter(e => releases.get(e.job as Job)!.due === clock.tick);
      for (const e of due) releases.get(e.job as Job)!.release.resolve();
      // The clock cannot advance merely because a provider returned. Await the durable accepted cohort.
      // At the terminal frontier use the already-settled journal result. Two passive
      // opens of the legacy owner lock (driver + observer) need not contend after exit.
      const last = accepted.size + due.length === jobs.length;
      const state = last ? await run.done : await until(() => engine.status(run.id),
        state => due.every(e => resultIds(state).includes(e.job)), 'durable result after virtual release');
      for (const e of due) {
        accepted.add(e.job);
        tape.push({ phase: 'stored', job: e.job, tick: clock.tick, ms: 0 });
      }
      assert.deepEqual(resultIds(state).toSorted(), [...accepted].sort());
    }
  } });
  const at = (phase: string) => jobs.map(j => probe.tape.find(row => row.phase === phase && row.job === j)!.tick);
  const expected = { enters: starts, releases: ends, stored: ends, elapsed: Math.max(...ends), calls: jobs.length, quality: jobs.map(id => `evidence:${id}`),
    status: 'completed', observers: observation !== 'none' };
  const actual = { enters: at('enter'), releases: at('release'), stored: at('stored'), elapsed: probe.virtualElapsed, calls: probe.calls,
    quality: probe.quality, status: probe.status, observers: probe.observations.length > 0 };
  assert.deepEqual(actual, expected);
  if (observation !== 'none') assert.deepEqual(probe.observations.at(-1)!.verified.toSorted(), jobs.toSorted());
  return { expected, actual, trace: { tape: probe.tape, frames: probe.observations, states: probe.events, run: probe.id } };
};
for (const observation of observations)
  for (const mode of [...modes, 'graph-limit1'] as const) matrix('GT02', `virtual.${observation}.${mode}`, virtualTest(mode, observation));
matrix('GT02', 'virtual.unrelated-slow', virtualTest('graph', 'none', true));

type Cell = readonly [Observation, Exclude<Mode, 'graph-limit1'>];
const cells: Cell[] = [['none', 'serial'], ['normal', 'group'], ['slow', 'graph'], ['none', 'group'], ['normal', 'graph'],
  ['slow', 'serial'], ['none', 'graph'], ['normal', 'serial'], ['slow', 'group']];
const template = new URL('./gt02-worker.ts', import.meta.url);
async function real(t: TestContext, cell: Cell, round: number, position: number) {
  const [observation, mode] = cell, root = temp(t), begin = performance.now();
  const p = fork(template, [root, mode, observation], { cwd: root, execArgv: [], stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
  let startup = -1, delivery = -1, record: ProbeResult | undefined;
  p.on('message', (message: { tag: string; result?: ProbeResult }) => {
    if (message.tag === 'boot') startup = performance.now() - begin;
    if (message.tag === 'result') { delivery = performance.now() - begin; record = message.result; }
  });
  const exit = new Promise<{ code: number | null; signal: string | null }>(resolve => p.once('exit', (code, signal) => resolve({ code, signal })));
  const kill = setTimeout(() => p.kill('SIGKILL'), 7500);
  t.after(async () => { clearTimeout(kill); p.kill('SIGKILL'); await exit; });
  const ended = await exit, processMs = performance.now() - begin; clearTimeout(kill);
  assert.deepEqual(ended, { code: 0, signal: null });
  assert.ok(record && startup >= 0 && delivery >= startup && processMs >= delivery);
  const expected = { status: 'completed', calls: 5, retries: 0, turns: 5, quality: ids.map(id => `evidence:${id}`), waits: 0, actionCount: 0,
    observer: observation !== 'none', journal: true };
  const actual = { status: record.status, calls: record.calls, retries: record.retries, turns: record.turns, quality: record.quality,
    waits: record.waits, actionCount: record.actionCount, observer: record.observations.length > 0, journal: record.files.some(f => f[0].endsWith('.sqlite') && Number(f[1]) > 0) };
  assert.deepEqual(actual, expected);
  assert.equal(record.tape.filter(e => e.phase === 'enter').length, 5);
  assert.ok(record.phases.every(job => job.verified >= job.entered && job.entered >= job.eligible - 3 && job.queueMs >= 0));
  if (observation !== 'none') assert.deepEqual(record.observations.at(-1)!.verified.toSorted(), [...ids].sort());
  const trace = { round, position, mode, observation, pid: p.pid!, startup, delivery, processMs, ...record };
  const warm = process.env.WORKFLOW_GT02_WARMUPS;
  if (warm && round === 0) appendFileSync(warm, JSON.stringify(trace) + '\n');
  return { expected, actual, trace };
}
test('GT02 wall warmup: nine independent processes (not matrix samples)', { timeout: 20_000 }, async t => {
  for (const [position, cell] of cells.entries()) await real(t, cell, 0, position);
});
for (let round = 1; round <= 10; round++) {
  const offset = round - 1;
  const sequence = round === 10 ? [...cells].reverse() : [...cells.slice(offset), ...cells.slice(0, offset)];
  for (const [position, cell] of sequence.entries()) matrix('GT02', `real.${cell[0]}.${cell[1]}`, t => real(t, cell, round, position), round);
}
