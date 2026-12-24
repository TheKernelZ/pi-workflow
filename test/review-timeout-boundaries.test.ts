import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import { Harness } from '@earendil-works/pi-durable';
import { Workflows } from '../src/index.ts';
import { graphAdmission } from '../src/graph-run.ts';
import { worker } from './graph-process.ts';
import { branches, retryAfterSibling } from './graph-worker.ts';
import { node } from './matrix-support.ts';
import { reply, scripted, temp } from './support.ts';

for (const variant of ['missing-disposition', 'wrong-task', 'drifted-sibling', 'completed-answer'] as const) {
  test(`R04 timeout admission: ${variant}`, { timeout: 20_000 }, async t => {
    const directory = temp(t), sibling = variant === 'drifted-sibling', completed = variant === 'completed-answer';
    const original = worker(t, directory, sibling ? 'models' : completed ? 'B-answered' : 'B-offline');
    const id = await original.receive('run');
    if (sibling) await Promise.all([original.receive('entered', 'A'), original.receive('entered', 'B')]);
    else if (completed) await original.receive('B-answered', id);
    else await original.receive('entered', 'B');
    assert.ok(original.child.kill('SIGKILL'));
    assert.equal((await original.exit).signal, 'SIGKILL');
    const script = scripted(reply('OK'));
    let now = 3_600_000;
    const opts = { ...script, directory, workflows: [sibling ? branches() : retryAfterSibling(completed ? 300_000 : 240_000)], now: () => now };
    const engine = new Workflows(opts), before = await engine.status(id);
    const [a, b] = before.turns;
    if (sibling || completed) now = Math.max(a.deadline, b.deadline) + 60_000;
    let cutFact;
    if (!completed) {
      const child = fileURLToPath(new URL('round2-timeout-child.ts', import.meta.url));
      const cut = spawnSync(process.execPath, [child, directory, id, String(b.task), sibling ? 'sibling' : 'terminal', String(now)],
        { cwd: directory, timeout: 12_000, encoding: 'utf8' });
      assert.ifError(cut.error);
      assert.equal(cut.signal, 'SIGKILL', cut.stderr);
      cutFact = JSON.parse(cut.stdout);
      assert.equal(cutFact.calls, 0);
      assert.equal(cutFact.taskId, sibling ? a.task : b.task);
      assert.equal(cutFact.status, sibling ? 'dispositions-recorded' : 'aborted');
    }
    const persisted = await engine.status(id);
    if (!completed) {
      assert.equal(persisted.turns[1].timeoutDisposition?.task, b.task);
      if (sibling) assert.equal(persisted.turns[0].timeoutDisposition?.task, a.task);
    }
    let reads = 0;
    const snapshot = graphAdmission.snapshot;
    const inject = t.mock.method(graphAdmission, 'snapshot', async (h: Harness) => {
      const actual = await snapshot(h);
      if (completed || reads) return actual;
      const view = structuredClone(actual);
      assert.deepEqual(view.turns, persisted.turns);
      reads++;
      if (sibling) view.turns[1].graph!.promptHash = 'bad sibling binding';
      else if (variant === 'wrong-task') view.turns[1].timeoutDisposition!.task = a.task;
      else delete view.turns[1].timeoutDisposition;
      return view;
    });
    const open = Harness.open;
    const waits: number[] = [], inspections: number[] = [];
    let aborts = 0;
    const observe = t.mock.method(Harness, 'open', async (...args: Parameters<typeof open>) => {
      const h = await open(...args), wait = h.waitForTask.bind(h), abort = h.abortTask.bind(h), get = h.getTask.bind(h);
      h.waitForTask = (...args) => { waits.push(args[0]); return wait(...args); };
      h.abortTask = (...args) => { aborts++; return abort(...args); };
      h.getTask = (...args) => { inspections.push(args[0]); return get(...args); };
      if (!completed && !sibling) {
        const task = await get(b.task, bg);
        assert.ok(task?.state.status === 'terminal' && task.state.outcome.status === 'aborted');
      }
      return h;
    });
    try {
      const done = (await engine.resume(id)).done;
      if (completed) {
        const state = await done;
        assert.deepEqual([state.status, node(state, 'B')?.status, state.turns.length, state.turns[1].task], ['completed', 'verified', 2, b.task]);
        assert.ok(waits.length <= 1 && waits.every(task => task === b.task));
      } else {
        await assert.rejects(done, sibling ? /turn authority/ : /durable task mismatch|timeout disposition/);
        assert.equal(reads, 1);
        const after = await engine.status(id);
        assert.equal(node(after, 'B')?.status, 'running');
        assert.deepEqual(after.turns, persisted.turns);
        assert.deepEqual(waits, []);
        if (sibling) assert.ok(inspections.includes(a.task));
      }
      assert.deepEqual({ aborts, models: script.faux.state.callCount }, { aborts: 0, models: 0 });
    } finally { inject.mock.restore(); observe.mock.restore(); }
    if (!completed) {
      const healthy = scripted(reply('analysis'), reply('{"action":"block"}'));
      const control = new Workflows({ ...opts, ...healthy });
      const state = await (await control.resume(id)).done;
      assert.equal(state.status, 'blocked');
      assert.equal(node(state, 'B')?.status, 'blocked');
      assert.equal(node(state, 'A')?.status, sibling ? 'blocked' : 'verified');
      assert.deepEqual(state.turns.slice(0, 2), persisted.turns);
      assert.deepEqual(await (await control.resume(id)).done, state);
      assert.equal(healthy.faux.state.callCount, sibling ? 0 : 2);
      t.diagnostic(JSON.stringify({ id, firstPID: original.child.pid, cut: cutFact, reads, waits, aborts,
        unchangedTurns: true, callsDuringRefusal: script.faux.state.callCount, controlCalls: healthy.faux.state.callCount }));
    }
  });
}
