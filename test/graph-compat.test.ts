import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, symlinkSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Task, Workflow } from '../src/index.ts';
import { Workflows } from '../src/index.ts';
import { branches } from './graph-worker.ts';
import { worker } from './graph-process.ts';
import { chronology, matrix, until } from './matrix-support.ts';
import { agent, scripted, reply, temp } from './support.ts';

const step = (id: string, needs?: string[]): Task => ({ id, agent, prompt: 'prompt-' + id, needs, verify: x => x === 'OK' });

for (const variant of ['reverse-return', 'same-group-needs', 'concurrent-run-action']) matrix('BC03', variant, async t => {
  const entered: string[] = [], finished: string[] = [];
  const gates = new Map(['first', 'second'].map(key => [key, Promise.withResolvers<void>()]));
  t.after(() => gates.forEach(gate => gate.resolve()));
  const provider = async (prompt: unknown) => {
    const id = JSON.stringify(prompt).includes('prompt-first') ? 'first' : 'second';
    entered.push(id);
    if (variant === 'reverse-return') await gates.get(id)!.promise;
    finished.push(id);
    return reply('OK');
  };
  const script = scripted(provider, provider);
  let effects = 0;
  const flow: Workflow = { name: 'legacy-contract', version: 1, uses: { actions: ['private:write'] },
    resources: { actions: { write: { version: 1, async execute() { effects++; return 'fail'; }, async reconcile() { return { status: 'unknown' }; } } } },
    async run(ctx) {
      if (variant === 'concurrent-run-action') {
        const [model, action] = await Promise.allSettled([ctx.run(step('first')),
          ctx.action({ id: 'write', action: 'private:write', input: null })]);
        assert.equal(model.status, 'fulfilled');
        assert.equal(action.status, 'rejected');
        throw action.reason;
      }
      else {
        const result = await ctx.parallel([step('first'), step('second', variant === 'same-group-needs' ? ['first'] : [])]);
        assert.deepEqual(result.map(s => s.id), ['first', 'second']);
      }
    } };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  if (variant === 'reverse-return') {
    await until(() => entered.length, n => n === 2, 'both old members');
    gates.get('second')!.resolve(); await until(() => finished.length, n => n === 1, 'second returned');
    gates.get('first')!.resolve(); await run.done;
    assert.deepEqual(finished, ['second', 'first']);
  } else if (variant === 'concurrent-run-action') await assert.rejects(run.done, /Await each operation/);
  else assert.deepEqual((await run.done).steps.map(n => [n.id, n.status]).sort(), [['first', 'verified'], ['second', 'blocked']]);
  const expected = { effects: 0, calls: variant === 'reverse-return' ? 2 : 1 };
  const actual = { effects, calls: script.faux.state.callCount };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { entered, finished, code: variant } };
});

matrix('BC03', 'old-route-rejects-graph', async t => {
  const directory = temp(t);
  const flow = branches();
  const owner = new Workflows({ ...scripted(reply('OK'), reply('OK')), directory, workflows: [flow] });
  const run = await owner.start(flow.name, 'test');
  assert.equal((await run.done).status, 'completed');
  const trace: [string, string, number, string][] = [];
  // Exact historical source capsules make this regression runnable without private task artifacts or Git objects.
  for (const [gen, sha] of Object.entries({
    main: '1c6235a63a44543f30d1db5e6a6d4da558e17f46a2dd4406ea26f9ff7c83cb25',
    enhanced: '10599ad66a55b65b6e2d7c9388521c10b8cc276c93497a34265dedda622b5b71'
  })) {
    const archive = fileURLToPath(new URL(`fixtures/graph-compat/${gen}.tar.gz`, import.meta.url));
    assert.equal(createHash('sha256').update(readFileSync(archive)).digest('hex'), sha);
    const root = join(temp(t), gen);
    mkdirSync(root);
    const extracted = spawnSync('tar', ['-xf', archive, '-C', root], { encoding: 'utf8', timeout: 5000 });
    assert.equal(extracted.status, 0, extracted.stderr);
    symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), join(root, 'node_modules'), 'junction');
    const script = `import assert from 'node:assert/strict';
      import { Workflows } from ${JSON.stringify(root + '/src/index.ts')};
      const [directory, id] = process.argv.slice(1);
      let calls = 0;
      const e = new Workflows({ directory, model: { provider: 'faux', modelId: 'faux-1' },
        models: { getModel() { calls++; throw Error('scheduler invoked'); } },
        workflows: [{name:'branches', version:1, async run(){ throw Error('old workflow ran'); }}] });
      assert.deepEqual(e.list(), []);
      await assert.rejects(e.status(id), /unknown workflow id/i);
      await assert.rejects(e.resume(id), /unknown workflow id/i);
      assert.equal(calls, 0); console.log('denied both operations')`;
    const child = spawnSync(process.execPath, ['--input-type=module', '-e', script, directory, run.id],
      { cwd: root, encoding: 'utf8', timeout: 5000 });
    assert.equal(child.status, 0, child.stderr);
    assert.equal(child.stdout.trim(), 'denied both operations');
    assert.equal(existsSync(join(directory, run.id, 'workflow.sqlite')), false);
    trace.push([gen, sha, child.status, child.stdout.trim()]);
  }
  return { expected: ['main', 'enhanced'], actual: trace.map(t => t[0]), trace };
});

matrix('BC03', 'old-graph-chain-reopen', async t => {
  const directory = temp(t);
  const original = worker(t, directory, 'chain');
  const id = await original.receive('run');
  await Promise.all([original.receive('entered', 'A'), original.receive('entered', 'B')]);
  original.child.kill('SIGKILL');
  assert.equal((await original.exit).signal, 'SIGKILL');
  const script = scripted(reply('OK'), reply('OK'));
  const engine = new Workflows({ ...script, directory, workflows: [branches('', undefined, true)] });
  const before = await engine.status(id);
  assert.equal(before.steps[0].status, 'verified');
  const result = await (await engine.resume(id)).done;
  assert.equal(result.status, 'completed');
  assert.deepEqual(result.turns, before.turns);
  assert.deepEqual(result.groups, before.groups);
  const expected = ['group', 'set', 'graph', 'conclude'];
  const actual = result.operations!.map(o => o.kind);
  assert.deepEqual(actual, expected); assert.equal(script.faux.state.callCount, 2);
  return { expected, actual, trace: { calls: script.faux.state.callCount, oldGroup: before.groups, commits: chronology(result) } };
});
