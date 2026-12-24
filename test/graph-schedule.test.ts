import assert from 'node:assert/strict';
import { Workflows, initializeGraphCoordination, type GraphAgentNode, type GraphNode, type GraphDefinition, type Workflow, type Json } from '../src/index.ts';
import { agent, scripted, reply, temp } from './support.ts';
import { matrix, nodeWhen, chronology, until } from './matrix-support.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';
import { mkdirSync } from 'node:fs';
import { join } from 'node:path';
import { GraphControl } from '../src/graph-observe.ts';

function gate() { return Promise.withResolvers<void>(); }

const equalDiamond = new Map<boolean, Json>();
for (const reversed of [false, true]) matrix('DG01', reversed ? 'D04-then-D03' : 'D03-then-D04', async t => {
  const ids = ['D01', 'D02', 'D03', 'D04', 'D10'] as const;
  const started = new Map(ids.map(id => [id, gate()]));
  const returned = new Map(ids.map(id => [id, gate()]));
  const release = new Map(ids.map(id => [id, gate()]));
  const trace: string[] = [];
  const slow = async (ctx: unknown) => {
    const match = ids.find(id => JSON.stringify(ctx).includes('unique-' + id));
    assert.ok(match, 'faux actually received an identifying prompt');
    trace.push('entered:' + match);
    started.get(match)!.resolve();
    await release.get(match)!.promise;
    trace.push('returned:' + match);
    returned.get(match)!.resolve();
    return reply('ok-' + match);
  };
  t.after(() => release.forEach(g => g.resolve()));
  const script = scripted(...ids.map(() => slow));
  const node = (id: string, needs: string[] = []): GraphAgentNode => ({
    id, kind: 'agent', agent, prompt: 'unique-' + id, needs, verify: value => value === 'ok-' + id
  });
  const flow: Workflow = { name: 'dependency', version: 1, graphFormat: 1, async run(ctx) {
    const result = await ctx.graph({ id: 'diagnosis', version: 1, generation: 1, nodes: [
      node('D01'), node('D02'), node('D03', ['D02']), node('D04', ['D02']), node('D10', ['D01', 'D03', 'D04'])
    ] });
    assert.deepEqual(result.nodes.map(item => item.id), ids);
    await ctx.conclude({ passed: result.passed, output: null });
  } };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'offline scheduling');
  const { done } = run;
  const premature = done.then(() => { throw new Error('graph ended before releasing barriers'); });
  const seen = (...requested: Array<(typeof ids)[number]>) =>
    Promise.race([Promise.all(requested.map(id => started.get(id)!.promise)), premature]);
  try {
    await seen('D01', 'D02');
    release.get('D02')!.resolve();
    await seen('D03', 'D04');
    const running = await engine.status(engine.list()[0]);
    assert.equal(running.graphs?.[0].nodes.find(n => n.id === 'D02')?.status, 'verified');
    assert.ok(!trace.includes('returned:D01') && !trace.includes('entered:D10'));
    const ordered = reversed ? ['D04', 'D03'] as const : ['D03', 'D04'] as const;
    for (const id of ordered) {
      release.get(id)!.resolve();
      await Promise.race([returned.get(id)!.promise, premature]);
      await nodeWhen(engine, run, id, 'verified');
      trace.push('verified:' + id);
      assert.ok(!trace.includes('entered:D10'));
    }
    assert.ok(!trace.includes('entered:D10'));
    trace.push('release:D01');
    release.get('D01')!.resolve();
    await seen('D10');
    release.get('D10')!.resolve();
    const result = await done;
    assert.equal(result.status, 'completed');
    assert.equal(result.operations?.filter(op => op.kind === 'graph').length, 1);
    assert.equal(script.faux.state.callCount, 5);
    const expected = ids.map(id => [id, 'verified', `ok-${id}`]);
    const actual = result.graphs![0].nodes.map(n => [n.id, n.status, n.output ?? null]);
    assert.deepEqual(actual, expected);
    const other = equalDiamond.get(!reversed);
    if (other) assert.deepEqual(actual, other);
    equalDiamond.set(reversed, actual);
    const e = (id: string) => result.graphEvents!.find(item => item.type === 'verified' && item.node === id)!.seq;
    assert.ok(e('D02') < e(ordered[0]) && e(ordered[0]) < e(ordered[1]) && e(ordered[1]) < e('D01') && e('D01') < e('D10'));
    return { expected, actual, trace: { provider: trace, events: chronology(result) } };
  } finally { release.forEach(g => g.resolve()); }
});

const graphAgent = (id: string): GraphAgentNode => ({ kind: 'agent', id, agent, prompt: 'test-only', verify: () => true });
const invalid: readonly (readonly [string, readonly GraphNode[], GraphDefinition['limits']?])[] = [
  ['cycle', [{ ...graphAgent('a'), needs: ['b'] }, { ...graphAgent('b'), needs: ['a'] }]],
  ['self', [{ ...graphAgent('a'), needs: ['a'] }]],
  ['duplicate-id', [graphAgent('a'), graphAgent('a')]],
  ['missing-needs', [{ ...graphAgent('a'), needs: ['missing'] }]],
  ['future-view', [{ ...graphAgent('a'), view: { results: { b: true as const } } }, graphAgent('b')]],
  ['empty', []],
  ['missing-verifier', [{ ...graphAgent('missing-verifier'), verify: undefined } as unknown as GraphAgentNode]],
  ['concurrency-0', [graphAgent('a')], { total: 0 }],
  ['concurrency-17', [graphAgent('a')], { total: 17 }],
  ['expansion-overflow', [graphAgent('a'), { ...graphAgent('b'), needs: ['a'], expand: { from: 'a', max: 128 } }]]
] as const;
for (const [variant, nodes, limits] of invalid) matrix('DG04', variant, async t => {
  const script = scripted(reply('unused'));
  const flow: Workflow = { name: 'invalid', version: 1, graphFormat: 1, async run(ctx) {
    await ctx.graph({ id: 'g', version: 1, generation: 1, nodes, limits });
  } };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  let denial = '';
  const run = await engine.start(flow.name, 'invalid');
  await assert.rejects(run.done, err => {
    denial = String(err); return /[Gg]raph|[Uu]nauthorized/.test(denial);
  });
  assert.equal(script.faux.state.callCount, 0);
  const state = await engine.status(run.id);
  assert.equal(state.turns.length, 0);
  return { expected: { calls: 0, denied: true }, actual: { calls: script.faux.state.callCount, denied: !!denial }, trace: [denial, chronology(state)] };
});

function sandbox(t: Parameters<typeof temp>[0]) {
  const root = temp(t);
  const domain = join(root, 'coordination');
  mkdirSync(domain);
  const coordination = coordinationAt(domain);
  initializeGraphCoordination(coordination);
  return { directory: join(root, 'runs'), coordination };
}

matrix('DG02', 'hold-F09-release-F10-F11-then-F09', async t => {
  const entered9 = gate(), entered10 = gate(), release9 = gate(), release10 = gate();
  const trace: string[] = [];
  t.after(() => { release9.resolve(); release10.resolve(); });
  let enters12 = 0;
  const script = scripted(async () => { trace.push('F09 entered'); entered9.resolve(); await release9.promise; return reply('OK'); });
  const flow = graphFlow([
    { ...graphAgent('F09'), verify: pass },
    { id: 'F10', kind: 'action', action: 'private:cpu', input: 'tree', verify: pass },
    { id: 'F11', kind: 'action', action: 'private:functional', input: 'tree', needs: ['F10'], verify: pass },
    { id: 'F12', kind: 'reduce', needs: ['F09', 'F10', 'F11'], reduce() { enters12++; trace.push('F12 entered'); return 'OK'; }, verify: pass }
  ], {}, {
    cpu: localAction(async () => { trace.push('F10 entered'); entered10.resolve(); await release10.promise; return 'OK'; }),
    functional: localAction(() => { trace.push('F11 entered'); return 'OK'; })
  });
  const engine = new Workflows({ ...script, ...sandbox(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  await Promise.race([Promise.all([entered9.promise, entered10.promise]), run.done.then(() => assert.fail('did not enter both executors'))]);
  trace.push('F10 release'); release10.resolve();
  const mid = await nodeWhen(engine, run, 'F11', 'verified');
  assert.equal(mid.graphs![0].nodes.find(n => n.id === 'F09')?.status, 'running');
  assert.equal(enters12, 0);
  trace.push('F11 verified'); trace.push('F09 release'); release9.resolve();
  const final = await run.done;
  assert.equal(final.status, 'completed'); assert.equal(enters12, 1);
  return { expected: [0, 1], actual: [Number(mid.graphs![0].nodes.find(n => n.id === 'F12')?.status === 'verified'), enters12],
    trace: { executor: trace, events: chronology(final) } };
});

for (const variant of ['diamond-failed', 'optional-skip', 'independent-island']) matrix('DG03', variant, async t => {
  const tried: string[] = [];
  const outcome = variant === 'optional-skip' ? 'skipped' : 'blocked';
  const script = variant === 'optional-skip' ? scripted(reply('bad'), reply('summary'), reply('{"action":"skip"}')) : scripted();
  const reducer = (id: string, needs: string[], output = 'OK'): GraphNode => ({ id, kind: 'reduce', needs,
    reduce: () => { tried.push(id); return output; }, verify: pass });
  const bad: GraphNode = variant === 'optional-skip' ? { ...graphAgent('bad'), needs: ['root'], optional: true,
    verify: pass, recovery: { analysis: agent, coordinator: agent, maxRetries: 1 } } : reducer('bad', ['root'], 'bad');
  const flow = graphFlow([reducer('join', ['bad', 'good']), reducer('good', ['root']), bad, reducer('root', []),
    reducer('off', variant === 'independent-island' ? [] : ['good'])]);
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start(flow.name, 'test')).done;
  const expected = ['blocked', 'verified', outcome, 'verified', 'verified'];
  const actual = state.graphs![0].nodes.map(n => n.status);
  assert.deepEqual(actual, expected); assert.ok(!tried.includes('join'));
  assert.equal(state.status, 'blocked'); assert.equal(state.conclusion?.passed, false);
  return { expected, actual, trace: [tried, chronology(state), script.faux.state.callCount] };
});

for (const amount of [128, 129, 256, 257]) matrix('DG04', (amount > 200 ? 'operations-' : 'steps-') + amount, async t => {
  const steps = amount < 200, within = amount === 128 || amount === 256;
  let effects = 0;
  const script = scripted(reply('OK'));
  const flow: Workflow = { name: 'bounds', version: 1, graphFormat: 1, async run(ctx) {
    if (!steps) for (let i = 0; i < amount - 2; i++) await ctx.set('same', i);
    const nodes: GraphNode[] = steps ? Array.from({ length: amount }, (_, i) => ({ id: 'n' + i, kind: 'reduce',
      reduce() { effects++; return 'OK'; }, verify: pass })) : [graphAgent('sole')];
    await ctx.graph({ id: 'limit', version: 1, generation: 1, nodes });
    await ctx.conclude({ passed: true, output: null });
  } };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  if (within) assert.equal((await run.done).status, 'completed');
  else await assert.rejects(run.done, /limit|Invalid graph definition/);
  const state = await engine.status(run.id);
  const expected = { effects: steps && within ? 128 : 0, calls: steps ? 0 : 1, complete: within };
  const actual = { effects, calls: script.faux.state.callCount, complete: state.status === 'completed' };
  assert.deepEqual(actual, expected);
  if (!steps) assert.equal(state.operations?.length, 256);
  return { expected, actual, trace: { operations: state.operations?.length ?? 0, graph: chronology(state) } };
});

for (const variant of ['limit-1', 'default-4', 'high-16']) matrix('DG05', variant, async t => {
  const ids = Array.from({ length: 8 }, (_, i) => `agent-${i}`);
  const names = ['one', 'two', 'three', 'four', 'five'];
  const release = new Map([...ids, ...names].map(id => [id, gate()]));
  t.after(() => release.forEach(g => g.resolve()));
  const trace: (string | number)[][] = [];
  const active = new Set<string>();
  const started: string[] = [];
  const peak = [0, 0, 0];
  async function hold(id: string) {
    assert.ok(!started.includes(id));
    started.push(id); active.add(id);
    const models = [...active].filter(key => key.startsWith('agent')).length;
    const values = [active.size, models, active.size - models];
    for (let i = 0; i < 3; i++) peak[i] = Math.max(peak[i], values[i]);
    trace.push(['entered', id, ...values]);
    await release.get(id)!.promise;
    active.delete(id); trace.push(['returned', id]);
    return 'OK';
  }
  const provider = async (ctx: unknown) => {
    const id = ids.find(id => JSON.stringify(ctx).includes('limit-' + id));
    assert.ok(id); return reply(await hold(id));
  };
  const script = scripted(...ids.map(() => provider));
  const limits = variant === 'limit-1' ? { total: 1 } : variant === 'high-16' ? { total: 16, agent: 8, action: 5 } : undefined;
  const flow = graphFlow([...ids.map(id => ({ ...graphAgent(id), prompt: 'limit-' + id })), ...names.map((id): GraphNode => ({
    id, kind: 'action', action: `private:${id}`, input: id, verify: pass
  }))], { limits }, Object.fromEntries(names.map(id => [id, localAction(() => hold(id), id)])));
  const env = sandbox(t);
  const engine = new Workflows({ ...script, ...env, workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  const firstWave = variant === 'limit-1' ? 1 : variant === 'default-4' ? 4 : 13;
  await until(() => active.size, n => n >= firstWave, 'filled concurrency');
  await until(() => engine.status(run.id), st => st.graphs![0].nodes.filter(n => n.status === 'running').length === firstWave, 'first-wave admission');
  assert.equal(active.size, firstWave);
  // Drain Agents first, keeping the Action barriers closed so their class cap is measured independently.
  ids.forEach(id => release.get(id)!.resolve());
  const actions = variant === 'limit-1' ? 1 : variant === 'default-4' ? 2 : 5;
  await until(() => [...active].filter(id => names.includes(id)).length, n => n >= actions, 'filled action concurrency');
  names.forEach(id => release.get(id)!.resolve());
  const state = await run.done;
  const expected = [firstWave, variant === 'limit-1' ? 1 : variant === 'default-4' ? 4 : 8, actions];
  assert.deepEqual(peak, expected); assert.equal(started.length, 13); assert.equal(state.status, 'completed');
  return { expected, actual: peak, trace: { calls: started, barriers: trace, events: chronology(state) } };
});

for (const [variant, fixed, decision, success] of [['timeout-analysis-decision-retry', false, 'retry', true],
  ['pinned-resume', true, 'resume', true], ['pinned-reject-replacement', true, 'retry', false]] as const) matrix('DG06', variant, async t => {
  let aborted = 0;
  const script = scripted(async (_ctx, options) => {
    const signal = options!.signal!;
    if (!signal.aborted) await new Promise<void>(resolve => signal.addEventListener('abort', () => resolve(), { once: true }));
    aborted++; return reply('not accepted');
  }, reply('summary'), reply(JSON.stringify({ action: decision })), reply('OK'));
  const flow: Workflow = { name: 'recovery-limits', version: 1, graphFormat: 1, async run(ctx) {
    const common = { kind: 'agent' as const, id: 'job', prompt: 'held at provider', verify: pass,
      timeoutMs: 120, recovery: { analysis: agent, coordinator: agent, maxRetries: 1 } };
    const spec: GraphAgentNode = fixed ? { ...common, handle: await ctx.spawn('slot', agent) } : { ...common, agent };
    const result = await ctx.graph({ id: 'recovery', version: 1, generation: 1, limits: { total: 1 }, nodes: [spec] });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start(flow.name, 'test')).done;
  const phases = state.turns.map(turn => turn.graph?.phase ?? 'missing');
  const expected = { phases: success ? ['work', 'analysis', 'decision', 'work'] : ['work', 'analysis', 'decision'],
    status: success ? 'completed' : 'blocked', aborted: 1 };
  const actual = { phases, status: state.status, aborted };
  assert.deepEqual(actual, expected);
  if (success) assert.equal(state.turns[0].conversation === state.turns[3].conversation, fixed);
  return { expected, actual, trace: chronology(state) };
});

for (const [variant, keys, expected] of [
  ['size-0', [], []], ['size-1', ['b'], ['b']], ['size-2', ['b', 'a'], ['a', 'b']],
  ['size-limit', ['c', 'a', 'b'], ['a', 'b', 'c']], ['size-over', ['a', 'b', 'c', 'd'], null],
  ['duplicate-key', ['a', 'a'], null]
] as const) matrix('DG07', variant, async t => {
  const entered: string[] = [];
  const provider = (ctx: unknown) => {
    const found = /\\"instance\\":\\"([a-z])\\"/.exec(JSON.stringify(ctx))?.[1];
    assert.ok(found); entered.push(found); return reply('OK');
  };
  const script = scripted(provider, provider, provider);
  const flow = graphFlow([
    { id: 'split', kind: 'reduce', reduce: () => ({ keys: [...keys], empty: keys.length === 0 }), verify: () => true },
    { ...graphAgent('part'), needs: ['split'], expand: { from: 'split', field: 'keys', max: 3 }, verify: pass },
    { id: 'empty-route', kind: 'reduce', reduce: () => 'OK', needs: ['split'], when: { node: 'split', field: 'empty', equals: true }, verify: pass },
    { id: 'join', kind: 'reduce', selectedNeeds: { nodes: ['part', 'empty-route'] }, reduce: () => 'OK', verify: pass }
  ]);
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const state = await (await engine.start(flow.name, 'test')).done;
  const closed = state.graphs![0].manifests.part;
  const want = { keys: [...(expected ?? [])], calls: expected?.length ?? 0, terminal: expected ? 'completed' : 'blocked' };
  const got = { keys: closed.keys, calls: script.faux.state.callCount, terminal: state.status };
  assert.deepEqual(got, want);
  assert.deepEqual(entered.toSorted(), expected ?? []);
  const events = state.graphEvents!;
  const manifest = events.find(e => e.type === 'manifest')!;
  assert.ok(events.filter(e => e.type === 'running' && e.node?.startsWith('part@')).every(e => e.seq > manifest.seq));
  return { expected: want, actual: got, trace: { entered, events: chronology(state) } };
});

matrix('DG07', 'restart-after-route', async t => {
  const directory = temp(t);
  let splits = 0;
  const flow = graphFlow([
    { id: 'route', kind: 'reduce', reduce: () => { splits++; return ['b', 'a']; }, verify: x => Array.isArray(x) },
    { id: 'part', kind: 'wait', wait: 'input', message: 'simulated receipt', needs: ['route'], expand: { from: 'route', max: 2 },
      verify: (x, view) => x === view.instance },
    { id: 'join', kind: 'reduce', needs: ['part'], reduce: () => 'OK', verify: pass }
  ]);
  const create = () => new Workflows({ ...scripted(), directory, workflows: [flow] });
  const first = create();
  const run = await first.start(flow.name, 'test');
  const before = await run.done;
  assert.equal(before.status, 'waiting');
  assert.equal(splits, 1);
  const reopened = create();
  for (const node of before.graphs![0].nodes.filter(n => n.id === 'part')) {
    await reopened.respond(run.id, node.wait!.key, { type: 'answer', value: node.instance! });
  }
  const state = await (await reopened.resume(run.id)).done;
  assert.equal(state.status, 'completed'); assert.equal(splits, 1);
  assert.deepEqual(before.graphs![0].manifests, state.graphs![0].manifests);
  const instances = (s: typeof state) => s.graphs![0].nodes.map(n => [n.id, n.key, n.instance ?? null]);
  assert.deepEqual(instances(before), instances(state));
  return { expected: instances(before), actual: instances(state), trace: { splits, events: chronology(state) } };
});

// Independent topological oracle walks prerequisites recursively; actual entered calls must agree with committed facts.
function random(seed: number) {
  let x = seed;
  return () => { x = (Math.imul(x, 1664525) + 1013904223) >>> 0; return x / 2 ** 32; };
}

for (let seed = 1; seed <= 100; seed++) matrix('DG08', `seed-${String(seed).padStart(3, '0')}`, async t => {
  const rng = random(seed);
  const notify = GraphControl.prototype.notify;
  let duplicateSignals = 0;
  t.mock.method(GraphControl.prototype, 'notify', function (this: GraphControl) {
    notify.call(this); notify.call(this); duplicateSignals++;
  });
  const ids = Array.from({ length: 6 + (seed % 3) }, (_, i) => `n${i}`);
  const modelLimit = 2 + (seed % 3);
  const defs = new Map(ids.map((id, i) => [id, { needs: ids.slice(0, i).filter(() => rng() < 0.33), ok: rng() < 0.78 }]));
  const expect = (id: string): boolean => defs.get(id)!.ok && defs.get(id)!.needs.every(expect);
  const callable = ids.filter(id => defs.get(id)!.needs.every(expect)).sort();
  const completed = new Set<string>();
  const inFlight = new Set<string>();
  const entered: string[] = [];
  const trace: (string | number)[][] = [];
  const releases = new Map(ids.map(id => [id, gate()]));
  t.after(() => releases.forEach(g => g.resolve()));
  const provider = async (ctx: unknown) => {
    const id = /seed-node-(n\d+)/.exec(JSON.stringify(ctx))?.[1];
    assert.ok(id && defs.has(id));
    assert.ok(!entered.includes(id));
    entered.push(id); inFlight.add(id);
    trace.push(['entered', id, inFlight.size]);
    assert.ok(inFlight.size <= modelLimit);
    await releases.get(id)!.promise;
    inFlight.delete(id);
    trace.push(['returned', id]);
    return reply(defs.get(id)!.ok ? 'OK' : 'bad');
  };
  const script = scripted(...ids.map(() => provider));
  const nodes = ids.toReversed().map(id => ({ ...graphAgent(id), prompt: `seed-node-${id}`, needs: defs.get(id)!.needs, verify: pass }));
  const flow = graphFlow(nodes, { limits: { total: modelLimit } });
  const engine = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
  const run = await engine.start(flow.name, 'test');
  // Release only actual model entries, varying order. The gate opens while the scheduler can be waiting for a wakeup.
  while (completed.size < callable.length) {
    await until(() => [...inFlight].filter(id => !completed.has(id)), list => list.length > 0, `seed ${seed} entered`);
    const available = [...inFlight].filter(id => !completed.has(id)).sort();
    const id = available[Math.floor(rng() * available.length)];
    completed.add(id);
    releases.get(id)!.resolve();
    await nodeWhen(engine, run, id, defs.get(id)!.ok ? 'verified' : 'blocked');
  }
  const state = await run.done;
  const result = state.graphs![0];
  const expected = { called: callable, nodes: nodes.map(node => [node.id, expect(node.id) ? 'verified' : 'blocked']) };
  const actual = { called: entered.toSorted(), nodes: result.nodes.map(n => [n.id, n.status]) };
  assert.deepEqual(actual, expected);
  assert.ok(duplicateSignals >= entered.length);
  for (const id of entered) {
    const running = state.graphEvents!.find(e => e.type === 'running' && e.node === id)!;
    for (const required of defs.get(id)!.needs) {
      const verified = state.graphEvents!.find(e => e.type === 'verified' && e.node === required);
      assert.ok(verified && verified.seq < running.seq);
    }
  }
  return { expected, actual, trace: { seed, limit: modelLimit, edges: [...defs].map(([id, d]) => [id, d.needs, d.ok]),
    executor: trace, duplicateSignals, commits: chronology(state) } };
});
