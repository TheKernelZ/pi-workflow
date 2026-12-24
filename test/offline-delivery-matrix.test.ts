import assert from 'node:assert/strict';
import { join } from 'node:path';
import { initializeGraphCoordination, Workflows, type Run, type State } from '../src/index.ts';
import { offlineDelivery, offlineDeliveryRework, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { object, OfflineTarget } from '../examples/offline/support.ts';
import { chronology, matrix, node, nodeWhen } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

const frozen: DeliveryFixture = { parent: 'parent-1', tree: 'tree-2', host: 'cpu-box', checkout: 'worktree-cpu',
  diff: ['diff --git a/a b/a', '+++ b/a', '+sample'], reads: [2, 0, 1], plan: ['typecheck', 'test'],
  cpu: 'pass', functionalTree: 'tree-2', approve: true };
function fixture(t: Parameters<typeof temp>[0], f: DeliveryFixture, patch: { actualDiff?: string[]; parent?: string; staged?: string } = {}) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'fake-target.sqlite'));
  t.after(() => sink.close());
  sink.seed('parent', patch.parent ?? f.parent); sink.seed('staged', patch.staged ?? f.tree); sink.seed('remote', f.parent);
  sink.seedDiff(f.tree, patch.actualDiff ?? f.diff);
  const coordination = { directory: root, domain: 'offline-delivery', version: 1,
    resources: { 'diff-review': {}, 'cpu-checkout': {}, commit: {}, push: {}, image: {}, 'source-checkout': {}, 'repro-checkout': {},
      upstream: {}, official: {}, 'implementation-plan': {}, 'test-plan': {}, implementation: {} }, resolve: ({ key }: { key: string }) => key };
  initializeGraphCoordination(coordination);
  const script = scripted();
  return { sink, engine: (flow: ReturnType<typeof offlineDelivery>) => new Workflows({ ...script, directory: join(root, 'runs'), workflows: [flow], coordination }) };
}
async function settle(engine: Workflows, run: Run, beforeResume?: (state: State) => void) {
  let state = await run.done;
  for (let i = 0; i < 8 && (state.status === 'waiting' || state.status === 'interrupted'); i++) {
    beforeResume?.(state);
    for (const pending of state.graphs!.at(-1)!.nodes.filter(n => n.status === 'awaiting_response')) {
      await engine.respond(run.id, pending.wait!.key, { type: 'approve' });
    }
    state = await (await engine.resume(run.id)).done;
  }
  return state;
}
const execute = (sink: OfflineTarget, resource: string) => sink.activity().filter(line => line.target === resource && line.phase === 'execute').length;

for (const variant of ['F09-held', 'F09-first']) matrix('FX02', variant, async t => {
  const { sink, engine } = fixture(t, frozen);
  const entered = ['review', 'cpu', 'functional'].map(() => Promise.withResolvers<void>());
  const release = ['review', 'cpu', 'functional'].map(() => Promise.withResolvers<void>());
  t.after(() => release.forEach(entry => entry.resolve()));
  const trace: string[] = [];
  const hold = (stage: string, i: number) => async () => {
    trace.push('entered ' + stage); entered[i].resolve(); await release[i].promise;
  };
  const flow = offlineDelivery(frozen, sink, { review: hold('F09', 0), cpu: hold('F10', 1), functional: hold('F11', 2) });
  const w = engine(flow), run = await w.start(flow.name, 'offline');
  const finish = async (which: number, stage: string) => { trace.push('release ' + stage); release[which].resolve(); await nodeWhen(w, run, stage, 'verified'); };
  try {
    await Promise.all(entered.slice(0, 2).map(entry => entry.promise));
    assert.equal(node(await w.status(run.id), 'F12')!.status, 'pending');
    if (variant === 'F09-first') {
      await finish(0, 'F09');
      assert.equal(execute(sink, 'functional'), 0);
      assert.equal(node(await w.status(run.id), 'F12')!.status, 'pending');
    }
    await finish(1, 'F10');
    await entered[2].promise;
    await finish(2, 'F11');
    if (variant === 'F09-held') {
      const state = await w.status(run.id);
      assert.equal(node(state, 'F09')!.status, 'running');
      assert.equal(node(state, 'F12')!.status, 'pending');
      assert.equal(execute(sink, 'commit'), 0);
      await finish(0, 'F09');
    }
    const done = await settle(w, run);
    const f10 = object(node(done, 'F10')!.output), f11 = object(node(done, 'F11')!.output);
    const expected = { checkout: frozen.checkout, tree: frozen.tree, host: frozen.host, commit: 1, status: 'completed' };
    const actual = { checkout: String(f11.checkout), tree: String(f11.preTree), host: String(f11.host), commit: execute(sink, 'commit'), status: done.status };
    assert.deepEqual(actual, expected);
    assert.equal(f11.cpuReceipt, f10.receipt); assert.equal(f11.postTree, frozen.tree);
    assert.ok(trace.indexOf('release F10') < trace.indexOf('entered F11'));
    assert.ok(trace.indexOf('entered F09') < trace.indexOf('release F10'));
    assert.ok(trace.indexOf('entered F10') < trace.indexOf('release F09'));
    return { expected, actual, trace: { barriers: trace, external: sink.activity(), commits: chronology(done) } };
  } finally { release.forEach(entry => entry.resolve()); await run.done.catch(() => {}); }
});

for (const [variant, retest] of [
  ['wrong-checkout', { checkout: 'wrong-checkout' }], ['wrong-host', { host: 'other-host' }],
  ['wrong-tree', { tree: 'foreign-tree' }], ['wrong-command', { commands: ['test-other'] }], ['wrong-cpu-receipt', { cpuReceipt: 'foreign-receipt' }],
  ['wrong-pre-retest-tree', { preTree: 'old-tree' }], ['wrong-post-retest-tree', { postTree: 'old-tree' }]
] as const) matrix('FX02', variant, async t => {
  const f: DeliveryFixture = { ...frozen, retest: 'commands' in retest ? { ...retest, commands: [...retest.commands] } : retest }, { sink, engine } = fixture(t, f);
  const flow = offlineDelivery(f, sink), w = engine(flow);
  const state = await settle(w, await w.start(flow.name, 'offline'));
  assert.equal(node(state, 'F09')!.status, 'verified'); assert.equal(node(state, 'F10')!.status, 'verified');
  const expected = { recomputed: 1, stage: 'blocked', review: 'blocked', writes: 0, remote: frozen.parent };
  const actual = { recomputed: execute(sink, 'functional'), stage: node(state, 'F11')!.status, review: node(state, 'F12')!.status,
    writes: execute(sink, 'commit'), remote: String(sink.ref('remote')) };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { alternate: variant, external: sink.activity(), transitions: chronology(state) } };
});

for (const [variant, sources, actualDiff, approved, coverage] of [
  ['first-line', [0], undefined, true, 1], ['gap', [0, 2], undefined, true, 2], ['duplicate-page', [0, 0, 2], undefined, true, 2],
  ['wrong-digest', [0, 1, 2], ['diff --git a/a b/a', '+++ b/a', '+modified'], true, 3],
  ['binary', [0, 1, 2], undefined, true, 2], ['full-reordered-approved', [2, 0, 1], undefined, true, 3],
  ['full-no-decision', [0, 1, 2], undefined, false, 3]
] as const) matrix('FX03', variant, async t => {
  const f = { ...frozen, reads: [...sources], approve: approved,
    diff: variant === 'binary' ? [...frozen.diff.slice(0, 2), 'binary\0x'] : frozen.diff };
  const { sink, engine } = fixture(t, f, { actualDiff: actualDiff && [...actualDiff] });
  const flow = offlineDelivery(f, sink), w = engine(flow);
  const state = await settle(w, await w.start(flow.name, 'offline'));
  const review = object(node(state, 'F09')!.output);
  const commit = variant === 'full-reordered-approved' ? 1 : 0;
  const expected = { coverage, verifiedRange: variant.startsWith('full-'), commit, remote: commit ? frozen.tree : frozen.parent };
  const actual = { coverage: Number(review.covered), verifiedRange: review.complete === true, commit: execute(sink, 'commit'), remote: String(sink.ref('remote')) };
  assert.deepEqual(actual, expected);
  assert.deepEqual(sink.diffReads(f.tree), [...sources]);
  assert.equal(state.status, commit ? 'completed' : 'blocked');
  return { expected, actual, trace: { requested: [...sources], readback: sink.diffReads(f.tree), manifest: String(review.diffHash),
    external: sink.activity(), transitions: chronology(state) } };
});

for (const variant of ['parent-drift', 'staged-mismatch', 'lost-response-exact-ref', 'wrong-ref-sha'] as const) matrix('FX05', variant, async t => {
  const drift = variant === 'parent-drift' || variant === 'staged-mismatch';
  const f = { ...frozen, losePush: !drift }, { sink, engine } = fixture(t, f,
    { parent: variant === 'parent-drift' ? 'new-parent' : undefined, staged: variant === 'staged-mismatch' ? 'changed-staging' : undefined });
  const flow = offlineDelivery(f, sink), w = engine(flow);
  let losses = 0;
  const state = await settle(w, await w.start(flow.name, 'offline'), interim => {
    if (interim.status === 'interrupted') {
      losses++; assert.equal(sink.ref('remote'), frozen.tree);
      assert.equal(node(interim, 'F14')!.action!.receipt, undefined);
      if (variant === 'wrong-ref-sha') assert.equal(sink.update('remote', frozen.tree, 'unrelated-ref'), true);
    }
  });
  const consistent = variant === 'lost-response-exact-ref';
  const expected = { losses: drift ? 0 : 1, push: drift ? 0 : 1, checks: drift ? 0 : 1, image: consistent ? 1 : 0,
    remote: drift ? frozen.parent : consistent ? frozen.tree : 'unrelated-ref', outcome: consistent ? 'completed' : 'blocked' };
  const actual = { losses, push: execute(sink, 'push'), checks: sink.activity().filter(row => row.target === 'push' && row.phase === 'reconcile').length,
    image: execute(sink, 'image'), remote: String(sink.ref('remote')), outcome: state.status };
  assert.deepEqual(actual, expected);
  assert.equal(sink.ref('parent'), drift ? variant === 'parent-drift' ? 'new-parent' : frozen.parent : frozen.tree);
  return { expected, actual, trace: { external: sink.activity(), events: chronology(state) } };
});

for (const [variant, image] of [['local-happy', {}], ['wrong-base', { base: 'foreign-base' }], ['wrong-tag', { tag: 'foreign-tag' }],
  ['wrong-commit', { commit: 'foreign-tree' }], ['wrong-image-id', { smokeId: 'foreign-image' }], ['smoke-failure', { smoke: false }]] as const)
  matrix('FX06', variant, async t => {
    const f = { ...frozen, image }, { sink, engine } = fixture(t, f);
    const flow = offlineDelivery(f, sink), w = engine(flow);
    const state = await settle(w, await w.start(flow.name, 'offline'));
    const expected = { result: variant === 'local-happy' ? 'completed' : 'blocked', localStages: ['commit', 'push', 'image'], deployments: 0 };
    const actual = { result: state.status, localStages: sink.activity().filter(row => row.phase === 'execute' &&
      expected.localStages.includes(row.target)).map(row => row.target), deployments: execute(sink, 'deploy') };
    assert.deepEqual(actual, expected);
    assert.deepEqual(state.graphEvents!.filter(e => e.type === 'verified' && ['F12', 'F13', 'F14', 'F15'].includes(e.node!)).map(e => e.node),
      variant === 'local-happy' ? ['F12', 'F13', 'F14', 'F15'] : ['F12', 'F13', 'F14']);
    return { expected, actual, trace: { external: sink.activity(), transitions: chronology(state) } };
  });

for (const trigger of ['known', 'unknown'] as const) for (const resource of ['independent', 'shared'] as const)
  for (const official of ['required', 'unnecessary', 'approved-skip'] as const)
    for (let round = 1; round <= (resource === 'shared' ? 10 : 1); round++) matrix('FX01', `${trigger}.${resource}.${official}`, async t => {
      const f: DeliveryFixture = { ...frozen, approve: false, prepare: { trigger, resource, official, skipAuthorized: true } };
      const { sink, engine } = fixture(t, f);
      sink.seed('prepared', f.parent);
      const names = ['local', 'reproduce', 'implementationPlan', 'testPlan'] as const;
      const gates = Object.fromEntries(names.map(name => [name, { entered: Promise.withResolvers<void>(), release: Promise.withResolvers<void>() }])) as
        Record<typeof names[number], { entered: PromiseWithResolvers<void>; release: PromiseWithResolvers<void> }>;
      const order: string[] = [];
      const hold = (name: typeof names[number]) => async () => { order.push('enter:' + name); gates[name].entered.resolve(); await gates[name].release.promise; };
      const letGo = (name: typeof names[number]) => { order.push('release:' + name); gates[name].release.resolve(); };
      const flow = offlineDelivery(f, sink, { local: hold('local'), reproduce: hold('reproduce'), implementationPlan: hold('implementationPlan'), testPlan: hold('testPlan') });
      const w = engine(flow), first = await w.start(flow.name, 'offline frozen delivery');
      let run = first;
      try {
        await Promise.race([gates.local.entered.promise, first.done.then(() => assert.fail('F02 did not run'))]);
        const overlaps = trigger === 'known' && resource === 'independent';
        if (overlaps) await gates.reproduce.entered.promise;
        else {
          const intermediate = resource === 'shared' && trigger === 'known' ? await nodeWhen(w, first, 'F04', 'queued') : await w.status(first.id);
          assert.equal(node(intermediate, 'F04')!.status, trigger === 'unknown' ? 'pending' : 'queued');
          assert.equal(order.includes('enter:reproduce'), false);
        }
        assert.equal(node(await w.status(first.id), 'F02')!.status, 'running');
        letGo('local'); await gates.reproduce.entered.promise;
        assert.equal(execute(sink, 'official'), 0);
        letGo('reproduce');
        if (official === 'required') {
          const wait = await first.done;
          assert.equal(node(wait, 'F05')!.wait?.kind, 'approval');
          assert.equal(execute(sink, 'official'), 0);
          await w.respond(first.id, node(wait, 'F05')!.wait!.key, { type: 'approve' });
          assert.equal(execute(sink, 'official'), 0);
          run = await w.resume(first.id);
        }
        await Promise.all([gates.implementationPlan.entered.promise, gates.testPlan.entered.promise]);
        assert.equal(node(await w.status(run.id), 'F08')!.status, 'pending');
        letGo('testPlan'); await nodeWhen(w, run, 'F07', 'verified');
        assert.equal(node(await w.status(run.id), 'F06')!.status, 'running');
        assert.equal(sink.ref('prepared'), f.parent);
        assert.equal(execute(sink, 'implementation'), 0);
        letGo('implementationPlan');
        const final = await run.done;
        const expected = { overlaps, comparison: official, calls: official === 'required' ? 1 : 0, writerCalls: 1, prepared: f.tree, liveRequests: 0 };
        const comparison = object(node(final, 'F05')!.output);
        const actual = { overlaps: order.indexOf('enter:reproduce') < order.indexOf('release:local'), comparison: comparison.status,
          calls: execute(sink, 'official'), writerCalls: execute(sink, 'implementation'), prepared: String(sink.ref('prepared')), liveRequests: comparison.liveRequests };
        assert.deepEqual(actual, expected);
        assert.deepEqual(object(node(final, 'F08')!.output).tree, f.tree);
        return { expected, actual, trace: { order, activity: sink.activity(), events: chronology(final) } };
      } finally { Object.values(gates).forEach(g => g.release.resolve()); await run.done.catch(() => {}); }
    }, round);

for (const variant of ['code-failure', 'environment-error', 'exceeded-rework', 'old-approval', 'old-cpu', 'old-retest', 'old-review'] as const)
  matrix('FX04', variant, async t => {
    const old = { ...frozen, tree: 'tree-1', functionalTree: 'tree-1' };
    const failing: DeliveryFixture = { ...old, cpu: variant === 'environment-error' ? 'environment_failure' : 'code_failure' };
    let candidate: DeliveryFixture = { ...frozen };
    const { sink, engine } = fixture(t, failing, { staged: candidate.tree });
    for (const tree of [candidate.tree, 'tree-3', 'tree-4']) sink.seedDiff(tree, frozen.diff);
    let oldWait = '', oldRun = '', historical: State | undefined;
    if (variant.startsWith('old-')) {
      const workflow = offlineDelivery(old, sink), owner = engine(workflow), launched = await owner.start(workflow.name, 'old evidence');
      historical = await launched.done;
      oldRun = launched.id;
      oldWait = node(historical, 'F13')!.wait!.key;
      assert.equal(node(historical, 'F12')!.status, 'verified');
      assert.equal(execute(sink, 'commit'), 0);
      if (variant === 'old-cpu') candidate = { ...candidate, evidence: { cpu: node(historical, 'F10')!.output } };
      if (variant === 'old-review') candidate = { ...candidate, evidence: { review: node(historical, 'F09')!.output } };
      if (variant === 'old-retest') candidate = { ...candidate, retest: object(node(historical, 'F11')!.output) as DeliveryFixture['retest'] };
    }
    const cases: DeliveryFixture[] = variant === 'exceeded-rework' ? [failing,
      { ...candidate, cpu: 'code_failure' }, { ...candidate, cpu: 'code_failure', tree: 'tree-3' },
      { ...candidate, tree: 'tree-4', functionalTree: 'tree-4' }] : [failing, candidate];
    const flow = offlineDeliveryRework(cases, sink), w = engine(flow), run = await w.start(flow.name, 'same local owner');
    let done = await run.done;
    if (variant === 'old-approval') {
      const pending = done.graphs!.at(-1)!.nodes.find(n => n.id === 'F13')!;
      assert.ok(pending.wait?.key && pending.wait.key !== oldWait);
      await assert.rejects(w.respond(run.id, oldWait, { type: 'approve' }), /wait|unknown|match/i);
      assert.equal(execute(sink, 'commit'), 0);
      assert.equal((await w.status(run.id)).graphs!.at(-1)!.nodes.find(n => n.id === 'F13')!.wait!.response, undefined);
    }
    if (variant === 'code-failure') done = await settle(w, run);
    const expected = { generations: variant === 'environment-error' ? 1 : variant === 'exceeded-rework' ? 3 : 2,
      status: variant === 'code-failure' ? 'completed' : ['old-approval', 'environment-error'].includes(variant) ? 'waiting' : 'blocked',
      commits: variant === 'code-failure' ? 1 : 0, remote: variant === 'code-failure' ? candidate.tree : frozen.parent };
    const actual = { generations: done.graphs!.length, status: done.status, commits: execute(sink, 'commit'), remote: String(sink.ref('remote')) };
    assert.deepEqual(actual, expected);
    assert.notEqual(done.graphs![0].nodes.find(n => n.id === 'F11')!.status, 'verified');
    if (variant === 'environment-error') {
      assert.equal(done.conclusion, undefined);
      assert.equal(node(done, 'F10R')?.status, 'awaiting_response');
      assert.equal(execute(sink, 'cpu-checkout'), 1);
      assert.deepEqual(['commit', 'push', 'image'].map(name => execute(sink, name)), [0, 0, 0]);
    }
    if (variant === 'exceeded-rework') assert.equal(object(done.conclusion!.output).bounded, true);
    const last = done.graphs!.at(-1)!;
    if (variant === 'old-cpu') assert.equal(last.nodes.find(n => n.id === 'F10')!.status, 'blocked');
    if (variant === 'old-retest') assert.equal(last.nodes.find(n => n.id === 'F11')!.status, 'blocked');
    if (variant === 'old-review') assert.equal(last.nodes.find(n => n.id === 'F12')!.status, 'blocked');
    return { expected, actual, trace: { oldRun, oldWait, keys: done.graphs!.map(g => ({ generation: g.generation, nodes: g.nodes
      .map(n => [n.id, n.status, n.action?.key ?? '']) })), events: chronology(done), activity: sink.activity() } };
  });
