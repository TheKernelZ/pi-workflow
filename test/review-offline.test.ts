import assert from 'node:assert/strict';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { offlineDelivery, offlineDeliveryRework, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { offlinePerformance, pairVerdict, type Pair, type PerformanceFixture } from '../examples/offline/performance.ts';
import { object, OfflineTarget } from '../examples/offline/support.ts';
import { signature } from '../src/data.ts';
import { initializeGraphCoordination, Workflows, type Workflow } from '../src/index.ts';
import { node } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

function local(t: TestContext) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'target.sqlite'));
  t.after(() => sink.close());
  const coordination = { directory: root, domain: 'offline-test', version: 1, resolve: ({ key }: { key: string }) => key,
    resources: { 'diff-review': {}, 'cpu-checkout': {}, commit: {}, push: {}, image: {},
      'performance-review': {}, 'physical-slot': {}, experiment: {} } };
  initializeGraphCoordination(coordination);
  const script = scripted();
  const engine = (flow: Workflow) => new Workflows({ ...script, directory: join(root, 'runs'), coordination, workflows: [flow] });
  // Only local execution authorizations; never synthesize an independent review verdict.
  async function exercise(flow: Workflow, permitted: string[]) {
    const owner = engine(flow), run = await owner.start(flow.name, 'offline-only');
    let state = await run.done;
    for (const id of permitted) {
      if (state.status !== 'waiting') break;
      const n = node(state, id);
      if (n?.status !== 'awaiting_response') break;
      assert.equal(n.wait?.kind, 'approval');
      await owner.respond(run.id, n.wait!.key, { type: 'approve' });
      state = await (await owner.resume(run.id)).done;
    }
    assert.equal(script.faux.state.callCount, 0);
    return state;
  }
  const writes = () => sink.activity().filter(r => r.phase === 'execute' && ['commit', 'push', 'image', 'experiment'].includes(r.target)).map(r => r.target);
  return { sink, engine, exercise, writes };
}

const fx: DeliveryFixture = { parent: 'old', tree: 'candidate', host: 'local', checkout: 'copy', diff: ['one', 'two', 'three'],
  reads: [2, 0, 1], plan: ['typecheck', 'test'], cpu: 'pass', functionalTree: 'candidate', approve: true };
function seed(sink: OfflineTarget) {
  sink.seed('parent', fx.parent); sink.seed('remote', fx.parent); sink.seed('staged', fx.tree); sink.seedDiff(fx.tree, fx.diff);
}

for (const covered of ['real control', 'empty control', 0, 3] as const) test(`R07 trusted diff pages ${covered}`,
  { timeout: 12_000 }, async t => {
    const { sink, exercise, writes } = local(t);
    seed(sink);
    const real = covered === 'real control';
    const f = { ...fx, reads: real ? fx.reads : [], ...(typeof covered === 'number' ?
      { evidence: { review: { tree: fx.tree, diffHash: signature(fx.diff), covered, complete: true } } } : {}) };
    const state = await exercise(offlineDelivery(f, sink), ['F13', 'F14', 'F15']);
    const reads = sink.diffReads(fx.tree);
    assert.deepEqual(reads, f.reads);
    assert.equal(node(state, 'F11')?.status, 'verified');
    const actual = { F12: node(state, 'F12')?.status, writes: writes(), parent: sink.ref('parent'), remote: sink.ref('remote') };
    t.diagnostic(JSON.stringify({ covered, reads, ...actual }));
    assert.deepEqual(actual, real ? { F12: 'verified', writes: ['commit', 'push', 'image'], parent: fx.tree, remote: fx.tree } :
      { F12: 'blocked', writes: [], parent: fx.parent, remote: fx.parent });
  });

for (const cpu of ['code_failure', 'environment_failure'] as const) test(`R08 CPU ${cpu} with a spare revision`,
  { timeout: 12_000 }, async t => {
    const { sink, engine, writes } = local(t);
    seed(sink);
    const original = { ...fx, tree: 'first', functionalTree: 'first', cpu };
    sink.seedDiff(original.tree, original.diff);
    const flow = offlineDeliveryRework([original, fx], sink);
    const run = await engine(flow).start(flow.name, 'classify CPU');
    const first = await run.done;
    const source = first.graphs![0].nodes.find(n => n.id === 'F10')!;
    assert.equal(source.status, 'verified');
    assert.equal(object(source.output).outcome, cpu);
    const reopened = await (await engine(flow).resume(run.id)).done;
    const code = cpu === 'code_failure';
    const waits = reopened.graphs!.at(-1)!.nodes.filter(n => n.status === 'awaiting_response' && n.wait && !n.wait.response);
    const actual = { initial: first.status, reopened: reopened.status, generations: reopened.graphs!.length,
      measurements: sink.activity().filter(e => e.target === 'cpu-checkout' && e.phase === 'execute').length, waiting: waits.length > 0, writes: writes() };
    t.diagnostic(JSON.stringify({ ...actual, cpu, F11: node(first, 'F11')?.status, F12: node(first, 'F12')?.status }));
    assert.deepEqual(actual, { initial: 'waiting', reopened: 'waiting', generations: code ? 2 : 1, measurements: code ? 2 : 1, waiting: true, writes: [] });
    if (code) assert.equal(waits[0].id, 'F13');
    else {
      assert.equal(reopened.conclusion, undefined);
      assert.equal(sink.activity().some(e => e.target === 'functional'), false);
      assert.ok(!waits.some(n => ['F13', 'F14', 'F15'].includes(n.id)));
    }
  });

const pair: Pair = { a: 100, b: 98, samplesA: 1000, samplesB: 1000, direction: 'lower', noise: 0.5, minimum: 2,
  loadA: 'L', loadB: 'L', fingerprintA: 'slot', fingerprintB: 'slot', correct: true, restored: true, errors: 0.001 };
const px: PerformanceFixture = { parent: 'parent', candidate: 'candidate', upstream: true, kernelReady: false, approve: true, pair };

async function promotion(t: TestContext, fixture: PerformanceFixture) {
  const { sink, exercise, writes } = local(t);
  sink.seed('best', px.parent);
  const state = await exercise(offlinePerformance(fixture, sink), ['P09', 'P12']);
  assert.equal(object(node(state, 'P08')?.output).reviewed, true);
  const result = object(node(state, 'P09')?.output);
  const phases = sink.activity().filter(row => row.target === 'physical-slot').map(row => row.phase);
  const actual = { best: sink.ref('best'), writes: writes(), P11: node(state, 'P11')?.status, P12: node(state, 'P12')?.status };
  t.diagnostic(JSON.stringify({ verdict: result.verdict, phases, ...actual }));
  return { actual, result, phases };
}
const noPromotion = { best: px.parent, writes: [], P11: 'blocked', P12: 'blocked' };
for (const review of ['approve', 'reject', 'absent'] as const) test(`R09 independent final review ${review}`,
  { timeout: 12_000 }, async t => {
    const { actual, result } = await promotion(t, review === 'absent' ? px : { ...px, finalReview: review });
    assert.equal(result.verdict, 'pass');
    assert.deepEqual(actual, review === 'approve' ? { best: px.candidate, writes: ['experiment'], P11: 'verified', P12: 'verified' } : noPromotion);
  });

for (const minimum of [2, 1]) test(`R10 incomparable then retest minimum ${minimum}%`, { timeout: 12_000 }, async t => {
  const original = { ...pair, b: 99, loadB: 'drift' };
  const retestPair = { ...pair, b: 99, minimum };
  assert.equal(pairVerdict(original), 'incomparable');
  assert.equal(pairVerdict({ ...retestPair, minimum: original.minimum }), 'gain');
  const { actual, phases } = await promotion(t, { ...px, pair: original, retestPair, finalReview: 'approve' });
  assert.deepEqual(phases.slice(0, 4), ['execute', 'A', 'B', 'restored']);
  if (minimum === 2) assert.deepEqual(phases.slice(4), ['A-retest', 'B-retest', 'retest-restored']);
  assert.deepEqual(actual, noPromotion);
});
