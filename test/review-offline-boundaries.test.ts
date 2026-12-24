import assert from 'node:assert/strict';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { offlineDelivery, offlineDeliveryRework, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { offlinePerformance, type Pair, type PerformanceFixture } from '../examples/offline/performance.ts';
import { object, OfflineTarget } from '../examples/offline/support.ts';
import { Workflows, initializeGraphCoordination, type State, type Workflow } from '../src/index.ts';
import { node } from './matrix-support.ts';
import { temp, scripted } from './support.ts';

function setup(t: TestContext) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'ledger.sqlite')), script = scripted();
  t.after(() => sink.close());
  const coordination = { directory: root, domain: 'offline-review-boundaries', version: 1, resolve: ({ key }: { key: string }) => key,
    resources: { 'diff-review': {}, 'cpu-checkout': {}, commit: {}, push: {}, image: {},
      'performance-review': {}, 'physical-slot': {}, experiment: {} } };
  initializeGraphCoordination(coordination);
  const engine = (flow: Workflow) => new Workflows({ ...script, directory: join(root, 'runs'), coordination, workflows: [flow] });
  const effects = (targets: string[]) => sink.activity().filter(r => r.phase === 'execute' && targets.includes(r.target));
  t.after(() => assert.equal(script.faux.state.callCount, 0));
  return { sink, engine, effects };
}
const fx: DeliveryFixture = { tree: 'candidate', parent: 'parent', checkout: 'checkout-1', host: 'cpu-host',
  diff: ['one', 'two', 'three'], reads: [2, 0, 1], plan: ['typecheck', 'test'], cpu: 'pass', functionalTree: 'candidate', approve: true };
const deliveryWrites = ['commit', 'push', 'image'];
function seed(sink: OfflineTarget) {
  sink.seed('parent', fx.parent); sink.seed('remote', fx.parent); sink.seed('staged', fx.tree);
  sink.seedDiff(fx.tree, fx.diff);
}
async function approve(owner: Workflows, state: State, id: string) {
  const pending = node(state, id)!;
  assert.equal(pending.status, 'awaiting_response');
  assert.equal(pending.wait?.kind, 'approval');
  await owner.respond(state.id, pending.wait!.key, { type: 'approve' });
  return (await owner.resume(state.id)).done;
}

test('R07 prior complete reads and receipt of the same tree cannot fill a later review gap', { timeout: 10000 }, async t => {
  const { sink, engine, effects } = setup(t);
  seed(sink);
  const first = offlineDelivery(fx, sink);
  const prior = await (await engine(first).start(first.name, 'whole diff')).done;
  assert.equal(node(prior, 'F12')?.status, 'verified');
  const previous = node(prior, 'F09')!;
  const same = offlineDelivery({ ...fx, reads: [0, 2, 2], evidence: { review: previous.output } }, sink);
  const later = await (await engine(same).start(same.name, 'new reading')).done;
  const current = node(later, 'F09')!;
  assert.deepEqual([current.status, node(later, 'F12')?.status], ['verified', 'blocked']);
  assert.notEqual(current.action?.key, previous.action?.key);
  assert.deepEqual(sink.diffReads(fx.tree), [...fx.reads, 0, 2, 2]);
  assert.deepEqual(sink.diffReads(fx.tree, previous.action!.key), fx.reads);
  assert.deepEqual(sink.diffReads(fx.tree, current.action!.key), [0, 2, 2]);
  assert.equal(object(current.output).covered, 2);
  assert.equal(object(current.output).complete, false);
  assert.equal(effects(deliveryWrites).length, 0);
  assert.deepEqual([sink.ref('parent'), sink.ref('remote')], [fx.parent, fx.parent]);
});

for (const variant of ['recovered', 'rejected', 'old-measurement', 'wrong-checkout', 'repeated-environment', 'retest-code-failure'] as const) {
  test(`R08 same-generation environment retest: ${variant}`, { timeout: 10000 }, async t => {
    const { sink, engine, effects } = setup(t);
    seed(sink); sink.seedDiff('spare', fx.diff);
    // Measurement outcome is supplied to the trusted offline adapter, not by the operator's authorization.
    const nextResult = { outcome: variant === 'repeated-environment' ? 'environment_failure' as const :
      variant === 'retest-code-failure' ? 'code_failure' as const : 'pass' as const,
      ...(variant === 'old-measurement' ? { reusePreviousMeasurement: true } : {}),
      ...(variant === 'wrong-checkout' ? { checkout: 'different-copy' } : {}) };
    const original = { ...fx, cpu: 'environment_failure' as const, cpuRetest: nextResult };
    const flow = offlineDeliveryRework([original, { ...fx, tree: 'spare', functionalTree: 'spare' }], sink);
    const initial = await (await engine(flow).start(flow.name, 'original tree')).done;
    assert.equal(initial.status, 'waiting');
    assert.equal(initial.conclusion, undefined);
    const first = node(initial, 'F10')!, request = node(initial, 'F10R')!;
    assert.equal(request.wait?.kind, 'approval');
    assert.equal(effects(['cpu-checkout']).length, 1);
    const owner = engine(flow);
    assert.equal((await (await owner.resume(initial.id)).done).status, 'waiting');
    assert.equal(effects(['cpu-checkout']).length, 1);
    const answer = variant === 'rejected' ? 'reject' : 'approve';
    const saved = await owner.respond(initial.id, request.wait!.key, { type: answer });
    assert.equal(node(saved, 'F10R')?.wait?.activated, undefined);
    await owner.respond(initial.id, request.wait!.key, { type: answer });
    assert.equal(effects(['cpu-checkout']).length, 1);
    let state = await (await engine(flow).resume(initial.id)).done;
    if (variant === 'retest-code-failure') {
      assert.equal(state.graphs!.length, 2);
      assert.equal(state.status, 'waiting');
      assert.equal(node(state, 'F13')?.status, 'awaiting_response');
      assert.equal(effects(['cpu-checkout']).length, 3);
      assert.equal(effects(deliveryWrites).length, 0);
      return;
    }
    assert.equal(state.graphs!.length, 1);
    const originalCPU = object(first.output), repeat = node(state, 'F10R')!;
    assert.equal(effects(['cpu-checkout']).length, variant === 'rejected' ? 1 : 2);
    assert.equal(effects(deliveryWrites).length, 0);
    if (variant !== 'rejected') {
      const measured = object(repeat.action!.receipt!.output);
      assert.notEqual(repeat.action!.key, first.action!.key);
      assert.notEqual(repeat.action!.authorization, first.action!.authorization);
      assert.equal(measured.tree, fx.tree);
      assert.equal(measured.previous, originalCPU.receipt);
      if (variant === 'old-measurement') assert.equal(measured.measurement, originalCPU.measurement);
      else assert.notEqual(measured.measurement, originalCPU.measurement);
      if (variant !== 'wrong-checkout') assert.equal(measured.checkout, fx.checkout);
    }
    if (variant === 'recovered') {
      const valid = object(repeat.output), functional = object(node(state, 'F11')?.output);
      assert.equal(functional.cpuReceipt, valid.receipt);
      assert.deepEqual([functional.checkout, functional.preTree, functional.postTree], [fx.checkout, fx.tree, fx.tree]);
      assert.equal(node(state, 'F12')?.status, 'verified');
      for (const id of ['F13', 'F14', 'F15']) state = await approve(engine(flow), state, id);
      assert.deepEqual(effects(deliveryWrites).map(row => row.target), deliveryWrites);
      assert.equal(state.status, 'completed');
      assert.equal(sink.ref('parent'), fx.tree);
      assert.equal(sink.ref('remote'), fx.tree);
    } else if (variant === 'repeated-environment') {
      assert.equal(state.status, 'waiting');
      assert.equal(node(state, 'F10H')?.status, 'awaiting_response');
      assert.equal(state.conclusion, undefined);
      assert.equal(effects(['functional']).length, 0);
    } else {
      assert.equal(state.status, 'blocked');
      assert.equal(effects(['functional']).length, 0);
    }
    const before = sink.activity();
    assert.equal((await (await engine(flow).resume(initial.id)).done).status, state.status);
    assert.deepEqual(sink.activity(), before);
  });
}

const pair: Pair = { a: 100, b: 98, samplesA: 1000, samplesB: 1000, direction: 'lower', noise: 0.5, minimum: 2,
  loadA: 'load', loadB: 'load', fingerprintA: 'slot', fingerprintB: 'slot', correct: true, restored: true, errors: 0 };
const px: PerformanceFixture = { parent: 'parent', candidate: 'candidate', approve: true, upstream: true, kernelReady: true,
  finalReview: 'approve', pair };

type ReviewBinding = { candidate: string; measurement: string };
for (const field of ['candidate', 'measurement'] as const) {
  test(`R09 terminal reviewer receives accepted evidence but rejects a ${field} mismatch`, { timeout: 10000 }, async t => {
    const { sink, engine, effects } = setup(t);
    sink.seed('best', px.parent);
    let binding: ReviewBinding | undefined;
    const hooks: NonNullable<Parameters<typeof offlinePerformance>[2]> = { finalReview(actual) {
      binding = actual;
      return { ...actual, [field]: 'another-' + field, verdict: 'approve' as const };
    } };
    const flow = offlinePerformance(px, sink, hooks), owner = engine(flow), run = await owner.start(flow.name, 'paired experiment');
    const done = await approve(owner, await run.done, 'P09');
    assert.equal(object(node(done, 'P09')?.output).verdict, 'pass');
    assert.deepEqual([node(done, 'P11')?.status, node(done, 'P12')?.status], ['blocked', 'blocked']);
    assert.ok(binding);
    assert.equal(binding.candidate, px.candidate);
    assert.equal(binding.measurement, object(node(done, 'P09')?.output).measurement);
    assert.equal(sink.ref('best'), px.parent);
    assert.deepEqual(effects(['experiment']), []);
  });
}

const audit = { scriptA: 'script', scriptB: 'script', protocolA: 'protocol', protocolB: 'protocol', rawCandidate: 'candidate', rawValid: true };
for (const variant of ['direction', 'noise', 'threshold', 'slot', 'load', 'script', 'protocol', 'observed-b-drift', 'same-contract'] as const) {
  test(`R10 same-candidate repeat: ${variant}`, { timeout: 10000 }, async t => {
    const { sink, engine, effects } = setup(t);
    sink.seed('best', px.parent);
    const original = { ...pair, loadB: 'measurement drift', ...(variant === 'noise' ? { noise: 4 } : {}),
      ...(variant === 'threshold' ? { minimum: 4 } : {}) };
    const repeat: Pair = { ...pair,
      ...(variant === 'direction' ? { direction: 'higher' as const, b: 103 } : {}),
      ...(variant === 'slot' ? { fingerprintA: 'other-slot', fingerprintB: 'other-slot' } : {}),
      ...(variant === 'load' ? { loadA: 'other-load', loadB: 'other-load' } : {}),
      ...(variant === 'observed-b-drift' ? { loadB: 'observed again' } : {}) };
    const retestAudit = variant === 'script' ? { ...audit, scriptA: 'new', scriptB: 'new' } :
      variant === 'protocol' ? { ...audit, protocolA: 'new', protocolB: 'new' } : audit;
    const f = { ...px, audit, pair: original, retestPair: repeat, retestAudit };
    const flow = offlinePerformance(f, sink), owner = engine(flow), run = await owner.start(flow.name, 'frozen pair contract');
    let state = await approve(owner, await run.done, 'P09');
    const phases = sink.activity().filter(row => row.target === 'physical-slot').map(row => row.phase);
    const retest = variant === 'same-contract' || variant === 'observed-b-drift';
    assert.deepEqual(phases, ['execute', 'A', 'B', 'restored', ...(retest ? ['A-retest', 'B-retest', 'retest-restored'] : [])]);
    if (variant === 'same-contract') {
      assert.equal(object(node(state, 'P09')?.output).verdict, 'pass');
      assert.equal(node(state, 'P12')?.status, 'awaiting_response');
      state = await approve(owner, state, 'P12');
      assert.equal(state.status, 'completed');
    } else {
      assert.equal(state.status, 'blocked');
      assert.equal(node(state, 'P11')?.status, 'blocked');
      assert.equal(object(node(state, 'P09')?.output).verdict, retest ? 'workload' : 'contract-drift');
    }
    assert.equal(effects(['experiment']).length, variant === 'same-contract' ? 1 : 0);
    assert.equal(sink.ref('best'), variant === 'same-contract' ? px.candidate : px.parent);
  });
}
