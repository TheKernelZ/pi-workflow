import test, { type TestContext } from 'node:test';
import assert from 'node:assert/strict';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Workflows, initializeGraphCoordination, type Run, type State, type Workflow } from '../src/index.ts';
import { offlineDiagnosis, type DiagnosisFixture } from '../examples/offline/diagnosis.ts';
import { offlineDelivery, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { offlinePerformance, pairVerdict, type Pair } from '../examples/offline/performance.ts';
import { OfflineTarget, offlineOwnership, object } from '../examples/offline/support.ts';
import { coordinatedRows } from './graph-process.ts';
import { scripted, temp } from './support.ts';
import { chronology, matrix, node, nodeWhen, until } from './matrix-support.ts';

function env(t: TestContext) {
  const root = temp(t);
  const target = new OfflineTarget(join(root, 'target.sqlite'));
  t.after(() => target.close());
  const coordination = { directory: root, domain: 'offline-business', version: 1, resolve: (c: { key: string }) => c.key,
    resources: { 'diagnosis-case': {}, 'diagnosis-review': {}, 'prefill-read': {}, 'decode-read': {}, 'performance-review': {}, 'diff-review': {}, 'cpu-checkout': {}, commit: {}, push: {}, image: {}, 'physical-slot': {}, experiment: {} } };
  initializeGraphCoordination(coordination);
  const script = scripted();
  return { target, script, root, engine: (flow: Workflow) => new Workflows({ ...script, workflows: [flow], directory: join(root, 'runs'), coordination }) };
}
async function exercise(engine: Workflows, flow: Workflow) {
  const run = await engine.start(flow.name, 'offline-only');
  let state = await run.done;
  for (let n = 0; n < 8 && (state.status === 'waiting' || state.status === 'interrupted'); n++) {
    for (const wait of state.graphs![0].nodes.flatMap(node => node.status === 'awaiting_response' && node.wait ? [node.wait] : [])) {
      if (!wait.response) await engine.respond(run.id, wait.key, { type: 'approve' });
    }
    state = await (await engine.resume(run.id)).done;
  }
  return state;
}

const dx: DiagnosisFixture = { rev: 2, reviewedRev: 2, request: 'request', independent: true, envoy: 'hit', expert: false,
  attempts: [{ key: 'b', prefill: 'pref-b', decode: 'dec-b' }, { key: 'a', prefill: 'pref-a', decode: 'dec-a' }],
  prefill: [{ attempt: 'b', worker: 'pref-b', id: 'PB' }, { attempt: 'a', worker: 'pref-a', id: 'PA' },
    { attempt: 'a', worker: 'pref-a', id: 'PA' }],
  decode: [{ attempt: 'a', worker: 'dec-a', id: 'DA' }, { attempt: 'b', worker: 'dec-b', id: 'DB' }] };
for (const [label, fixture, verdict, knowledge] of [
  ['confirmed', dx, 'CONFIRMED', true], ['stale', { ...dx, reviewedRev: 1 }, 'CONFIRMED', false],
  ['rejected', { ...dx, envoy: 'rejected' as const }, 'REJECTED', false],
  ['unobserved', { ...dx, envoy: 'unobserved' as const }, 'INCONCLUSIVE', false]
] as const) test(`DX offline source attribution ${label}`, async t => {
  const { target, engine, script } = env(t);
  target.seedDiagnosisReadback(fixture.request, fixture.rev, ['PA', 'PB', 'DA', 'DB']);
  const flow = offlineDiagnosis(verdict === 'CONFIRMED' ? { ...fixture, proof: { report: 'CONFIRMED', direct: 'e-request', attributed: ['a', 'b'] } } : fixture, target);
  const result = await exercise(engine(flow), flow);
  const review = object(result.conclusion?.output);
  assert.equal(review.verdict, verdict);
  if (verdict === 'CONFIRMED') assert.deepEqual(review.rows, [
    { attempt: 'a', ids: ['PA'], ambiguous: false }, { attempt: 'b', ids: ['PB'], ambiguous: false },
    { attempt: 'a', ids: ['DA'], ambiguous: false }, { attempt: 'b', ids: ['DB'], ambiguous: false }]);
  assert.equal(object(result.graphs![0].nodes.find(n => n.id === 'D12')?.output).knowledge, knowledge);
  assert.equal(script.faux.state.callCount, 0);
});

const fx: DeliveryFixture = { parent: 'old', tree: 'candidate', host: 'offline-host', checkout: 'copy-1', diff: ['one', 'two', 'three'],
  reads: [2, 0, 1], plan: ['typecheck', 'test'], cpu: 'pass', functionalTree: 'candidate', approve: true };
for (const [label, fixture, passed] of [
  ['lost-push', { ...fx, losePush: true }, true], ['missing-diff-page', { ...fx, reads: [0, 2] }, false],
  ['stale-functional-tree', { ...fx, functionalTree: 'old' }, false], ['code-failure', { ...fx, cpu: 'code_failure' as const }, false]
] as const) test(`FX offline delivery ${label}`, async t => {
  const { target, engine } = env(t);
  target.seed('parent', 'old'); target.seed('remote', 'old'); target.seed('staged', fixture.tree);
  target.seedDiff(fixture.tree, fixture.diff);
  const flow = offlineDelivery({ ...fixture, reads: [...fixture.reads] }, target);
  const result = await exercise(engine(flow), flow);
  assert.equal(result.status, passed ? 'completed' : 'blocked');
  assert.equal(target.ref('remote'), passed ? 'candidate' : 'old');
  assert.deepEqual(target.counts().filter(row => ['commit', 'image', 'push'].includes(String(row.target)))
    .map(({ target, calls }) => ({ target, calls })),
    passed ? ['commit', 'image', 'push'].map(target => ({ target, calls: 1 })) : []);
});

const pair: Pair = { a: 100, b: 98, samplesA: 1000, samplesB: 1000, direction: 'lower', noise: 1, minimum: 2,
  loadA: 'L', loadB: 'L', fingerprintA: 'slot', fingerprintB: 'slot', correct: true, restored: true, errors: 0.001 };
for (const [label, patch, result] of [
  ['boundary', {}, 'pass'], ['samples', { samplesB: 1, b: 95 }, 'samples'], ['tiny', { b: 99.999 }, 'gain'],
  ['noise', { noise: 2 }, 'gain'], ['zero', { a: 0 }, 'metric']
] as const) test(`PX offline metric contract ${label}`, () => assert.equal(pairVerdict({ ...pair, ...patch }), result));

test('PX simulated promotion holds parent compare and preserves best on stale candidate', async t => {
  const { target, engine } = env(t);
  target.seed('best', 'parent');
  const make = (candidate: string) => offlinePerformance({ parent: 'parent', candidate, approve: true, upstream: true,
    kernelReady: false, finalReview: 'approve', pair }, target);
  const first = make('winner'), second = make('stale');
  assert.equal((await exercise(engine(first), first)).status, 'completed');
  assert.equal((await exercise(engine(second), second)).status, 'blocked');
  assert.equal(target.ref('best'), 'winner');
});

test('GT offline routing freezes caller ownership and rolls back only new tasks in one domain', t => {
  const db = new DatabaseSync(join(temp(t), 'routes.sqlite'));
  t.after(() => db.close());
  const router = offlineOwnership(db);
  const first = router.assign('DX', 'request');
  assert.equal(first.first, true);
  router.disable('DX');
  assert.deepEqual(router.assign('DX', 'request'), { ...first, first: false });
  assert.equal(router.assign('DX', 'fresh').engine, 'legacy');
  assert.equal(router.assign('FX', 'request').engine, 'graph-v1');
  assert.equal(router.assign('PX', 'request').engine, 'graph-v1');
});

for (const [caseId, variant, patch, verdict, approved] of [
  ['PX03', '1000-1-B95', { samplesB: 1, b: 95 }, 'samples', true],
  ['PX03', '1000-1000-B99.999', { b: 99.999 }, 'gain', true],
  ['PX03', '1000-1-B99.999', { samplesB: 1, b: 99.999 }, 'samples', true],
  ['PX03', '10-10-B95', { samplesA: 10, samplesB: 10, b: 95 }, 'samples', true],
  ['PX04', 'lower-98', {}, 'pass', true], ['PX04', 'higher-102', { direction: 'higher', b: 102 }, 'pass', true],
  ['PX04', 'lower-98.001', { b: 98.001 }, 'gain', true], ['PX04', 'lower-100', { b: 100 }, 'gain', true],
  ['PX04', 'lower-101', { b: 101 }, 'gain', true], ['PX04', 'zero-base', { a: 0 }, 'metric', true],
  ['PX04', 'noise-equals-gain', { noise: 2 }, 'gain', true], ['PX04', 'unapproved-boundary', {}, 'pass', false]
] as const) matrix(caseId, variant, async t => {
  const { target, engine } = env(t);
  target.seed('best', 'parent');
  const flow = offlinePerformance({ parent: 'parent', candidate: 'candidate', approve: approved, upstream: true,
    kernelReady: false, finalReview: 'approve', pair: { ...pair, ...patch } }, target);
  const state = await exercise(engine(flow), flow);
  const promote = verdict === 'pass' && approved;
  const expected = { verdict, best: promote ? 'candidate' : 'parent', pair: 1, promote: promote ? 1 : 0,
    status: promote ? 'completed' : 'blocked' };
  const counts = Object.fromEntries(target.counts().map(row => [String(row.target), Number(row.calls)]));
  const actual = { verdict: String(object(node(state, 'P09')!.output).verdict), best: String(target.ref('best')),
    pair: counts['physical-slot'] ?? 0, promote: counts.experiment ?? 0, status: state.status };
  assert.deepEqual(actual, expected);
  assert.equal(node(state, 'P12')!.status, promote ? 'verified' : 'blocked');
  return { expected, actual, trace: chronology(state) };
});

for (const variant of ['a-b-distinct-keys', 'D06-first', 'D07-first', 'duplicate-delivery', 'cross-cluster-ambiguous'] as const)
  matrix('DX02', variant, async t => {
    const { target, engine } = env(t);
    const prefill = dx.prefill.filter((_line, i) => variant === 'duplicate-delivery' || i < 2);
    if (variant === 'cross-cluster-ambiguous') prefill.push({ attempt: 'a', worker: 'pref-a', id: 'FOREIGN', cluster: 'foreign' });
    const enters = Array.from({ length: 2 }, () => Promise.withResolvers<void>());
    const release = Array.from({ length: 2 }, () => Promise.withResolvers<void>());
    const counts = [0, 0];
    const order: string[] = [];
    t.after(() => release.forEach(gate => gate.resolve()));
    const probe = (side: number) => async () => { counts[side]++; enters[side].resolve(); await release[side].promise; order.push(side ? 'decode' : 'prefill'); };
    target.seedDiagnosisReadback(dx.request, dx.rev, ['PA', 'PB', 'DA', 'DB']);
    const flow = offlineDiagnosis({ ...dx, prefill, proof: { report: 'CONFIRMED', direct: 'e-request', attributed: ['a', 'b'] } },
      target, { prefill: probe(0), decode: probe(1) });
    const e = engine(flow), run = await e.start(flow.name, 'offline');
    try {
      await Promise.all(enters.map(g => g.promise));
      assert.equal(node(await e.status(run.id), 'D10')!.status, 'pending');
      const first = variant === 'D07-first' ? 1 : 0;
      release[first].resolve();
      await until(() => e.status(run.id), state => state.graphs![0].nodes.filter(n => n.id === (first ? 'D07' : 'D06') && n.status === 'verified').length === 2,
        'selected side finished while other remains held');
      assert.deepEqual(order, Array(2).fill(first ? 'decode' : 'prefill'));
      assert.equal(node(await e.status(run.id), 'D10')!.status, 'pending');
      release[1 - first].resolve();
      const done = await run.done;
      const review = object(done.conclusion!.output), ambiguous = variant === 'cross-cluster-ambiguous';
      const expected = { verdict: ambiguous ? 'AMBIGUOUS' : 'CONFIRMED', calls: [2, 2], knowledge: !ambiguous,
        rows: [['a', 'PA', ambiguous], ['b', 'PB', false], ['a', 'DA', false], ['b', 'DB', false]] };
      const actual = { verdict: String(review.verdict), calls: counts, knowledge: object(node(done, 'D12')!.output).knowledge === true,
        rows: (review.rows as Array<{ attempt: string; ids: string[]; ambiguous: boolean }>).map(row => [row.attempt, ...row.ids, row.ambiguous]) };
      assert.deepEqual(actual, expected);
      assert.equal(new Set(done.graphs![0].nodes.filter(n => n.id === 'D06' || n.id === 'D07').map(n => n.action!.key)).size, 4);
      return { expected, actual, trace: { order, attributionDigest: String(review.proof), external: target.activity(), events: chronology(done) } };
    } finally { release.forEach(gate => gate.resolve()); await run.done.catch(() => {}); }
  });

for (const variant of ['P08-held-paired-action', 'A-fails-no-B', 'competitor-same-slot'] as const)
  for (let round = 1; round <= (variant === 'competitor-same-slot' ? 10 : 1); round++) matrix('PX02', variant, async t => {
    const { target, engine, root } = env(t);
    target.seed('best', 'parent');
    const review = Promise.withResolvers<void>(), baseline = Promise.withResolvers<void>();
    const letReview = Promise.withResolvers<void>(), letPair = Promise.withResolvers<void>();
    t.after(() => { letReview.resolve(); letPair.resolve(); });
    const f = { parent: 'parent', candidate: 'candidate', upstream: true, kernelReady: false, pair,
      approve: true, finalReview: 'approve' as const, baselinePassed: variant !== 'A-fails-no-B' };
    const flow = offlinePerformance(f, target, { review: async () => { review.resolve(); await letReview.promise; },
      afterBaseline: async () => { baseline.resolve(); await letPair.promise; } });
    const w = engine(flow), run = await w.start(flow.name, 'offline');
    async function finish(owner: Workflows, id: string, state: State) {
      for (let i = 0; i < 8 && state.status === 'waiting'; i++) {
        const wait = state.graphs![0].nodes.find(n => n.status === 'awaiting_response')!.wait!;
        await owner.respond(id, wait.key, { type: 'approve' });
        state = await (await owner.resume(id)).done;
      }
      return state;
    }
    await review.promise;
    const approval = await nodeWhen(w, run, 'P09', 'awaiting_response');
    await w.respond(run.id, node(approval, 'P09')!.wait!.key, { type: 'approve' });
    assert.equal((await w.resume(run.id)).done, run.done);
    await baseline.promise;
    const middle = await w.status(run.id), original = node(middle, 'P09')!.action!;
    assert.equal(node(middle, 'P08')!.status, 'running');
    assert.equal(node(middle, 'P10')!.status, 'pending');
    const phases = () => target.activity().filter(row => row.key === original.key).map(row => row.phase);
    assert.deepEqual(phases(), ['execute', 'A']);
    let queued: ReturnType<typeof coordinatedRows> = [], competitorDone = '';
    let competing: { w: Workflows; run: Run } | undefined;
    if (variant === 'competitor-same-slot') {
      const other = offlinePerformance({ ...f, candidate: 'different', approve: false }, target);
      const w2 = engine(other), run2 = await w2.start(other.name, 'other');
      const otherApproval = await run2.done;
      await w2.respond(run2.id, node(otherApproval, 'P09')!.wait!.key, { type: 'approve' });
      const attach = await w2.resume(run2.id);
      queued = await until(() => coordinatedRows(root, run2.id), entries => entries.some(row => row.status === 'queued'), 'pair still owns the shared physical slot');
      assert.equal(target.activity().filter(row => row.target === 'physical-slot').length, 2);
      competing = { w: w2, run: attach };
    }
    letPair.resolve();
    await nodeWhen(w, run, 'P09', 'verified');
    assert.equal(node(await w.status(run.id), 'P08')!.status, 'running');
    letReview.resolve();
    const done = await finish(w, run.id, await run.done);
    if (competing) {
      competitorDone = (await competing.run.done).status;
      const competitor = queued.find(row => row.status === 'queued')!;
      const factSource = target.activity();
      assert.ok(factSource.findIndex(row => row.key === original.key && row.phase === 'restored') <
        factSource.findIndex(row => row.key === competitor.key && row.phase === 'A'));
    }
    const baselineFailed = variant === 'A-fails-no-B';
    const expected = { phases: baselineFailed ? ['execute', 'A', 'restored'] : ['execute', 'A', 'B', 'restored'],
      status: baselineFailed ? 'blocked' : 'completed', best: baselineFailed ? 'parent' : 'candidate', competitor: competing ? 'blocked' : '' };
    const actual = { phases: phases(), status: done.status, best: String(target.ref('best')), competitor: competitorDone };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { queued, authorization: original.authorization!, external: target.activity(), events: chronology(done) } };
  }, round);

for (const variant of ['nan', 'missing-metric'] as const) matrix('PX04', variant, async t => {
  const { target, engine } = env(t);
  target.seed('best', 'parent');
  const malformed: Pair = { ...pair, b: variant === 'nan' ? NaN : undefined as unknown as number };
  assert.equal(pairVerdict(malformed), 'metric');
  const flow = offlinePerformance({ parent: 'parent', candidate: 'candidate', approve: true, upstream: true, kernelReady: true, pair: malformed }, target);
  const owner = engine(flow), run = await owner.start(flow.name, 'test malformed metric');
  let reason = '';
  await assert.rejects(run.done, error => { reason = String(error); return /number|JSON/.test(reason); });
  const expected = { verdict: 'metric', best: 'parent', externalCalls: 0 };
  const actual = { verdict: pairVerdict(malformed), best: String(target.ref('best')), externalCalls: target.activity().length };
  assert.deepEqual(actual, expected);
  return { expected, actual, trace: { source: variant, refusal: reason, run: run.id } };
});

for (const variant of ['P05-before-P03', 'upstream-first', 'missing-kernel-correctness', 'missing-microbench', 'missing-profile',
  'missing-sample-rule', 'missing-gain-rule', 'missing-noise-rule'] as const) matrix('PX01', variant, async t => {
    const { target, engine } = env(t);
    target.seed('best', 'parent');
    const baseline = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
    const upstream = variant === 'upstream-first' || variant === 'P05-before-P03';
    const preflight = { correctness: variant !== 'missing-kernel-correctness', microbench: variant !== 'missing-microbench',
      profile: variant !== 'missing-profile', samples: variant !== 'missing-sample-rule', gain: variant !== 'missing-gain-rule', noise: variant !== 'missing-noise-rule' };
    const flow = offlinePerformance({ parent: 'parent', candidate: 'proposal', approve: true, upstream, kernelReady: true, pair,
      preflight }, target, { baseline: async () => { baseline.resolve(); await release.promise; } });
    const w = engine(flow), run = await w.start(flow.name, 'qualify offline experiment');
    try {
      await Promise.race([baseline.promise, run.done.then(() => assert.fail('P03 did not enter'))]);
      const scan = await nodeWhen(w, run, 'P05', 'verified');
      assert.equal(node(scan, 'P03')!.status, 'running');
      assert.equal(node(scan, 'P06')!.status, 'pending');
      assert.equal(target.activity().filter(r => r.target === 'physical-slot').length, 0);
      release.resolve();
      const first = await run.done;
      const eligible = variant === 'P05-before-P03' || variant === 'upstream-first';
      const expected = { selected: upstream ? 'upstream' : 'kernel', eligible, pairsBeforeApproval: 0, prior: 'parent' };
      const actual = { selected: node(first, 'P06')!.output, eligible: node(first, 'P09')!.status === 'awaiting_response',
        pairsBeforeApproval: target.activity().filter(r => r.target === 'physical-slot').length, prior: String(target.ref('best')) };
      assert.deepEqual(actual, expected);
      if (!eligible) assert.equal(node(first, 'P07')!.status, 'blocked');
      return { expected, actual, trace: { admitted: preflight, graph: chronology(first), external: target.activity() } };
    } finally { release.resolve(); await run.done.catch(() => {}); }
  });

for (const variant of ['workload', 'script', 'device-fingerprint', 'protocol', 'correctness', 'restoration',
  'error-rate', 'raw-receipt', 'review', 'one-retest-only'] as const) matrix('PX05', variant, async t => {
    const { root, target, engine } = env(t);
    target.seed('best', 'parent');
    const changed: Pair = { ...pair, b: 95, loadB: variant === 'workload' ? 'drift' : pair.loadB,
      fingerprintB: variant === 'device-fingerprint' || variant === 'one-retest-only' ? 'different-device' : pair.fingerprintB,
      correct: variant !== 'correctness', restored: variant !== 'restoration', errors: variant === 'error-rate' ? 0.002 : 0 };
    const audit = { scriptA: 'captured-script', scriptB: variant === 'script' ? 'other-script' : 'captured-script',
      protocolA: 'p1000', protocolB: variant === 'protocol' ? 'p1' : 'p1000',
      rawCandidate: 'candidate', rawValid: variant !== 'raw-receipt' };
    const flow = offlinePerformance({ parent: 'parent', candidate: 'candidate', approve: true, upstream: true, kernelReady: true,
      pair: changed, audit, finalReview: variant === 'review' ? 'reject' : 'approve', ...(variant === 'one-retest-only' ? { retestPair: changed } : {}) }, target);
    const done = await exercise(engine(flow), flow);
    const slot = node(done, 'P09')!, evidence = object(slot.action!.receipt!.output);
    const wanted = variant === 'one-retest-only' ? 'device-fingerprint' : variant === 'review' ? 'pass' : variant;
    const expected = { reason: wanted, status: 'blocked', best: 'parent', promote: 0, repeats: variant === 'one-retest-only' ? 1 : 0,
      allocation: variant === 'restoration' ? 'quarantined' : 'released' };
    const actual = { reason: evidence.verdict, status: done.status, best: String(target.ref('best')),
      promote: target.activity().filter(r => r.target === 'experiment').length, repeats: target.activity().filter(r => r.phase === 'A-retest').length,
      allocation: coordinatedRows(root, done.id).find(row => row.key === slot.action!.key)!.status };
    assert.deepEqual(actual, expected);
    assert.equal(target.activity().filter(r => r.phase === 'B').length, 1);
    return { expected, actual, trace: { receipt: evidence, review: node(done, 'P11')!.status, external: target.activity(), graph: chronology(done) } };
  });

matrix('PX05', 'new-tree', async t => {
  const { root, target, engine } = env(t); target.seed('best', 'parent');
  const changed = { ...pair, fingerprintB: 'drift' }, result = { ...pair, b: 95 };
  const trial = { parent: 'parent', approve: true, finalReview: 'approve' as const, upstream: true, kernelReady: true,
    pair: changed, retestPair: changed };
  const audit = { scriptA: 'script', scriptB: 'script', protocolA: '1000', protocolB: '1000', rawCandidate: 'prior-tree', rawValid: true };
  const oldFlow = offlinePerformance({ ...trial, candidate: 'prior-tree', audit }, target);
  const before = await exercise(engine(oldFlow), oldFlow);
  assert.equal(before.status, 'blocked'); assert.equal(target.ref('best'), 'parent');
  const staleFlow = offlinePerformance({ ...trial, pair: result, candidate: 'new-tree', audit }, target);
  const stale = await exercise(engine(staleFlow), staleFlow);
  assert.equal(stale.status, 'blocked'); assert.equal(target.ref('best'), 'parent');
  const newFlow = offlinePerformance({ ...trial, pair: { ...result, fingerprintB: 'drift' }, retestPair: result,
    candidate: 'new-tree', audit: { ...audit, rawCandidate: 'new-tree' } }, target);
  const after = await exercise(engine(newFlow), newFlow);
  const runs = [before, stale, after];
  const measures = runs.map(run => node(run, 'P09')!.action!);
  const receipts = measures.map(measure => object(measure.receipt!.output));
  const activity = target.activity();
  const expected = { reasons: ['device-fingerprint', 'raw-receipt', 'pass'], repeats: [1, 0, 1],
    statuses: ['blocked', 'blocked', 'completed'], slots: ['released', 'released', 'released'], keys: 3, best: 'new-tree' };
  const actual = { reasons: receipts.map(r => r.verdict), repeats: measures.map(m => activity.filter(e => e.key === m.key && e.phase === 'A-retest').length),
    statuses: runs.map(r => r.status), slots: runs.map((r, i) => coordinatedRows(root, r.id).find(row => row.key === measures[i].key)!.status),
    keys: new Set(measures.map(m => m.key)).size, best: String(target.ref('best')) };
  assert.deepEqual(actual, expected);
  assert.notEqual(receipts[1].raw, receipts[2].raw);
  return { expected, actual, trace: { measurements: receipts, activity, graphs: runs.map(chronology) } };
});

for (const variant of ['P11-reject', 'stale-parent-late-candidate', 'target-met'] as const)
  for (let round = 1; round <= (variant === 'stale-parent-late-candidate' ? 10 : 1); round++) matrix('PX06', variant, async t => {
    const { target, engine } = env(t); target.seed('best', 'parent');
    const f = { parent: 'parent', candidate: 'first', approve: true, upstream: true, kernelReady: true, pair,
      finalReview: variant === 'P11-reject' ? 'reject' as const : 'approve' as const, ...(variant === 'target-met' ? { goal: 100 } : {}) };
    const primary = offlinePerformance(f, target), owner = engine(primary), run = await owner.start(primary.name, 'original');
    async function approve(w: Workflows, pending: State, id: 'P09' | 'P12') {
      const wait = node(pending, id)!.wait!;
      assert.equal(wait.kind, 'approval'); await w.respond(pending.id, wait.key, { type: 'approve' });
      return (await w.resume(pending.id)).done;
    }
    let current = await run.done;
    let stale: State | undefined;
    if (variant !== 'target-met') current = await approve(owner, current, 'P09');
    if (variant === 'stale-parent-late-candidate') {
      assert.equal(node(current, 'P12')!.status, 'awaiting_response');
      const other = offlinePerformance({ ...f, candidate: 'late' }, target), w2 = engine(other);
      const late = await w2.start(other.name, 'second candidate same parent');
      const lateApproval = await approve(w2, await late.done, 'P09');
      assert.equal(node(lateApproval, 'P12')!.status, 'awaiting_response');
      assert.equal(target.ref('best'), 'parent');
      current = await approve(owner, current, 'P12');
      assert.equal(target.ref('best'), 'first');
      stale = await approve(w2, lateApproval, 'P12');
    }
    const count = (name: string) => target.activity().filter(r => r.target === name && r.phase === 'execute').length;
    const expected = { status: variant === 'P11-reject' ? 'blocked' : 'completed', stale: variant === 'stale-parent-late-candidate' ? 'blocked' : '',
      best: variant === 'stale-parent-late-candidate' ? 'first' : 'parent', pairs: variant === 'target-met' ? 0 : variant === 'stale-parent-late-candidate' ? 2 : 1,
      promotions: variant === 'stale-parent-late-candidate' ? 2 : 0 };
    const actual = { status: current.status, stale: stale?.status ?? '',
      best: String(target.ref('best')), pairs: count('physical-slot'), promotions: count('experiment') };
    assert.deepEqual(actual, expected);
    if (stale) assert.equal(object(node(stale, 'P12')!.action!.receipt!.output).updated, false);
    if (variant === 'target-met') assert.equal(object(current.conclusion!.output).targetMet, true);
    return { expected, actual, trace: { original: chronology(current), subsequent: stale ? chronology(stale) : [], physical: target.activity() } };
  }, round);
