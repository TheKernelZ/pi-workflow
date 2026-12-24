import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { signature } from '../src/data.ts';
import type { Action, Context, Json, State, Workflow } from '../src/index.ts';
import { correlateDiagnosis, diagnosisReport, extendDiagnosis, offlineDiagnosis, readDiagnosisSupplement, reviewDiagnosis,
  type DiagnosisFixture } from '../examples/offline/diagnosis.ts';
import { deliveryEvidence, offlineDeliveryRework, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { offlinePerformance, performanceEvidence, performanceReviewBinding, verifyPerformanceReview,
  type PerformanceFixture } from '../examples/offline/performance.ts';
import { object, type OfflineTarget } from '../examples/offline/support.ts';
import { node, nodeWhen, until } from './matrix-support.ts';
import { approve, businessFixture, pair } from './round2-business-support.ts';
import { agent, reply, scripted } from './support.ts';

const modes = ['serial', 'group', 'graph'] as const;
const variants = ['normal', 'condition', 'retry', 'reverse'] as const;
type Mode = typeof modes[number];
type Source = () => Json | Promise<Json>;
const resource = (id: string) => `private:${id.toLowerCase()}` as const;

// Hand-written oracle, independent of the adapters. Legacy groups are homogeneous read batches;
// they cannot overlap a guarded Action with an Agent, express a graph slot, or bypass batch joins.
const expected = {
  DX: { normal: ['CONFIRMED', 2, 4, 0], condition: ['INCONCLUSIVE', 0, 3, 0],
    retry: ['CONFIRMED', 3, 4, 1], reverse: ['CONFIRMED', 2, 4, 0] },
  FX: { normal: ['completed', 'next', 'pass', 1, 3], condition: ['blocked', 'parent', 'pass', 1, 0],
    retry: ['completed', 'next', 'pass', 2, 3], reverse: ['completed', 'next', 'pass', 1, 3] },
  PX: { normal: ['completed', 'next', 0, 1], condition: ['blocked', 'parent', 0, 0],
    retry: ['completed', 'next', 1, 1], reverse: ['completed', 'next', 0, 1] }
} as const;

/** Thin old definition: real durable reads and real outer approvals, no emulated graph interface. */
function legacy(mode: Mode, name: string, body: (ctx: Context, read: ReturnType<typeof legacyReads>['read'], key: (id: string) => string) => Promise<void>,
  effects: Record<string, (input: Json, key: string) => Json>) {
  const reads = legacyReads(mode), seed = randomUUID();
  const committed = new Map<string, Json>(), counts: string[] = [];
  const actions = Object.fromEntries(Object.entries(effects).map(([id, effect]): [string, Action] => [id.toLowerCase(), {
    version: 1, requiresApproval: id !== 'archive', async execute(ctx) {
      assert.ok(!committed.has(ctx.key));
      const value = effect(ctx.input, ctx.key);
      committed.set(ctx.key, value); counts.push(id); return value;
    }, async reconcile({ key }) {
      return committed.has(key) ? { status: 'completed', output: committed.get(key)! } : { status: 'unknown' };
    }
  }]));
  const flow: Workflow = { name, version: 1, resources: { actions }, uses: { actions: Object.keys(actions).map(resource) },
    run: ctx => body(ctx, reads.read, id => signature([seed, id])) };
  return { flow, counts, completedReads: reads.completed, script: reads.script };
}

function legacyReads(mode: Mode) {
  const queries = new Map<string, Source>(), completed: string[] = [];
  const answer = async (ctx: { messages: unknown }) => {
    const text = JSON.stringify(ctx.messages);
    const id = [...queries.keys()].find(name => text.includes(`full-read/${name};`));
    assert.ok(id, 'model must read an enrolled fixture source');
    const data = await queries.get(id)!(); completed.push(id);
    return reply(JSON.stringify(data));
  };
  const script = scripted(...Array(24).fill(answer));
  const read = async (ctx: Context, entries: [string, Source][], reverse = false) => {
    const order = reverse ? [...entries].reverse() : entries;
    const earlier = Promise.withResolvers<void>();
    for (const [id, source] of order) queries.set(id, async () => {
      if (mode === 'group' && reverse && id !== order[0][0]) await earlier.promise;
      const data = await source();
      if (id === order[0][0]) earlier.resolve();
      return data;
    });
    const task = ([id]: [string, Source]) => ({ id, agent, prompt: `full-read/${id};`, verify: (text: string) => JSON.parse(text) !== undefined });
    const out: Record<string, Json> = {};
    const results = mode === 'group' && entries.length > 1 ? await ctx.parallel(entries.map(task)) : [];
    for (const [i, entry] of (results.length ? entries : order).entries()) {
      const value = results[i] ?? await ctx.run(task(entry));
      assert.equal(value.status, 'verified'); out[value.id] = JSON.parse(value.text);
    }
    return out;
  };
  return { completed, read, script };
}

const action = async (ctx: Context, id: string, input: Json) => (await ctx.action({ id, action: resource(id), input,
  ...(id === 'archive' ? {} : { approval: { message: `Approve fixture action ${id}` } }) })).output;
const out = (state: State, id: string) => object(node(state, id)!.output);
const count = (sink: OfflineTarget, target: string) => sink.activity().filter(row => row.target === target && row.phase === 'execute').length;
const completed = (sink: OfflineTarget, target: string) => sink.counts().find(row => row.target === target)?.calls ?? 0;

for (const mode of modes) for (const variant of variants) {
  test(`Q01 full DX contract ${mode}/${variant}`, { timeout: 15000 }, async t => {
    const { sink, engine } = businessFixture(t), retry = variant === 'retry', reverse = variant === 'reverse';
    const full = variant === 'normal' || reverse;
    const f: DiagnosisFixture = { request: 'req', rev: 2, reviewedRev: 2, independent: true, readSources: true, envoy: 'hit', expert: false,
      attempts: [{ key: 'a', prefill: 'pa', decode: 'da' }, { key: 'b', prefill: 'pb', decode: 'db' }],
      prefill: [{ attempt: 'a', worker: 'pa', id: 'PA' }, { attempt: 'b', worker: 'pb', id: 'PB' }],
      decode: [{ attempt: 'a', worker: 'da', id: 'DA' }, ...(full ? [{ attempt: 'b', worker: 'db', id: 'DB' }] : [])],
      ...(retry ? { followup: { attempt: 'b', side: 'decode' } } : {}), proof: { report: 'CONFIRMED', direct: 'e-req', attributed: ['a', 'b'] } };
    sink.seedDiagnosisReadback('req', 2, ['PA', 'PB', 'DA', ...(full ? ['DB'] : [])]);
    if (retry) { sink.seedDiagnosisReadback('req', 3, ['PA', 'PB', 'DA', 'DB']); sink.seedDiagnosisProbe('req', 'decode', 'b', 1, ['DB']); }
    let probes = 0, reviews = 0;
    const old = legacy(mode, 'full-dx', async (ctx, read) => {
      await read(ctx, [['D01', () => ({ source: 'history-not-proof' })]]);
      const sources = await read(ctx, [['D03', () => ({ status: f.envoy, row: 'e-req', source: 'offline-envoy-v1' })],
        ['D04', () => ({ row: 'f-req', source: 'offline-frontend-v1' })]]);
      const { D06, D07 } = await read(ctx, [['D06', () => f.attempts.map(a => correlateDiagnosis(f, 'prefill', a.key))],
        ['D07', () => f.attempts.map(a => correlateDiagnosis(f, 'decode', a.key))]], reverse);
      const data = diagnosisReport(f, { gateway: sources.D03, frontend: sources.D04, slots: [...D06 as Json[], ...D07 as Json[]],
        expert: false, prefillCount: 2, bothSides: true });
      let review = reviewDiagnosis(f, sink, data); reviews++;
      await action(ctx, 'archive', review);
      if (retry) {
        const result = await read(ctx, [['probe', () => { probes++; return readDiagnosisSupplement(f, sink, 1); }]]);
        review = reviewDiagnosis(f, sink, extendDiagnosis(f, review, 1, result.probe)); reviews++;
        const receipt = object((await ctx.action({ id: 'archive-revision', action: 'private:archive', input: review })).output);
        assert.equal(receipt.knowledge, true);
      }
      await ctx.conclude({ passed: true, output: review });
    }, { archive(value) {
      const doc = object(value);
      return sink.archiveDiagnosis('req', Number(doc.rev), String(doc.proof), doc.qualified === true);
    } });
    const flow = mode === 'graph' ? offlineDiagnosis(f, sink, { prefill: async () => {
      if (reverse) await until(() => completed(sink, 'decode-read'), n => n === 2, 'Decode finishes before Prefill');
    } }) : old.flow;
    const done = await (await engine(flow, mode === 'graph' ? scripted() : old.script).start(flow.name, 'full DX contract')).done;
    const report = object(done.conclusion!.output);
    assert.equal(done.status, 'completed');
    assert.deepEqual([report.verdict, sink.diagnosisKnowledge('req')?.rev ?? 0, report.readBack,
      mode === 'graph' ? count(sink, 'diagnosis-probe') : probes], expected.DX[variant]);
    assert.equal(mode === 'graph' ? count(sink, 'diagnosis-review') : reviews, retry ? 2 : 1);
    assert.deepEqual(sink.diagnosisCases('req').map(row => row.rev), retry ? [2, 3] : [2]);
    const slots = report.slots as Json[];
    assert.deepEqual(slots.map(value => { const r = object(value); return [r.attempt, r.side, r.worker, r.ids]; }),
      [['a', 'prefill', 'pa', ['PA']], ['b', 'prefill', 'pb', ['PB']], ['a', 'decode', 'da', ['DA']], ['b', 'decode', 'db', full || retry ? ['DB'] : []]]);
    const inspections = mode === 'graph' ? done.graphEvents!.filter(e => e.type === 'verified' && /D0[67]@/.test(e.node ?? '')).map(e => e.node!.slice(0, 3)) : old.completedReads;
    if (reverse) assert.ok(inspections.indexOf('D07') < inspections.indexOf('D06'));
    if (mode === 'group') assert.ok(done.operations!.filter(op => op.kind === 'group').length < done.steps.length);
  });

  test(`Q01 full FX contract ${mode}/${variant}`, { timeout: 15000 }, async t => {
    const { sink, engine } = businessFixture(t), retry = variant === 'retry', reverse = variant === 'reverse';
    const f: DeliveryFixture = { parent: 'parent', tree: 'next', host: 'cpu-fixture', checkout: 'cpu-worktree',
      diff: ['first', '+second'], reads: [1, 0], plan: ['typecheck', 'test'], cpu: retry ? 'environment_failure' : 'pass',
      ...(retry ? { cpuRetest: { outcome: 'pass' } } : {}), ...(variant === 'condition' ? { retest: { checkout: 'wrong-worktree' } } : {}),
      functionalTree: 'next', approve: true };
    sink.seed('parent', 'parent'); sink.seed('remote', 'parent'); sink.seed('staged', 'next'); sink.seedDiff('next', f.diff);
    const e = deliveryEvidence(f, sink);
    let oldEvidence: { cpu: Json; functional: Json; review: Json } | undefined;
    const old = legacy(mode, 'full-fx', async (ctx, read, key) => {
      const r = await read(ctx, [['F09', () => e.reviewDiff(f.tree, key('F09'))], ['F10', () => e.measured(key('F10'))]], reverse);
      assert.ok(e.validCPU(r.F10, f.cpu));
      const cpu = retry ? await action(ctx, 'F10R', r.F10) : r.F10;
      assert.ok(e.validCPU(cpu, 'pass', retry ? object(r.F10).receipt : null));
      if (retry) assert.notEqual(object(cpu).measurement, object(r.F10).measurement);
      const { F11 } = await read(ctx, [['F11', () => e.functional(cpu)]]);
      oldEvidence = { cpu, functional: F11, review: r.F09 };
      const verdict = e.deliveryDecision(cpu, r.F09, F11);
      if (verdict.deliver) {
        const commit = await action(ctx, 'F13', verdict), push = await action(ctx, 'F14', commit), image = await action(ctx, 'F15', push);
        assert.equal(object(commit).ok && object(push).ok && object(image).ok, true);
        assert.equal(object(image).deployed, false);
      }
      await ctx.conclude({ passed: verdict.deliver, output: verdict });
    }, { F10R: (input, key) => e.measured(key, input), F13: e.commit, F14: e.push, F15: e.image });
    const flow = mode === 'graph' ? offlineDeliveryRework([f], sink, { review: async () => {
      if (reverse) await until(() => completed(sink, 'functional'), Boolean, 'F11 before diff review');
    } }) : old.flow;
    const owner = engine(flow, mode === 'graph' ? scripted() : old.script);
    let state = await (await owner.start(flow.name, 'full FX contract')).done;
    const writes = () => mode === 'graph' ? ['commit', 'push', 'image'].map(id => count(sink, id)) : ['F13', 'F14', 'F15'].map(id => Number(old.counts.includes(id)));
    assert.deepEqual(writes(), [0, 0, 0]);
    if (retry) {
      assert.equal(sink.ref('remote'), 'parent');
      state = await approve(owner, state, 'F10R');
      assert.deepEqual(writes(), [0, 0, 0]);
    }
    if (variant !== 'condition') for (const [i, id] of ['F13', 'F14', 'F15'].entries()) {
      assert.equal(writes()[i], 0);
      state = await approve(owner, state, id);
      assert.equal(writes()[i], 1);
    }
    const fx = mode === 'graph' ? { cpu: out(state, 'F10S'), review: out(state, 'F09'),
      functional: object(node(state, 'F11')!.action!.receipt!.output) } : oldEvidence!;
    const cpu = object(fx.cpu), func = object(fx.functional), review = object(fx.review);
    assert.deepEqual([state.status, sink.ref('remote'), cpu.outcome, mode === 'graph' ? count(sink, 'cpu-checkout') :
      old.completedReads.filter(id => id === 'F10').length + Number(old.counts.includes('F10R')), writes().reduce((a, b) => a + b, 0)], expected.FX[variant]);
    assert.deepEqual([func.host, func.checkout, func.tree, func.preTree, func.postTree, func.commands, func.cpuReceipt],
      [f.host, variant === 'condition' ? 'wrong-worktree' : f.checkout, f.tree, f.tree, f.tree, f.plan, cpu.receipt]);
    assert.equal(e.verifyFunctional(func, cpu), variant !== 'condition');
    assert.equal(review.complete, true);
    assert.deepEqual(sink.diffReads(f.tree, String(review.reviewKey)), f.reads);
    if (reverse) {
      const returned = mode === 'graph' ? state.graphEvents!.filter(event => event.type === 'verified').map(event => event.node) : old.completedReads;
      assert.ok(returned.indexOf(mode === 'graph' ? 'F11' : 'F10') < returned.indexOf('F09'));
    }
  });

  test(`Q01 full PX contract ${mode}/${variant}`, { timeout: 15000 }, async t => {
    const { sink, engine } = businessFixture(t), retry = variant === 'retry', reverse = variant === 'reverse';
    const f: PerformanceFixture = { parent: 'parent', candidate: 'next', approve: true, upstream: true, kernelReady: false, finalReview: 'approve',
      pair: retry ? { ...pair, loadB: 'drift' } : pair, ...(retry ? { retestPair: pair } : {}) };
    const e = performanceEvidence(f);
    sink.seed('best', 'parent');
    const terminalSource = (bound: NonNullable<ReturnType<typeof performanceReviewBinding>>) => ({ ...bound,
      ...(variant === 'condition' ? { measurement: 'unrelated-measurement' } : {}), verdict: 'approve' as const });
    let terminal: ReturnType<typeof terminalSource> | undefined, oldPair: Json = null, oldPre: Json = null;
    const oldStages: string[] = [];
    const old = legacy(mode, 'full-px', async (ctx, read, key) => {
      const preflight = await read(ctx, [['P01', () => e.contract], ['P02', () => f.pair.fingerprintA]], reverse);
      assert.equal(signature(preflight.P01), e.contractHash); assert.equal(preflight.P02, e.contract.slot);
      oldPre = (await read(ctx, [['P08', () => e.review(f.candidate, key('P08'))]])).P08;
      oldPair = await action(ctx, 'P09', e.contract);
      const bound = performanceReviewBinding(f.parent, f.candidate, e.contractHash, oldPre, oldPair);
      assert.ok(bound);
      terminal = terminalSource(bound);
      const reviewed = verifyPerformanceReview(bound, terminal);
      const promoted = reviewed.ok ? object(await action(ctx, 'P12', reviewed)).updated === true : false;
      await ctx.conclude({ passed: promoted, output: reviewed });
    }, { P09: (input, key) => {
      assert.equal(signature(input), e.contractHash);
      oldStages.push('A', ...e.stages);
      return e.measurement(key);
    }, P12: value => e.promote(sink, value) });
    const flow = mode === 'graph' ? offlinePerformance(f, sink, { finalReview: actual => terminal = terminalSource(actual), review: async () => {
      if (reverse) await until(() => completed(sink, 'physical-slot'), Boolean, 'paired read-back before pre-review');
    } }) : old.flow;
    const owner = engine(flow, mode === 'graph' ? scripted() : old.script), run = await owner.start(flow.name, 'full PX contract');
    const initial = reverse && mode === 'graph' ? await nodeWhen(owner, run, 'P09', 'awaiting_response') : await run.done;
    assert.equal(mode === 'graph' ? count(sink, 'physical-slot') : old.counts.length, 0);
    let state = await approve(owner, initial, 'P09');
    const observed = mode === 'graph' ? out(state, 'P09') : object(oldPair), pre = mode === 'graph' ? out(state, 'P08') : object(oldPre);
    assert.equal(sink.ref('best'), 'parent');
    assert.ok(terminal);
    assert.deepEqual([terminal.parent, terminal.candidate, terminal.preReview, terminal.measurement, terminal.measured, terminal.contract],
      ['parent', 'next', pre.reviewKey, variant === 'condition' ? 'unrelated-measurement' : observed.measurement, signature(observed), e.contractHash]);
    assert.deepEqual(mode === 'graph' ? sink.activity().filter(row => row.target === 'physical-slot' && row.phase !== 'execute').map(row => row.phase) : oldStages,
      ['A', 'B', 'restored', ...(retry ? ['A-retest', 'B-retest', 'retest-restored'] : [])]);
    if (variant !== 'condition') state = await approve(owner, state, 'P12');
    assert.deepEqual([state.status, sink.ref('best'), observed.retests,
      mode === 'graph' ? count(sink, 'experiment') : Number(old.counts.includes('P12'))], expected.PX[variant]);
    if (reverse) {
      if (mode === 'graph') {
        const order = state.graphEvents!.filter(event => event.type === 'verified').map(event => event.node);
        assert.ok(order.indexOf('P09') < order.indexOf('P08'));
      } else assert.ok(old.completedReads.indexOf('P02') < old.completedReads.indexOf('P01'));
    }
  });
}
