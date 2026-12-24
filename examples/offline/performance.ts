import type { GraphActionContext, GraphNode, Json, Workflow, Workflows } from '../../src/index.ts';
import { signature } from '../../src/data.ts';
import { object, reduce, type OfflineTarget } from './support.ts';

export type Pair = { a: number; b: number; samplesA: number; samplesB: number; direction: 'lower' | 'higher';
  noise: number; minimum: number; loadA: string; loadB: string; fingerprintA: string; fingerprintB: string;
  correct: boolean; restored: boolean; errors: number; };
type Preflight = { correctness: boolean; microbench: boolean; profile: boolean; samples: boolean; gain: boolean; noise: boolean };
type PairAudit = { scriptA: string; scriptB: string; protocolA: string; protocolB: string; rawCandidate: string; rawValid: boolean };
type TerminalReviewBinding = { parent: string; candidate: string; preReview: string; measurement: string; measured: string; contract: string };
type TerminalReview = TerminalReviewBinding & { verdict: 'approve' | 'reject' };

export function performanceReviewBinding(parent: string, candidate: string, contract: string, preReview: Json, pair: Json): TerminalReviewBinding | undefined {
  const pre = object(preReview), actual = object(pair);
  if (pre.reviewed !== true || pre.parent !== parent || pre.candidate !== candidate || typeof pre.reviewKey !== 'string' ||
    actual.verdict !== 'pass' || actual.restored !== true || actual.parent !== parent || actual.candidate !== candidate ||
    actual.contract !== contract || typeof actual.measurement !== 'string') return;
  return { parent, candidate, preReview: pre.reviewKey, measurement: actual.measurement, measured: signature(pair), contract };
}

export function verifyPerformanceReview(expected: TerminalReviewBinding, review: TerminalReview | undefined) {
  const stamp = signature(review ?? null);
  return { ...expected, review: stamp, ok: stamp === signature({ ...expected, verdict: 'approve' }) };
}
export type PerformanceFixture = { parent: string; candidate: string; approve: boolean; upstream: boolean; kernelReady: boolean;
  baselinePassed?: boolean; pair: Pair; preflight?: Preflight; audit?: PairAudit; retestPair?: Pair; retestAudit?: PairAudit;
  finalReview?: 'approve' | 'reject'; recoverablePair?: boolean; requiresParent?: boolean; goal?: number };

const samples = 1000, errorLimit = 0.001;

export function pairVerdict(p: Pair) {
  if (p.samplesA !== samples || p.samplesB !== samples) return 'samples';
  if (p.loadA !== p.loadB || p.fingerprintA !== p.fingerprintB || !p.correct || !p.restored ||
    !Number.isFinite(p.errors) || p.errors < 0 || p.errors > errorLimit) return 'incomparable';
  if (![p.a, p.b, p.noise, p.minimum].every(Number.isFinite) || p.a === 0 || p.noise < 0 || p.minimum <= 0) return 'metric';
  const gain = ((p.direction === 'lower' ? p.a - p.b : p.b - p.a) / Math.abs(p.a)) * 100;
  return gain >= p.minimum && gain > p.noise ? 'pass' : 'gain';
}

type PerformanceHooks = Partial<Record<'review' | 'afterBaseline' | 'baseline' | 'afterPromotionWrite', (ctx: GraphActionContext) => Promise<void>>> & {
  /** Independent fixture verdict source. It cannot supply a measurement or waive a guard. */
  finalReview?(binding: Readonly<TerminalReviewBinding>): TerminalReview | undefined;
};
export function performanceEvidence(f: PerformanceFixture) {
  const baselinePassed = f.baselinePassed !== false;
  const contract = { parent: f.parent, candidate: f.candidate, direction: f.pair.direction, noise: f.pair.noise,
    minimum: f.pair.minimum, load: f.pair.loadA, slot: f.pair.fingerprintA, script: f.audit?.scriptA ?? null,
    protocol: f.audit?.protocolA ?? null, samples, errorLimit, requireCorrectness: true, requireRestoration: true };
  const contractHash = signature(contract);
  const raw = (candidate: string, p: Pair, audit?: PairAudit) => signature([candidate, p.b, p.samplesB, p.loadB, p.fingerprintB,
    audit?.scriptB ?? null, audit?.protocolB ?? null]);
  const reported = (p: Pair, audit?: PairAudit) => audit ? audit.rawValid ? raw(audit.rawCandidate, p, audit) : 'invalid-receipt' : null;
  const sameContract = (p: Pair, audit?: PairAudit) => p.direction === contract.direction && p.noise === contract.noise &&
    p.minimum === contract.minimum && p.loadA === contract.load && p.fingerprintA === contract.slot &&
    (audit?.scriptA ?? null) === contract.script && (audit?.protocolA ?? null) === contract.protocol;
  const validMetric = (p: Pair) => ['lower', 'higher'].includes(p.direction) &&
    [p.a, p.noise, p.minimum].every(Number.isFinite) && p.noise >= 0 && p.minimum > 0;
  const hardGuards = (p: Pair) => [
    ...(!baselinePassed ? ['baseline-failure'] : []),
    ...(p.correct !== true ? ['correctness'] : []),
    ...(p.restored !== true ? ['restoration'] : []),
    ...(!Number.isFinite(p.errors) || p.errors < 0 || p.errors > errorLimit ? ['error-rate'] : [])
  ];
  const observation = (p: Pair, audit?: PairAudit) => {
    const receipt = reported(p, audit);
    const hard = hardGuards(p);
    if (p.samplesA !== samples || p.samplesB !== samples) hard.push('samples');
    if (!validMetric(p) || p.a === 0 || !Number.isFinite(p.b)) hard.push('metric');
    if (audit && receipt !== raw(f.candidate, p, audit)) hard.push('raw-receipt');
    const comparison = !sameContract(p, audit) ? 'contract-drift' : audit ?
      p.loadB !== contract.load ? 'workload' : audit.scriptB !== contract.script ? 'script' :
        p.fingerprintB !== contract.slot ? 'device-fingerprint' : audit.protocolB !== contract.protocol ? 'protocol' : null :
      p.loadA !== p.loadB || p.fingerprintA !== p.fingerprintB ? 'incomparable' : null;
    return { verdict: hard[0] ?? comparison ?? pairVerdict(p), hard, comparison, metrics: p,
      script: audit?.scriptB ?? null, protocol: audit?.protocolB ?? null, raw: receipt };
  };
  const first = observation(f.pair, f.audit);
  const retestAudit = f.retestAudit ?? f.audit;
  // A bounded repeat is for comparability only. It cannot erase a correctness, safety or evidence failure.
  const repeat = first.hard.length === 0 && first.comparison && first.comparison !== 'contract-drift' ? f.retestPair : undefined;
  const drift = repeat !== undefined && !sameContract(repeat, retestAudit);
  const repeated = repeat && !drift ? observation(repeat, retestAudit) : null;
  const observed = repeated ?? first;
  const finalVerdict = drift ? 'contract-drift' : observed.verdict;
  const measurement = (key: string) => ({ A: baselinePassed, B: baselinePassed && observed.metrics.correct, restored: observed.metrics.restored,
    parent: f.parent, candidate: f.candidate, contract: contractHash, measurement: key,
    verdict: finalVerdict, raw: observed.raw, retests: repeated ? 1 : 0, first, repeat: repeated });
  const stages = [...(baselinePassed ? ['B'] : []), f.pair.restored ? 'restored' : 'restoration-unknown',
    ...(repeated ? ['A-retest', 'B-retest', repeated.metrics.restored ? 'retest-restored' : 'retest-restoration-unknown'] : [])];
  const review = (candidate: Json, key: string) => ({ reviewed: f.approve, candidate, parent: f.parent, reviewKey: key });
  const promote = (sink: OfflineTarget, value: Json) => ({ updated: object(value).ok === true &&
    object(value).candidate === f.candidate && object(value).parent === f.parent && object(value).contract === contractHash &&
    sink.update('best', f.parent, f.candidate) });
  return { baselinePassed, contract, contractHash, validMetric, hardGuards, measurement, stages, review, promote, restored: observed.metrics.restored };
}

export function offlinePerformance(fixture: PerformanceFixture, sink: OfflineTarget, hooks: PerformanceHooks = {}): Workflow {
  const f = structuredClone(fixture);
  const { baselinePassed, contract, contractHash, validMetric, hardGuards, measurement, stages, review, promote, restored } = performanceEvidence(f);
  const pre = f.preflight;
  const baseline = { baseline: f.pair.a, passed: baselinePassed, restored: true };
  const targetReached = f.goal !== undefined && Number.isFinite(f.goal) && Number.isFinite(f.pair.a) &&
    (f.pair.direction === 'lower' ? f.pair.a <= f.goal : f.pair.a >= f.goal);
  const nodes: GraphNode[] = [
    reduce('P01', [], () => ({ minimum: f.pair.minimum, noise: f.pair.noise })),
    reduce('P02', [], () => f.pair.fingerprintA), pre ?
      { id: 'P03', kind: 'action', needs: ['P01', 'P02'], action: 'private:baseline', input: f.parent,
        verify: output => object(output).restored === true } : reduce('P03', ['P01', 'P02'], () => baseline),
    reduce('P04', ['P03'], () => 'offline profile'), reduce('P05', ['P02'], () => f.upstream),
    reduce('P06', ['P04', 'P05'], () => f.upstream ? 'upstream' : 'kernel'),
    reduce('P07', ['P06'], () => ({ candidate: f.candidate, parent: f.parent, safe: (!f.requiresParent || sink.ref('best') === f.parent) && (!pre || pre.samples && pre.gain && pre.noise) && (f.upstream || f.kernelReady && (!pre || pre.correctness && pre.microbench && pre.profile)) }),
      x => object(x).safe === true),
    { id: 'P08', kind: 'action', action: 'private:review', needs: ['P07'], input: f.candidate, verify: value => typeof object(value).reviewed === 'boolean' },
    { id: 'P09', kind: 'action', action: 'private:pair', needs: ['P07'], approval: 'Approve the entire offline A/B pair and fixed contract',
      input: contract, verify: x => object(x).verdict === 'interrupted' ||
        (object(x).contract === contractHash && typeof object(x).measurement === 'string' && typeof object(x).verdict === 'string') },
    reduce('P10', ['P09'], ({ results }) => results.P09),
    reduce('P11', ['P08', 'P10'], ({ results }) => {
      if (f.finalReview !== 'approve') return { ok: false };
      const expected = performanceReviewBinding(f.parent, f.candidate, contractHash, results.P08, results.P10);
      if (!expected) return { ok: false };
      // The shorthand is an explicit approval in this offline fixture, applied only to this accepted evidence.
      const review: TerminalReview | undefined = hooks.finalReview ? hooks.finalReview(Object.freeze({ ...expected })) : { ...expected, verdict: 'approve' };
      return verifyPerformanceReview(expected, review);
    }, x => object(x).ok === true),
    { id: 'P12', kind: 'action', action: 'private:promote', needs: ['P11'], view: { results: { P11: true } },
      input: ({ results }) => results.P11, approval: 'Approve simulated best + compare parent', verify: x => object(x).updated === true }
  ];
  return { name: 'offline-performance', version: 2, graphFormat: 1, uses: { actions: ['private:review', 'private:pair', 'private:promote', ...(pre ? ['private:baseline' as const] : [])] },
    resources: { actions: {
      ...(pre ? { baseline: sink.action('baseline', () => baseline,
        { beforeEffect: hooks.baseline, resource: 'physical-slot' }) } : {}),
      review: sink.action('performance-review', (value, ctx) => review(value, ctx.key),
        { beforeEffect: hooks.review, resourceMode: 'read' }),
      pair: sink.action('physical-slot', (value, ctx) => {
        if (signature(value) !== contractHash) throw new Error('Offline pair contract changed');
        if (f.recoverablePair) sink.finishRecoverablePair(ctx.key, restored);
        return measurement(ctx.key);
      }, { approval: true, safe: () => restored,
        async beforeEffect(ctx) {
          if (signature(ctx.input) !== contractHash) throw new Error('Offline pair contract changed');
          if (f.recoverablePair) sink.beginRecoverablePair(ctx, f.candidate);
          else sink.stage('physical-slot', ctx, 'A');
          if (hooks.afterBaseline) await hooks.afterBaseline(ctx);
          for (const stage of stages) sink.stage('physical-slot', ctx, stage);
        } }),
      promote: sink.action('experiment', value => promote(sink, value), { approval: true, afterEffect: hooks.afterPromotionWrite })
    } }, async run(ctx) {
      const targetCheck = reduce('P04', ['P03'], ({ results }) => {
        const measured = object(results.P03);
        return measured.passed === true && measured.baseline === f.pair.a && measured.restored === true &&
          hardGuards(f.pair).length === 0 && validMetric(f.pair) && f.pair.samplesA === samples &&
          (!pre || pre.samples && pre.noise);
      }, value => value === true);
      const result = await ctx.graph({ id: 'performance', version: 2, generation: 1, input: f,
        nodes: targetReached ? [...nodes.slice(0, 3), targetCheck] : nodes });
      await ctx.conclude({ passed: result.passed, output: { candidate: f.candidate, targetMet: targetReached && result.passed } });
    } };
}

/** The offline caller cannot open the next run on an external write whose P12 receipt is not yet durable. */
export async function startPerformanceAfter(previous: Workflows, runId: string, next: Workflows, f: PerformanceFixture, target: OfflineTarget) {
  const state = await previous.status(runId);
  const graph = state.graphs?.find(g => g.id === 'performance');
  const promoted = graph?.nodes.find(n => n.id === 'P12');
  if (state.workflow !== 'offline-performance' || state.status !== 'completed' || object(state.conclusion?.output).candidate !== f.parent ||
    promoted?.status !== 'verified' || promoted.action?.receipt?.safe !== true || object(promoted.action.receipt.output).updated !== true ||
    target.ref('best') !== f.parent) throw new Error('Previous experiment not durably promoted');
  return next.start('offline-performance', 'next candidate after durable promotion');
}
