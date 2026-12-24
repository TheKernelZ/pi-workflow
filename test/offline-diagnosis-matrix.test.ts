import assert from 'node:assert/strict';
import { join } from 'node:path';
import { Socket } from 'node:net';
import { Workflows, initializeGraphCoordination, type Json, type Workflow } from '../src/index.ts';
import { offlineDiagnosis, type DiagnosisFixture } from '../examples/offline/diagnosis.ts';
import { OfflineTarget, object } from '../examples/offline/support.ts';
import { chronology, matrix, node, nodeWhen, until } from './matrix-support.ts';
import { agent, reply, scripted, temp } from './support.ts';

const ordered = ['history', 'envoy', 'frontend', 'prefill-read', 'decode-read', 'expert', 'diagnosis-review', 'diagnosis-case', 'diagnosis-probe'];
const frozen: DiagnosisFixture = { request: 'r-frozen', rev: 2, reviewedRev: 2, independent: true,
  envoy: 'hit', expert: false, readSources: true, attempts: [{ key: 'a', prefill: 'p1', decode: 'd1' }],
  prefill: [{ attempt: 'a', worker: 'p1', id: 'PF' }], decode: [{ attempt: 'a', worker: 'd1', id: 'DL' }] };
function fixture(t: Parameters<typeof temp>[0]) {
  const root = temp(t), sink = new OfflineTarget(join(root, 'diagnosis.sqlite'));
  t.after(() => sink.close());
  const coordination = { directory: root, domain: 'diagnosis-offline', version: 1,
    resolve: ({ key }: { key: string }) => key, resources: Object.fromEntries(ordered.map(k => [k, {}])) };
  initializeGraphCoordination(coordination);
  const script = scripted();
  const engine = (flow: ReturnType<typeof offlineDiagnosis>) => new Workflows({ ...script, directory: join(root, 'runs'), workflows: [flow], coordination });
  return { root, engine, sink, script };
}

const routes = [
  ['gateway-reject', { envoy: 'rejected', frontend: false }, ['history', 'envoy', 'diagnosis-case'], 'REJECTED', []],
  ['miss', { envoy: 'unobserved', frontend: false }, ['history', 'envoy', 'diagnosis-case'], 'INCONCLUSIVE', []],
  ['envoy-select', { independent: false, expert: true }, ['history', 'envoy', 'frontend', 'prefill-read', 'decode-read', 'expert', 'diagnosis-case'], 'CONFIRMED', ['PF', 'DL']],
  ['prefill-only', { attempts: [{ key: 'a', prefill: 'p1' }] }, ['history', 'envoy', 'frontend', 'prefill-read', 'diagnosis-case'], 'INCONCLUSIVE', ['PF']],
  ['decode-only', { attempts: [{ key: 'a', decode: 'd1' }] }, ['history', 'envoy', 'frontend', 'decode-read', 'diagnosis-case'], 'INCONCLUSIVE', ['DL']],
  ['aggregate-worker', { aggregate: true }, ['history', 'envoy', 'frontend', 'prefill-read', 'diagnosis-case'], 'CONFIRMED', ['PF', 'DL']],
  ['no-expert', {}, ['history', 'envoy', 'frontend', 'prefill-read', 'decode-read', 'diagnosis-case'], 'CONFIRMED', ['PF', 'DL']]
] as const satisfies readonly (readonly [string, Partial<DiagnosisFixture>, readonly string[], string, readonly string[]])[];
for (const [variant, input, wantSources, verdict, ids] of routes) matrix('DX03', variant, async t => {
  const { sink, engine, script } = fixture(t);
  const f: DiagnosisFixture = { ...frozen, ...input };
  const envoy = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  const flow = offlineDiagnosis(f, sink, { envoy: async () => { envoy.resolve(); await release.promise; } });
  const w = engine(flow), run = await w.start(flow.name, 'frozen route');
  try {
    await Promise.race([envoy.promise, run.done.then(() => assert.fail('envoy lookup must execute'))]);
    if (variant === 'envoy-select') {
      assert.equal(node(await w.status(run.id), 'D04')!.status, 'pending');
      assert.equal(sink.activity().some(row => row.target === 'frontend'), false);
    }
    release.resolve(); const done = await run.done;
    const report = object(done.conclusion!.output), calls = sink.activity().filter(r => r.phase === 'execute').map(r => r.target);
    const expected = { calls: [...wantSources], rows: [...ids], verdict, modelCalls: 0 };
    const actual = { calls: ordered.filter(target => calls.includes(target)), rows: (report.rows as Array<{ ids: string[] }>).flatMap(row => row.ids),
      verdict: report.verdict, modelCalls: script.faux.state.callCount };
    assert.deepEqual(actual, expected);
    assert.equal(calls.length, expected.calls.length);
    assert.equal(node(done, 'D09')!.status, f.expert ? 'verified' : 'not_selected');
    return { expected, actual, trace: { targets: sink.activity(), graph: chronology(done), edges: done.graphs![0].edges! } };
  } finally { release.resolve(); await run.done.catch(() => {}); }
});

for (const report of ['CONFIRMED', 'LIKELY', 'INCONCLUSIVE'] as const)
  for (const variant of ['complete', 'no-row-readback', 'no-direct-proof', 'no-attribution'] as const) matrix('DX05', `${report}.${variant}`, async t => {
    const { sink, engine } = fixture(t);
    sink.seedDiagnosisReadback(frozen.request, frozen.rev, variant === 'no-row-readback' ? ['PF'] : ['PF', 'DL']);
    const f: DiagnosisFixture = { ...frozen, proof: { report, direct: variant === 'no-direct-proof' ? '' : 'e-r-frozen',
      attributed: variant === 'no-attribution' ? [] : ['a'] } };
    const flow = offlineDiagnosis(f, sink), w = engine(flow), run = await w.start(flow.name, 'proof fixture');
    const done = await run.done, review = object(node(done, 'D11')!.output), archive = object(node(done, 'D12')!.output);
    const known = report === 'CONFIRMED' && variant === 'complete';
    const expected = { recorded: true, knowledge: known, rows: variant === 'no-row-readback' ? 1 : 2,
      direct: variant !== 'no-direct-proof', attribution: variant !== 'no-attribution', reviewed: report };
    const actual = { recorded: archive.added, knowledge: sink.diagnosisKnowledge(f.request)?.rev === f.rev,
      rows: review.readBack, direct: review.direct, attribution: review.attribution, reviewed: review.verdict };
    assert.deepEqual(actual, expected);
    assert.equal(sink.activity().filter(r => r.target === 'diagnosis-review' && r.phase === 'execute').length, 1);
    return { expected, actual, trace: { review, store: sink.diagnosisCases(f.request), events: chronology(done), attempts: sink.activity() } };
  });

for (let round = 1; round <= 10; round++) matrix('DX05', 'same-rev-concurrent', async t => {
  const { sink, engine } = fixture(t);
  sink.seedDiagnosisReadback(frozen.request, frozen.rev, ['PF', 'DL']);
  const f: DiagnosisFixture = { ...frozen, proof: { report: 'CONFIRMED', direct: 'e-r-frozen', attributed: ['a'] } };
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  const a = offlineDiagnosis(f, sink, { archive: async () => { entered.resolve(); await release.promise; } });
  const b = offlineDiagnosis(f, sink), ea = engine(a), eb = engine(b), ra = await ea.start(a.name, 'first writer');
  try {
    await Promise.race([entered.promise, ra.done.then(() => assert.fail('first archive did not enter'))]);
    const rb = await eb.start(b.name, 'same revision');
    await nodeWhen(eb, rb, 'D12', 'queued');
    assert.deepEqual(sink.diagnosisCases(f.request), []);
    assert.equal(sink.activity().filter(r => r.target === 'diagnosis-case').length, 1);
    release.resolve();
    const [sa, sb] = await Promise.all([ra.done, rb.done]);
    const records = sink.diagnosisCases(f.request);
    const expected = { inserted: [true, false], promoted: [true, false], revisions: [2], latest: 2 };
    const actual = { inserted: [sa, sb].map(s => object(node(s, 'D12')!.output).added),
      promoted: [sa, sb].map(s => object(node(s, 'D12')!.output).knowledge), revisions: records.map(r => r.rev), latest: sink.diagnosisKnowledge(f.request)!.rev };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { records, events: [chronology(sa), chronology(sb)], activity: sink.activity() } };
  } finally { release.resolve(); await ra.done.catch(() => {}); }
}, round);

const observation = {
  D01: 'historical', D02: 'offline', D03: 'offline-envoy-v1/e-r-frozen', D04: 'offline-frontend-v1/f-r-frozen', D06: 'PF', D07: 'DL'
};
for (const variant of ['serial', 'parallel-D03-first', 'parallel-D04-first', 'graph-D03-first', 'graph-D04-first'] as const)
  matrix('DX01', variant, async t => {
    const network = t.mock.method(Socket.prototype, 'connect', () => assert.fail('Offline diagnosis attempted to open a socket'));
    const { root, sink, engine } = fixture(t), shared = new Map(['D01', 'D03', 'D04'].map(id => [id, Promise.withResolvers<void>()]));
    const calls: string[] = [], returned: string[] = [];
    const hold = (id: string) => async () => { calls.push(id); await shared.get(id)?.promise; returned.push(id); };
    const faux = async (context: { messages: unknown }) => {
      const id = (Object.keys(observation) as Array<keyof typeof observation>).find(key => JSON.stringify(context.messages).includes('read:' + key))!;
      assert.ok(id); await hold(id)(); return reply(observation[id]);
    };
    const account = scripted(faux, faux, faux, faux, faux, faux);
    const staged = (id: keyof typeof observation) => ({ id, agent, prompt: 'read:' + id, verify: (value: Json) => value === observation[id] });
    const serial = variant === 'serial', graph = variant.startsWith('graph');
    const old: Workflow = { name: 'legacy-dx', version: 1, async run(ctx) {
      if (serial) { await ctx.run(staged('D01')); await ctx.run(staged('D02')); }
      else await ctx.parallel([staged('D01'), staged('D02')]);
      const [envoy, front] = serial ? [await ctx.run(staged('D03')), await ctx.run(staged('D04'))] : await ctx.parallel([staged('D03'), staged('D04')]);
      const [pre, dec] = serial ? [await ctx.run(staged('D06')), await ctx.run(staged('D07'))] : await ctx.parallel([staged('D06'), staged('D07')]);
      const lines = [envoy.text, front.text, pre.text, dec.text];
      await ctx.conclude({ passed: [envoy, front, pre, dec].every(x => x.status === 'verified'), output: { lines } });
    } };
    const flow = graph ? offlineDiagnosis(frozen, sink, { history: hold('D01'), envoy: hold('D03'), frontend: hold('D04') }) : old;
    const w = graph ? engine(flow) : new Workflows({ ...account, directory: join(root, 'legacy'), workflows: [old] });
    const run = await w.start(flow.name, 'same frozen request');
    const first = variant.endsWith('D04-first') ? 'D04' : 'D03';
    const later = first === 'D03' ? 'D04' : 'D03';
    const reached = (id: string) => until(() => calls.includes(id), value => value, 'actual read entered: ' + id);
    try {
      await reached('D01');
      if (graph) {
        await Promise.all([reached('D03'), reached('D04')]);
        assert.equal(returned.includes('D01'), false);
        assert.equal(node(await w.status(run.id), 'D10')!.status, 'pending');
      } else {
        if (!serial) await reached('D02');
        assert.equal(calls.some(id => id === 'D03' || id === 'D04'), false);
        shared.get('D01')!.resolve();
      }
      await reached(first);
      if (!serial) await reached(later);
      else assert.equal(calls.includes(later), false);
      shared.get(first)!.resolve();
      await until(() => returned.includes(first), value => value, 'first source returned');
      if (serial) await reached(later);
      assert.equal(returned.includes(later), false);
      shared.get(later)!.resolve();
      if (graph) { assert.equal(node(await w.status(run.id), 'D10')!.status, 'pending'); shared.get('D01')!.resolve(); }
      const done = await run.done, result = object(done.conclusion!.output);
      const expected = { lines: ['offline-envoy-v1/e-r-frozen', 'offline-frontend-v1/f-r-frozen', 'PF', 'DL'], passed: true,
        order: [first, later], realCluster: 0 };
      const lines = graph ? [result.gateway, result.frontend].map(v => `${object(v).source}/${object(v).row}`)
        .concat((result.rows as Array<{ ids: string[] }>).flatMap(row => row.ids)) : result.lines;
      const actual = { lines, passed: done.conclusion!.passed, order: returned.filter(id => ['D03', 'D04'].includes(id)), realCluster: network.mock.callCount() };
      assert.deepEqual(actual, expected);
      assert.equal(account.faux.state.callCount, graph ? 0 : 6);
      return { expected, actual, trace: { entered: calls, returned, workerReads: sink.activity(), facts: chronology(done),
        oldGroups: done.groups } };
    } finally { shared.forEach(g => g.resolve()); await run.done.catch(() => {}); }
  });

matrix('DX04', 'late-old-review', async t => {
  const { sink, engine } = fixture(t);
  const proof = { report: 'CONFIRMED' as const, direct: 'e-r-frozen', attributed: ['a'] };
  for (const rev of [2, 3]) sink.seedDiagnosisReadback(frozen.request, rev, ['PF', 'DL']);
  const inReview = Promise.withResolvers<void>(), sendOld = Promise.withResolvers<void>();
  const old = offlineDiagnosis({ ...frozen, proof }, sink, { review: async () => { inReview.resolve(); await sendOld.promise; } });
  const first = await engine(old).start(old.name, 'original review');
  try {
    await inReview.promise;
    const updated = offlineDiagnosis({ ...frozen, reviewedRev: 3, rev: 3, proof }, sink);
    const second = await engine(updated).start(updated.name, 'concurrent new revision');
    const current = await second.done;
    assert.equal(current.status, 'completed');
    assert.equal(sink.diagnosisKnowledge(frozen.request)!.rev, 3);
    sendOld.resolve(); const stale = await first.done, archive = object(node(stale, 'D12')!.output);
    const expected = { current: 3, cases: [3], stale: true, oldPromotion: false, oldStatus: 'blocked' };
    const actual = { current: sink.diagnosisKnowledge(frozen.request)!.rev, cases: sink.diagnosisCases(frozen.request).map(row => row.rev),
      stale: archive.stale, oldPromotion: archive.knowledge, oldStatus: stale.status };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { old: chronology(stale), next: chronology(current), external: sink.activity() } };
  } finally { sendOld.resolve(); await first.done.catch(() => {}); }
});

matrix('DX04', 'one-timeout-other-success', async t => {
  const { sink, engine } = fixture(t);
  let stop = 0;
  const f = offlineDiagnosis({ ...frozen, workerDeadlineMs: 50 }, sink, {
    prefill: async ({ signal }) => new Promise<void>(resolve => signal.addEventListener('abort', () => { stop++; resolve(); }, { once: true }))
  });
  const done = await (await engine(f).start(f.name, 'independent bounded source reads')).done;
  const report = object(done.conclusion!.output), records = report.rows as Array<{ ids: string[]; gap?: string }>;
  const expected = { verdict: 'INCONCLUSIVE', gaps: ['prefill-timeout'], preserved: ['DL'], abortedReads: 1, calls: [1, 1], durableKnowledge: false };
  const events = sink.activity();
  const actual = { verdict: report.verdict, gaps: records.flatMap(row => row.gap ? [row.gap] : []), preserved: records.flatMap(row => row.ids),
    abortedReads: stop, calls: ['prefill-read', 'decode-read'].map(target => events.filter(e => e.target === target && e.phase === 'execute').length),
    durableKnowledge: !!sink.diagnosisKnowledge(frozen.request) };
  assert.deepEqual(actual, expected);
  assert.equal(events.filter(e => e.phase === 'read-timeout').length, 1);
  assert.equal(node(done, 'D07')!.status, 'verified');
  return { expected, actual, trace: { events, graph: chronology(done) } };
});

for (const variant of ['targeted-new-rev', 'twice-no-new-facts'] as const) matrix('DX04', variant, async t => {
  const { sink, engine } = fixture(t);
  const newFact = variant === 'targeted-new-rev';
  sink.seedDiagnosisReadback(frozen.request, 2, ['PF']);
  sink.seedDiagnosisReadback(frozen.request, 3, ['PF', 'NEW-DL']);
  sink.seedDiagnosisProbe(frozen.request, 'decode', 'a', 1, newFact ? ['NEW-DL'] : []);
  sink.seedDiagnosisProbe(frozen.request, 'decode', 'a', 2, []);
  const f = offlineDiagnosis({ ...frozen, decode: [], proof: { report: 'CONFIRMED', direct: 'e-r-frozen', attributed: ['a'] },
    followup: { side: 'decode', attempt: 'a' } }, sink);
  const w = engine(f), run = await w.start(f.name, 'recheck only the absent decode fact');
  const done = await run.done, after = await (await w.resume(run.id)).done;
  assert.deepEqual(after, done);
  const activity = sink.activity(), lookup = (name: string) => activity.filter(e => e.phase === 'execute' && e.target === name).length;
  const first = done.graphs![0], last = done.graphs!.at(-1)!;
  const original = object(first.nodes.find(n => n.id === 'D11')!.output);
  assert.deepEqual((original.rows as Array<{ ids: string[] }>).flatMap(row => row.ids), ['PF']);
  assert.equal(original.qualified, false);
  const expected = { revisions: newFact ? [2, 3] : [2], probes: newFact ? 1 : 2, fixedReads: [1, 1, 1, 1, 1],
    reviews: newFact ? 2 : 1, knowledge: newFact ? 3 : 0, lines: newFact ? ['PF', 'NEW-DL'] : ['PF'], exhausted: !newFact };
  const report = object(done.conclusion!.output);
  const actual = { revisions: sink.diagnosisCases(frozen.request).map(row => row.rev), probes: lookup('diagnosis-probe'),
    fixedReads: ['history', 'envoy', 'frontend', 'prefill-read', 'decode-read'].map(lookup), reviews: lookup('diagnosis-review'),
    knowledge: sink.diagnosisKnowledge(frozen.request)?.rev ?? 0, lines: (report.rows as Array<{ ids: string[] }>).flatMap(row => row.ids), exhausted: report.exhausted };
  assert.deepEqual(actual, expected);
  if (newFact) {
    const independent = last.nodes.find(n => n.id === 'D11')!;
    assert.equal(object(independent.output).rev, 3); assert.equal(object(independent.output).readBack, 2);
    assert.notEqual(independent.action!.key, first.nodes.find(n => n.id === 'D11')!.action!.key);
  } else assert.deepEqual(done.graphs!.slice(1).map(g => g.nodes.find(n => n.id === 'D11')?.status), ['not_selected', 'not_selected']);
  return { expected, actual, trace: { initial: original, final: report, events: chronology(done), external: activity } };
});
