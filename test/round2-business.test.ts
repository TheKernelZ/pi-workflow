import assert from 'node:assert/strict';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';
import { offlineDiagnosis, type DiagnosisFixture } from '../examples/offline/diagnosis.ts';
import { offlineDeliveryRework, type DeliveryFixture } from '../examples/offline/delivery.ts';
import { digest, inspectEvidence } from '../examples/offline/evidence.ts';
import { offlinePerformance, type Pair } from '../examples/offline/performance.ts';
import { object } from '../examples/offline/support.ts';
import { node } from './matrix-support.ts';
import { approve, businessFixture, pair } from './round2-business-support.ts';
import { temp } from './support.ts';

for (const row of ['DB', 'absent', 'DA', 'PB', 'foreign-probe', 'no-readback'] as const) {
  test(`N03 scoped diagnosis follow-up: ${row}`, { timeout: 12000 }, async t => {
    const { sink, engine, calls } = businessFixture(t), request = 'fixture';
    const f: DiagnosisFixture = { request, rev: 2, reviewedRev: 2, independent: true, envoy: 'hit', expert: false, readSources: true,
      attempts: [{ key: 'a', prefill: 'pa', decode: 'da', cluster: 'x' }, { key: 'b', prefill: 'pb', decode: 'db', cluster: 'y' }],
      prefill: [{ attempt: 'a', worker: 'pa', id: 'PA', cluster: 'x' }, { attempt: 'b', worker: 'pb', id: 'PB', cluster: 'y' }],
      decode: [{ attempt: 'a', worker: 'da', id: 'DA', cluster: 'x' }], followup: { side: 'decode', attempt: 'b' },
      proof: { report: 'CONFIRMED', direct: 'e-' + request, attributed: ['a', 'b'] } };
    sink.seedDiagnosisReadback(request, 2, ['PA', 'PB', 'DA']);
    sink.seedDiagnosisReadback(request, 3, ['PA', 'PB', 'DA', ...(['DB', 'foreign-probe'].includes(row) ? ['DB'] : [])]);
    const id = row === 'DA' || row === 'PB' ? row : 'DB';
    sink.seedDiagnosisProbe(request, 'decode', 'b', 1, row === 'absent' ? [] : [id, id]);
    if (row === 'foreign-probe') sink.seedDiagnosisProbe(request, 'prefill', 'a', 2, ['DB']);
    const flow = offlineDiagnosis(f, sink), done = await (await engine(flow).start(flow.name, 'one target, fresh review')).done;
    const report = object(done.conclusion!.output), good = row === 'DB', absent = row === 'absent';
    assert.equal(sink.diagnosisKnowledge(request)?.rev, good ? 3 : undefined);
    assert.equal(report.qualified, good);
    assert.equal(report.readBack, good ? 4 : 3);
    assert.equal(report.rev, absent ? 2 : 3);
    assert.equal(report.verdict, absent ? 'INCONCLUSIVE' : ['DA', 'PB', 'foreign-probe'].includes(row) ? 'AMBIGUOUS' : 'CONFIRMED');
    const b = (report.rows as { attempt: string; ids: string[] }[]).at(-1)!;
    assert.deepEqual(b.ids, good || row === 'no-readback' ? ['DB'] : []);
    assert.equal(calls('diagnosis-review'), absent ? 1 : 2);
    assert.equal(calls('diagnosis-probe'), absent ? 2 : 1);
  });
}

for (const variant of ['off', 'on', 'outside-drift'] as const) {
  test(`N06 rework preparation CAS: ${variant}`, { timeout: 12000 }, async t => {
    const { sink, engine, calls } = businessFixture(t);
    for (const [ref, value] of [['parent', 'old'], ['remote', 'old'], ['prepared', 'old'], ['staged', 'second']]) sink.seed(ref, value);
    const cases: DeliveryFixture[] = ['first', 'second'].map((tree, index) => {
      const diff = ['diff ' + tree, '+content']; sink.seedDiff(tree, diff);
      return { parent: 'old', tree, host: 'cpu', checkout: 'same-worktree', diff, reads: [1, 0], plan: ['typecheck', 'test'],
        cpu: index ? 'pass' : 'code_failure', functionalTree: tree, approve: true,
        ...(variant === 'off' ? {} : { prepare: { trigger: 'known', resource: 'independent', official: 'unnecessary' } }) };
    });
    let cpu = 0;
    const flow = offlineDeliveryRework(cases, sink, { cpu: async () => {
      if (++cpu === 1 && variant === 'outside-drift') assert.equal(sink.update('prepared', 'first', 'external'), true);
    } });
    const owner = engine(flow);
    let done = await (await owner.start(flow.name, 'first failure, second tree')).done;
    assert.equal(done.graphs!.length, 2);
    const drift = variant === 'outside-drift';
    assert.equal(node(done, 'F08')!.status, drift ? 'blocked' : 'verified');
    assert.equal(calls('cpu-checkout'), drift ? 1 : 2);
    assert.equal(sink.ref('prepared'), drift ? 'external' : variant === 'on' ? 'second' : 'old');
    if (variant !== 'off') assert.equal(object(node(done, 'F08')!.action!.input).expectedPrepared, 'first');
    assert.equal(sink.ref('remote'), 'old');
    if (!drift) {
      assert.equal(object(node(done, 'F11')!.output).cpuReceipt, object(node(done, 'F10')!.output).receipt);
      for (const id of ['F13', 'F14', 'F15']) done = await approve(owner, done, id);
    }
    assert.equal(done.status, drift ? 'blocked' : 'completed');
    assert.equal(sink.ref('remote'), drift ? 'old' : 'second');
    assert.deepEqual(['commit', 'push', 'image'].map(calls), Array(3).fill(drift ? 0 : 1));
  });
}

const audit = { scriptA: 's', scriptB: 's', protocolA: 'p', protocolB: 'p', rawCandidate: 'next', rawValid: true };
const guarded: [string, Partial<Pair>, typeof audit | undefined, string][] = [
  ['incorrect', { correct: false }, undefined, 'correctness'], ['errors', { errors: 0.02 }, undefined, 'error-rate'],
  ['drift-and-incorrect', { loadB: 'other', correct: false }, audit, 'correctness'],
  ['drift-and-bad-receipt', { loadB: 'other' }, { ...audit, rawValid: false }, 'raw-receipt'],
  ['not-restored', { restored: false, loadB: 'other' }, audit, 'restoration'],
  ['pure-incomparability', { loadB: 'other' }, undefined, 'incomparable']
];
for (const [name, patch, firstAudit, reason] of guarded) {
  test(`N04 repeat requires comparability-only failure: ${name}`, { timeout: 12000 }, async t => {
    const { sink, engine, calls } = businessFixture(t);
    sink.seed('best', 'parent');
    const flow = offlinePerformance({ candidate: 'next', parent: 'parent', approve: true, kernelReady: false, upstream: true,
      finalReview: 'approve', pair: { ...pair, ...patch }, retestPair: pair, ...(firstAudit ? { audit: firstAudit, retestAudit: audit } : {}) }, sink);
    const owner = engine(flow), initial = await (await owner.start(flow.name, 'first result must constrain its repeat')).done;
    let done = await approve(owner, initial, 'P09');
    const receipt = object(node(done, 'P09')!.action!.receipt!.output), repeats = name === 'pure-incomparability' ? 1 : 0;
    assert.equal(object(receipt.first).verdict, reason);
    assert.equal(receipt.retests, repeats);
    assert.equal(sink.activity().filter(row => /^(A|B)-retest$/.test(row.phase)).length, repeats * 2);
    assert.equal(node(done, 'P11')?.status, repeats ? 'verified' : 'blocked');
    assert.equal(calls('experiment'), 0);
    if (repeats) done = await approve(owner, done, 'P12');
    assert.equal(sink.ref('best'), repeats ? 'next' : 'parent');
    assert.equal(calls('experiment'), repeats);
  });
}

for (const name of ['good', 'bad-baseline', 'bad-samples'] as const) {
  test(`N07 numerical target still requires accepted baseline: ${name}`, { timeout: 12000 }, async t => {
    const { sink, engine, calls } = businessFixture(t); sink.seed('best', 'parent');
    const flow = offlinePerformance({ candidate: 'next', parent: 'parent', approve: true, kernelReady: false, upstream: true, goal: 100,
      finalReview: 'approve', baselinePassed: name !== 'bad-baseline', pair: { ...pair, samplesA: name === 'bad-samples' ? 1 : 1000 } }, sink);
    const done = await (await engine(flow).start(flow.name, 'target without an experiment')).done;
    assert.equal(object(done.conclusion!.output).targetMet, name === 'good');
    assert.equal(done.status, name === 'good' ? 'completed' : 'blocked');
    assert.equal(node(done, 'P09'), undefined);
    assert.deepEqual([calls('physical-slot'), calls('experiment'), sink.ref('best')], [0, 0, 'parent']);
  });
}

for (const malformed of [[digest('same')], { receipt: digest('same') }, null]) {
  test(`N12 rejects a non-string receipt digest: ${malformed === null ? 'null' : Array.isArray(malformed) ? 'array' : 'record'}`, t => {
    const root = temp(t), tree = '1'.repeat(40), expected = ['R1', 'R2'], command = ['node', '--test'];
    const receipts = expected.map((id, i) => {
      const content = JSON.stringify({ id, tree, receipt: i ? malformed : digest('same'), count: 1, result: 'passed', expected: 'record', actual: 'record' });
      writeFileSync(join(root, id + '.json'), content); return { id, digest: digest(content) };
    });
    writeFileSync(join(root, 'manifest.json'), JSON.stringify({ tree, contract: 'offline', command, finished: 2, result: 'passed', receipts }));
    assert.throws(() => inspectEvidence(root, { tree, expected, command, contract: 'offline', now: 3, maxAge: 40 }), /unverified-receipt/);
  });
}
