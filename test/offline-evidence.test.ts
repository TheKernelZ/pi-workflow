import assert from 'node:assert/strict';
import { mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { Workflows, type Workflow } from '../src/index.ts';
import { digest, inspectEvidence, type EvidenceContract, type EvidenceManifest, type EvidenceReceipt } from '../examples/offline/evidence.ts';
import { reduce } from '../examples/offline/support.ts';
import { chronology, matrix, node } from './matrix-support.ts';
import { scripted, temp } from './support.ts';

for (const variant of ['complete-positive', 'deleted-receipt', 'changed-digest', 'duplicate-as-round', 'expired-evidence', 'failed',
  'skipped', 'timeout', 'marker-leak', 'mixed-tree', 'zero-selection'] as const) matrix('GT04', variant, async t => {
    const root = temp(t), pack = join(root, 'public-pack'); mkdirSync(pack);
    const tree = process.env.WORKFLOW_MATRIX_TREE ?? '1'.repeat(40), calls = { source: 0, dependent: 0 };
    const before = 3_600_000, command = ['node', '--test', 'test/offline-evidence.test.ts'];
    const contract: EvidenceContract = { tree, contract: 'paired-read/1', expected: ['GT-SOURCE', 'GT-DEPENDENT'], command, now: before + 1, maxAge: 1000 };
    const f: Workflow = { name: 'pack-source', version: 1, graphFormat: 1, async run(ctx) {
      const result = await ctx.graph({ id: 'pack-source', version: 1, generation: 1, nodes: [
        reduce('source', [], () => { calls.source++; return 'frozen-input'; }, value => value === 'frozen-input'),
        reduce('dependent', ['source'], ({ results }) => { calls.dependent++; return String(results.source) + '!'; }, value => value === 'frozen-input!')
      ] });
      await ctx.conclude({ passed: result.passed, output: null });
    } };
    const w = new Workflows({ ...scripted(), directory: join(root, 'runs'), workflows: [f], now: () => before });
    const run = await w.start(f.name, 'original offline run'), state = await run.done;
    assert.equal(state.status, 'completed'); assert.deepEqual(calls, { source: 1, dependent: 1 });
    const records: EvidenceReceipt[] = (['source', 'dependent'] as const).map((key, i) => ({ id: contract.expected[i], tree,
      receipt: node(state, key)!.evidence!.digest, count: calls[key], result: 'passed', expected: i ? 'frozen-input!' : 'frozen-input',
      actual: String(node(state, key)!.output) }));
    const publish = (r: EvidenceReceipt) => {
      const body = JSON.stringify(r);
      writeFileSync(join(pack, r.id + '.json'), body);
      return { id: r.id, digest: digest(body) };
    };
    const manifest: EvidenceManifest = { tree, contract: contract.contract, command, finished: before, result: 'passed', receipts: records.map(publish) };
    const save = () => writeFileSync(join(pack, 'manifest.json'), JSON.stringify(manifest));
    save(); assert.equal(inspectEvidence(pack, contract).receipts, 2);
    const last = join(pack, records[1].id + '.json');
    if (variant === 'deleted-receipt') rmSync(last);
    if (variant === 'changed-digest') writeFileSync(last, readFileSync(last, 'utf8') + ' ');
    if (variant === 'duplicate-as-round') manifest.receipts[1] = publish({ ...records[1], receipt: records[0].receipt });
    if (variant === 'expired-evidence') manifest.finished -= 1002;
    if (variant === 'failed' || variant === 'skipped' || variant === 'timeout') manifest.result = variant;
    if (variant === 'marker-leak') manifest.receipts[1] = publish({ ...records[1], actual: 'GT_PRIVATE_OFFLINE' });
    if (variant === 'mixed-tree') manifest.receipts[1] = publish({ ...records[1], tree: tree === '0'.repeat(40) ? '1'.repeat(40) : '0'.repeat(40) });
    if (variant === 'zero-selection') manifest.receipts = [];
    save();
    let outcome = 'accepted', approved = false;
    try { approved = inspectEvidence(pack, contract).rolloutApproved; }
    catch (error) { outcome = (error as Error).message; }
    const expected = { outcome: variant === 'complete-positive' ? 'accepted' : variant, approved: false };
    const actual = { outcome, approved };
    assert.deepEqual(actual, expected);
    return { expected, actual, trace: { run: run.id, calls, receipts: records.map(row => row.receipt), events: chronology(state), contract: contract.contract } };
  });
