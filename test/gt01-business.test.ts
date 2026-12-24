import assert from 'node:assert/strict';
import { join } from 'node:path';
import { Workflows, initializeGraphCoordination, type State } from '../src/index.ts';
import { OfflineTarget, object } from '../examples/offline/support.ts';
import { comparisonWorkflow, comparisonSubject, type Member } from '../examples/offline/comparison.ts';
import { coordinatedRows } from './graph-process.ts';
import { chronology, matrix, node, until } from './matrix-support.ts';
import { reply, scripted, temp } from './support.ts';

const oracle = {
  DX: { lines: ['prefill:line-P', 'decode:line-D'], go: 'CONFIRMED', stop: 'INCONCLUSIVE', result: 'knowledge:7', baseline: 'no-knowledge', pages: [] },
  FX: { lines: ['page:reviewed', 'cpu:checkout-ok'], go: 'READY', stop: 'HOLD', result: 'ref:candidate', baseline: 'ref:parent', pages: [0, 1, 2] },
  PX: { lines: ['A:100', 'B:95'], go: 'PROMOTE', stop: 'NO_COMPARISON', result: 'best:candidate', baseline: 'best:parent', pages: [] }
} as const;
for (const domain of ['DX', 'FX', 'PX'] as const)
  for (const mode of ['serial', 'group', 'graph'] as const)
    for (const variant of ['normal', 'conditional', 'retry', 'reverse'] as const) matrix('GT01', `${domain}.${mode}.${variant}`, async t => {
      const root = temp(t), sink = new OfflineTarget(join(root, 'outside.sqlite')), wanted = oracle[domain];
      t.after(() => sink.close());
      const both = variant !== 'conditional', reversed = variant === 'reverse';
      const subject = comparisonSubject(domain, sink, both);
      const coordination = { directory: root, domain: 'gt01-offline', version: 1,
        resources: { 'business-effect': {} }, resolve: ({ key }: { key: string }) => key };
      initializeGraphCoordination(coordination);
      const controlled = comparisonWorkflow(subject, coordination, mode, reversed, variant === 'retry');
      const gates = { A: Promise.withResolvers<void>(), B: Promise.withResolvers<void>() };
      const entered: Member[] = [], returned: Member[] = [], probes: string[] = [];
      const authorizeRead = (ctx: unknown) => assert.deepEqual((ctx as { tools?: unknown[] }).tools ?? [], [], 'no model tool grant including the write Action');
      const discover = (ctx: unknown) => { authorizeRead(ctx); probes.push('route'); return reply(subject.route()); };
      const query = async (ctx: unknown) => {
        authorizeRead(ctx);
        const id = /GT01-business-read-([AB])/.exec(JSON.stringify(ctx))?.[1] as Member;
        assert.ok(id === 'A' || id === 'B');
        entered.push(id); await gates[id].promise;
        const fact = subject.read(id); probes.push(`${id}:${fact}`);
        returned.push(id); return reply(fact);
      };
      const faux = variant === 'retry' ? scripted((ctx: unknown) => { authorizeRead(ctx); probes.push('bad-root'); return reply('bad-route'); },
        (ctx: unknown) => { authorizeRead(ctx); probes.push('analysis'); return reply('revalidate cold snapshot'); },
        (ctx: unknown) => { authorizeRead(ctx); probes.push('decision'); return reply('{"action":"retry"}'); }, discover, query, query) : scripted(discover, query, query);
      const w = new Workflows({ ...faux, directory: join(root, 'runs'), coordination, workflows: [controlled.workflow] });
      const run = await w.start(controlled.workflow.name, 'frozen local business comparison');
      const order: Member[] = !both ? ['A'] : reversed ? ['B', 'A'] : ['A', 'B'];
      try {
        if (both && mode !== 'serial') await until(() => entered.length, n => n === 2, 'independent read tasks overlap before release');
        for (const id of order) {
          await until(() => entered.includes(id), Boolean, `real query entry ${id}`);
          gates[id].resolve(); await until(() => returned.includes(id), Boolean, `real query receipt ${id}`);
        }
        const gated = await run.done;
        const wait = (state: State) => mode === 'graph' ? node(state, 'write')?.wait : state.waits?.find(item => item.id === 'write');
        let done = gated;
        assert.equal(subject.external(), wanted.baseline); assert.equal(controlled.writes.length, 0);
        assert.deepEqual(coordinatedRows(root, run.id), []);
        if (both) {
          assert.equal(gated.status, 'waiting'); const approval = wait(gated)!;
          assert.equal(approval.kind, 'approval');
          await assert.rejects(() => w.respond(gated.id, 'incorrect-challenge', { type: 'approve' }), /key|wait/i);
          await w.respond(gated.id, approval.key, { type: 'approve' });
          assert.equal(controlled.writes.length, 0); assert.equal(subject.external(), wanted.baseline);
          done = await (await w.resume(run.id)).done;
          assert.deepEqual(wait(done)?.response, { type: 'approve' });
        } else if (mode === 'graph') {
          assert.equal(node(done, 'B')?.status, 'not_selected'); assert.equal(node(done, 'write')?.status, 'not_selected');
        }
        const output = object(done.conclusion!.output), evidence = done.evidence!;
        for (const item of evidence) {
          if (mode === 'graph') {
            assert.equal(item.source.kind, 'graph');
            if (item.source.kind !== 'graph') throw new Error('wrong evidence scope');
            const verified = node(done, item.id)!;
            assert.equal(verified.status, 'verified'); assert.equal(item.source.node, verified.key);
            assert.equal(item.source.digest, verified.evidence!.digest);
            assert.equal(item.source.position, done.graphs![0].position); assert.equal(item.source.generation, 1);
          } else assert.deepEqual(item.source, { kind: item.id === 'write' ? 'action' : 'step', id: item.id });
          if (item.id === 'A' || item.id === 'B') assert.equal(item.data, wanted.lines[item.id === 'A' ? 0 : 1]);
        }
        const calls = faux.faux.state.callCount;
        const replay = await (await w.resume(run.id)).done; assert.deepEqual(replay, done);
        assert.equal(faux.faux.state.callCount, calls);
        const ledger = coordinatedRows(root, run.id);
        if (both) {
          const key = mode === 'graph' ? node(done, 'write')!.action!.receipt!.key : done.actions![0].key;
          assert.deepEqual(ledger.map(e => [e.key, e.status]), [[key, 'released']]);
          assert.equal(controlled.writes[0].key, key);
        }
        const graphRoot = done.turns.filter(turn => turn.graph?.node === 'route');
        const retries = mode === 'graph' ? graphRoot.filter(turn => turn.graph!.phase === 'work').length - 1 : done.decisions.filter(d => d.action === 'retry').length;
        if (variant === 'retry') assert.deepEqual(probes.slice(0, 4), ['bad-root', 'analysis', 'decision', 'route']);
        const expected = { decision: both ? wanted.go : wanted.stop, lines: both ? [...wanted.lines] : [wanted.lines[0]], status: 'completed',
          failure: !both ? 'missing-B' : variant === 'retry' ? 'recovered-invalid-preflight' : 'none', returned: order,
          calls: variant === 'retry' ? 6 : both ? 3 : 2, retries: variant === 'retry' ? 1 : 0, writes: both ? 1 : 0,
          approval: both, destination: both ? wanted.result : wanted.baseline, ids: both ? ['A', 'B', 'write'] : ['A'], pages: [...wanted.pages] };
        const actual = { decision: output.decision, lines: output.lines, status: done.status,
          failure: !entered.includes('B') ? 'missing-B' : retries && probes.includes('bad-root') ? 'recovered-invalid-preflight' : 'none', returned,
          calls, retries, writes: controlled.writes.length, approval: wait(done)?.kind === 'approval', destination: subject.external(),
          ids: [...done.conclusion!.evidence!], pages: sink.diffReads('candidate') };
        assert.deepEqual(actual, expected);
        return { expected, actual, trace: { probes, entered, evidence, approval: wait(done)?.key ?? '', decisions: done.decisions,
          writes: controlled.writes, effects: sink.activity(), allocations: ledger, events: chronology(done), legacyGap: mode === 'graph' ? '' :
            'legacy serializes business write and chooses a cohort after route; no native graph selection or node events' } };
      } finally { gates.A.resolve(); gates.B.resolve(); await run.done.catch(() => {}); }
    });
