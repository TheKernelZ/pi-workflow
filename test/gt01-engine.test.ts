import assert from 'node:assert/strict';
import { Workflows, type EvidenceSource, type GraphNode, type Result, type Task, type Workflow } from '../src/index.ts';
import { chronology, matrix, until } from './matrix-support.ts';
import { agent, reply, scripted, temp } from './support.ts';

const oracle = {
  normal: { lines: ['X=all', 'A=a', 'B=b'], calls: 3, retries: 0, returned: ['A', 'B'] },
  conditional: { lines: ['X=subset', 'A=a'], calls: 2, retries: 0, returned: ['A'] },
  retry: { lines: ['X=all', 'A=a', 'B=b'], calls: 6, retries: 1, returned: ['A', 'B'] },
  reverse: { lines: ['X=all', 'A=a', 'B=b'], calls: 3, retries: 0, returned: ['B', 'A'] }
} as const;
type Member = 'A' | 'B';
for (const mode of ['serial', 'group', 'graph'] as const)
  for (const variant of ['normal', 'conditional', 'retry', 'reverse'] as const) matrix('GT01', `engine.${mode}.${variant}`, async t => {
    const input = variant === 'conditional' ? 'subset' : 'all';
    const recovery = { analysis: agent, coordinator: agent, maxRetries: 1 };
    const gates = { A: Promise.withResolvers<void>(), B: Promise.withResolvers<void>() };
    const started: Member[] = [], returned: Member[] = [];
    const branch = async (context: unknown) => {
      const match = /fixture-work-([AB])/.exec(JSON.stringify(context)); assert.ok(match);
      const id = match[1] as Member;
      started.push(id); await gates[id].promise; returned.push(id); return reply(id.toLowerCase());
    };
    const script = variant === 'retry' ? scripted(reply('invalid'), reply('read source again'), reply('{"action":"retry"}'), reply('all'), branch, branch)
      : scripted(reply(input), branch, branch);
    const first: Task = { id: 'X', agent, prompt: 'fixture-root', verify: v => v === 'all' || v === 'subset',
      ...(variant === 'retry' ? { recovery } : {}) };
    const spec = (id: Member): Task => ({ id, agent, prompt: `fixture-work-${id}`, verify: value => value === id.toLowerCase() });
    const flow: Workflow = { name: 'gt01-frozen-engine', version: 1, ...(mode === 'graph' ? { graphFormat: 1 as const } : {}), async run(ctx) {
      const lines: { id: string; output: string; source: EvidenceSource }[] = [];
      if (mode === 'graph') {
        const nodes: GraphNode[] = [{ id: first.id, agent, prompt: first.prompt, recovery: first.recovery,
          kind: 'agent', verify: v => typeof v === 'string' && first.verify(v) }, ...(['A', 'B'] as const).map(id => ({
          id, agent, prompt: spec(id).prompt, kind: 'agent' as const, needs: ['X'], verify: (v: unknown) => v === id.toLowerCase(),
          ...(id === 'B' ? { when: { node: 'X', equals: 'all' } } : {})
        }))];
        const g = await ctx.graph({ id: 'cohort', version: 1, generation: 1, nodes });
        assert.ok(g.passed);
        if (variant === 'conditional') assert.equal(g.nodes[2].status, 'not_selected');
        for (const n of g.nodes.filter(n => n.status === 'verified')) lines.push({ id: n.id, output: String(n.output), source: {
          kind: 'graph', generation: g.generation, position: g.position, node: n.key, digest: n.evidence!.digest
        } });
      } else {
        const a = await ctx.run(first); assert.equal(a.status, 'verified');
        const ids: Member[] = a.text === 'subset' ? ['A'] : mode === 'serial' && variant === 'reverse' ? ['B', 'A'] : ['A', 'B'];
        const found: Result[] = [a];
        if (mode === 'group') found.push(...await ctx.parallel(ids.map(spec)));
        else for (const id of ids) found.push(await ctx.run(spec(id)));
        assert.ok(found.every(v => v.status === 'verified'));
        for (const r of found) lines.push({ id: r.id, output: r.text, source: { kind: 'step', id: r.id } });
      }
      const order = ['X', 'A', 'B']; lines.sort((a, b) => order.indexOf(a.id) - order.indexOf(b.id));
      for (const line of lines) await ctx.evidence(line.id, { source: line.source, data: line.output });
      await ctx.conclude({ passed: true, evidence: lines.map(l => l.id), output: lines.map(l => `${l.id}=${l.output}`) });
    } };
    const w = new Workflows({ ...script, directory: temp(t), workflows: [flow] });
    const run = await w.start(flow.name, 'manually frozen read-only engine fixture');
    try {
      const wanted = oracle[variant];
      if (mode !== 'serial' && variant === 'reverse') await until(() => started.length, n => n === 2, 'both probes started before release');
      for (const id of wanted.returned) {
        await until(() => started, s => s.includes(id), `start ${id}`);
        gates[id as Member].resolve();
        await until(() => returned, s => s.includes(id), `complete ${id}`);
      }
      const result = await run.done, evidence = result.evidence!;
      assert.equal((await (await w.resume(run.id)).done).id, result.id);
      assert.deepEqual(evidence.map(r => `${r.id}=${r.data}`), [...wanted.lines]);
      for (const e of evidence) {
        if (e.source.kind === 'graph') {
          const n = result.graphs![0].nodes.find(n => n.id === e.id)!;
          assert.equal(e.source.node, n.key); assert.equal(e.source.digest, n.evidence!.digest);
        } else assert.deepEqual(e.source, { kind: 'step', id: e.id });
      }
      if (mode === 'graph') {
        const verified = (id: string) => result.graphEvents!.find(e => e.type === 'verified' && e.node === id)!.seq;
        assert.ok(verified('X') < verified('A'));
      }
      const rootTurns = result.turns.filter(turn => turn.graph?.node === 'X');
      if (mode === 'graph' && variant === 'retry') {
        assert.deepEqual(rootTurns.map(turn => turn.graph!.phase), ['work', 'analysis', 'decision', 'work']);
        assert.notEqual(rootTurns[0].conversation, rootTurns.at(-1)!.conversation);
      }
      const expected = { ...wanted, lines: [...wanted.lines], returned: [...wanted.returned], status: 'completed', waits: 0, actions: 0 };
      const actual = { lines: result.conclusion!.output, calls: script.faux.state.callCount,
        retries: mode === 'graph' ? rootTurns.filter(turn => turn.graph!.phase === 'work').length - 1 : result.decisions.filter(d => d.action === 'retry').length,
        returned, status: result.status, waits: result.waits?.length ?? 0, actions: result.actions?.length ?? 0 };
      assert.deepEqual(actual, expected);
      return { expected, actual, trace: { started, returned, evidence, source: mode, events: chronology(result), turns: result.turns.length } };
    } finally { gates.A.resolve(); gates.B.resolve(); await run.done.catch(() => {}); }
  });
