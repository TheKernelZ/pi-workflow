import type { Action, EvidenceSource, GraphAgentNode, GraphCoordination, GraphNode, Json, Task, Workflow } from '../../src/index.ts';
import { Coordinator } from '../../src/coordination.ts';
import { signature } from '../../src/data.ts';
import { pairVerdict, type Pair } from './performance.ts';
import { object, reduce, type OfflineTarget } from './support.ts';

export type Member = 'A' | 'B';
type Domain = 'DX' | 'FX' | 'PX';
type Sched = 'serial' | 'group' | 'graph';

/** Small local/read-only comparison cohorts with independent evidence and a controlled write, not production integrations. */
export function comparisonSubject(domain: Domain, sink: OfflineTarget, both: boolean) {
  const request = 'comparison-request', rev = 7, candidate = 'candidate', parent = 'parent';
  const diff = ['@@ frozen checkout @@', '+ reviewed fixture line'];
  const pair: Pair = { a: 100, b: 95, samplesA: 1000, samplesB: 1000, direction: 'lower',
    loadA: 'locked-workload', loadB: 'locked-workload', fingerprintA: 'offline-slot', fingerprintB: 'offline-slot',
    correct: true, restored: true, errors: 0, noise: 1, minimum: 2 };
  const environment = { candidate, checkout: 'isolated-checkout', protocol: 'node-test', tested: true };
  sink.seed('route', both ? 'both' : 'only-A');
  if (domain === 'DX') {
    sink.seed('revision', String(rev));
    sink.seed('prefill', 'line-P'); sink.seed('decode', 'line-D');
    sink.seedDiagnosisReadback(request, rev, ['line-P', 'line-D']);
  } else if (domain === 'FX') {
    sink.seed('ref', parent); sink.seedDiff(candidate, diff); sink.seed('cpu-evidence', JSON.stringify(environment));
  } else {
    sink.seed('best', parent); sink.seed('measurement-contract', JSON.stringify(pair));
    sink.seed('A', String(pair.a)); sink.seed('B', String(pair.b));
  }
  const route = () => String(sink.ref('route'));
  const read = (id: Member) => {
    // A/B are separate read-only stored snapshots, not two physical experiments running concurrently.
    if (domain === 'DX') return id === 'A' ? `prefill:${sink.ref('prefill')}` : `decode:${sink.ref('decode')}`;
    if (domain === 'FX') {
      if (id === 'B') return signature(JSON.parse(String(sink.ref('cpu-evidence')))) === signature(environment) ? 'cpu:checkout-ok' : 'cpu:invalid';
      const received = Array.from({ length: diff.length + 1 }, (_unused, page) => sink.readDiff(candidate, page));
      return received.at(-1) === undefined && signature(received.slice(0, -1)) === signature(diff) ? 'page:reviewed' : 'page:incomplete';
    }
    return `${id}:${sink.ref(id)}`;
  };
  const accepts = (id: Member, fact: unknown) => {
    if (typeof fact !== 'string') return false;
    if (domain === 'DX') return fact === (id === 'A' ? 'prefill:' + sink.ref('prefill') : 'decode:' + sink.ref('decode'));
    if (domain === 'FX') return fact === (id === 'A' ? 'page:reviewed' : 'cpu:checkout-ok');
    return fact === `${id}:${sink.ref(id)}`;
  };
  const evaluate = (a: Json | undefined, b: Json | undefined) => {
    const lines = [a, b].filter((v): v is string => typeof v === 'string');
    const paired = accepts('A', a) && accepts('B', b);
    let mayWrite = false;
    if (domain === 'DX') {
      mayWrite = paired && Number(sink.ref('revision')) === rev && sink.readDiagnosisProof(request, rev, lines.map(v => v.split(':')[1])) === 2;
    } else if (domain === 'FX') {
      mayWrite = paired && signature(JSON.parse(String(sink.ref('cpu-evidence')))) === signature(environment);
    } else if (paired) {
      const contract = JSON.parse(String(sink.ref('measurement-contract'))) as Pair;
      mayWrite = pairVerdict({ ...contract, a: Number(lines[0].slice(2)), b: Number(lines[1].slice(2)) }) === 'pass';
    }
    const decision = domain === 'DX' ? mayWrite ? 'CONFIRMED' : 'INCONCLUSIVE' : domain === 'FX' ? mayWrite ? 'READY' : 'HOLD' :
      mayWrite ? 'PROMOTE' : 'NO_COMPARISON';
    return { target: domain === 'DX' ? `${request}/${rev}` : candidate, decision, lines, mayWrite };
  };
  const external = () => domain === 'DX' ? (sink.diagnosisKnowledge(request) ? `knowledge:${sink.diagnosisKnowledge(request)!.rev}` : 'no-knowledge') :
    domain === 'FX' ? `ref:${sink.ref('ref')}` : `best:${sink.ref('best')}`;
  const apply = (value: Json) => {
    const data = object(value), lines = Array.isArray(data.lines) ? data.lines : [];
    const bound = evaluate(lines[0], lines[1]);
    if (!bound.mayWrite || signature(bound) !== signature(data)) throw new Error('Unverified offline business evidence');
    const proof = signature(bound);
    const applied = domain === 'DX' ? sink.archiveDiagnosis(request, rev, proof, true).knowledge :
      sink.update(domain === 'FX' ? 'ref' : 'best', parent, candidate);
    if (!applied) throw new Error('Stale offline business write');
    if (domain === 'DX' && (sink.diagnosisKnowledge(request)?.proof !== proof || sink.diagnosisCases(request)[0]?.rev !== rev)) {
      throw new Error('Independent offline archive readback disagrees');
    }
    return { applied, proof, destination: external() };
  };
  return { domain, route, read, accepts, evaluate, external, sink, apply };
}

/** Only the two reads can overlap. Both execution formats require evidence and their real approval path. */
export function comparisonWorkflow(s: ReturnType<typeof comparisonSubject>, coordination: GraphCoordination, mode: Sched, reverse: boolean, retry: boolean) {
  const writes: { key: string; destination: string; proof: string }[] = [];
  const apply = (value: Json, key: string) => {
    const outcome = s.apply(value);
    writes.push({ key, destination: outcome.destination, proof: outcome.proof });
    return outcome;
  };
  const claims = [{ key: 'business-effect', mode: 'write' as const }];
  const action: Action = mode === 'graph' ? s.sink.action('business-effect', (value, ctx) => apply(value, ctx.key), { approval: true }) : {
    version: 1, requiresApproval: true,
    async execute({ key, runId, input, signal }) {
      const ledger = new Coordinator(coordination), grant = ledger.acquire(key, runId, claims);
      if (grant.status !== 'granted' || grant.authorization === null) throw new Error('Offline comparison write was not granted');
      signal.throwIfAborted();
      const applied = apply(input, key);
      ledger.finish(key, runId, claims, grant.authorization, true);
      return applied;
    },
    async reconcile() { return { status: 'unknown' }; }
  };
  const agent = { name: 'offline-reader', instructions: 'Read only the identified local fixture. No tools or effects.' };
  const root: Task = { id: 'route', agent, prompt: 'GT01-business-route', allow: [], verify: v => v === 'both' || v === 'only-A',
    ...(retry ? { recovery: { analysis: agent, coordinator: agent, maxRetries: 1 } } : {}) };
  const branch = (id: Member): Task => ({ id, agent, allow: [], prompt: `GT01-business-read-${id}`, needs: ['route'], verify: v => s.accepts(id, v) });
  const message = `Approve exact offline ${s.domain} effect`;
  const workflow: Workflow = { name: `gt01-biz-${s.domain}`, version: 1, ...(mode === 'graph' ? { graphFormat: 1 as const } : {}),
    uses: { actions: ['private:apply'] }, resources: { actions: { apply: action } }, async run(ctx) {
      let evaluated: Json;
      const evidence: { id: string; source: EvidenceSource; data: Json }[] = [];
      if (mode === 'graph') {
        const reads: GraphAgentNode[] = (['A', 'B'] as const).map(id => ({ id, agent, kind: 'agent', allow: [], prompt: branch(id).prompt,
          needs: ['route'], ...(id === 'B' ? { when: { node: 'route', equals: 'both' } } : {}), verify: v => s.accepts(id, v) }));
        const nodes: GraphNode[] = [{ id: 'route', agent, kind: 'agent', allow: [], prompt: root.prompt, recovery: root.recovery,
          verify: v => typeof v === 'string' && root.verify(v) }, ...reads,
        { ...reduce('decision', ['A'], ({ results }) => s.evaluate(results.A, results.B)), view: { results: { A: true, B: true } },
          selectedNeeds: { nodes: ['B'], allowEmpty: true } },
        { id: 'write', kind: 'action', needs: ['decision'], action: 'private:apply', approval: message,
          when: { node: 'decision', field: 'mayWrite', equals: true }, view: { results: { decision: true } }, input: ({ results }) => results.decision,
          verify: v => object(v).applied === true }];
        const g = await ctx.graph({ id: 'business', version: 1, generation: 1, input: { domain: s.domain, retry }, nodes });
        if (!g.passed) throw new Error('Offline business comparison failed verification');
        evaluated = g.nodes.find(n => n.id === 'decision')!.output!;
        for (const n of g.nodes.filter(n => n.status === 'verified' && ['A', 'B', 'write'].includes(n.id))) {
          evidence.push({ id: n.id, data: n.output!, source: { kind: 'graph', position: g.position, generation: g.generation,
            node: n.key, digest: n.evidence!.digest } });
        }
      } else {
        const choice = await ctx.run(root);
        if (choice.status !== 'verified') throw new Error('Could not route offline cohort');
        const cohort: Member[] = choice.text === 'only-A' ? ['A'] : mode === 'serial' && reverse ? ['B', 'A'] : ['A', 'B'];
        const accepted = [];
        if (mode === 'group') accepted.push(...await ctx.parallel(cohort.map(branch)));
        else for (const id of cohort) accepted.push(await ctx.run(branch(id)));
        if (!accepted.every(row => row.status === 'verified')) throw new Error('Unverified read in offline comparison');
        evaluated = s.evaluate(accepted.find(row => row.id === 'A')?.text, accepted.find(row => row.id === 'B')?.text);
        for (const r of accepted) evidence.push({ id: r.id, data: r.text, source: { kind: 'step', id: r.id } });
        if (object(evaluated).mayWrite) {
          const receipt = await ctx.action({ id: 'write', action: 'private:apply', input: evaluated, approval: { message } });
          evidence.push({ id: 'write', data: receipt.output, source: { kind: 'action', id: 'write' } });
        }
      }
      evidence.sort((a, b) => a.id.localeCompare(b.id));
      for (const item of evidence) await ctx.evidence(item.id, { data: item.data, source: item.source });
      await ctx.conclude({ passed: true, output: evaluated, evidence: evidence.map(item => item.id) });
    } };
  return { workflow, writes };
}
