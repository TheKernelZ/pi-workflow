import type { Action, GraphActionContext, GraphNode, Json, Workflow } from '../../src/index.ts';
import { signature } from '../../src/data.ts';
import { setTimeout as sleep } from 'node:timers/promises';
import { object, reduce, type OfflineTarget } from './support.ts';

type Line = { attempt: string; worker: string; id: string; cluster?: string };
const sides = ['prefill', 'decode'] as const;
type Side = typeof sides[number];
type Slot = { attempt: string; side: Side; worker: string; cluster: string; ids: string[]; ambiguous: boolean; gap?: string };
export type DiagnosisFixture = {
  rev: number; independent: boolean; request: string; envoy: 'hit' | 'rejected' | 'unobserved';
  attempts: { key: string; prefill?: string; decode?: string; cluster?: string }[];
  prefill: Line[]; decode: Line[]; reviewedRev: number; expert: boolean;
  frontend?: boolean; aggregate?: boolean; readSources?: boolean; workerDeadlineMs?: number;
  followup?: { side: Side; attempt: string };
  proof?: { report: 'CONFIRMED' | 'LIKELY' | 'INCONCLUSIVE'; direct: string; attributed: string[] };
};

const scope = ({ attempt, side, worker, cluster }: Pick<Slot, 'attempt' | 'side' | 'worker' | 'cluster'>) =>
  JSON.stringify([attempt, side, worker, cluster]);

function origin(f: DiagnosisFixture, side: Side, key: string) {
  const forward = f.attempts.find(a => a.key === key);
  return { attempt: key, side, worker: forward?.[side] ?? '', cluster: forward?.cluster ?? 'local' };
}

function lineOwners(f: DiagnosisFixture, id: string) {
  return new Set(sides.flatMap(side => f[side].filter(line => line.id === id).map(line =>
    scope({ ...line, side, cluster: line.cluster ?? 'local' }))));
}

export function correlateDiagnosis(f: DiagnosisFixture, side: Side, key: string, timedOut = false): Slot {
  const source = origin(f, side, key);
  if (timedOut) return { ...source, ids: [], ambiguous: false, gap: `${side}-timeout` };
  const matching = f[side].filter(line => line.worker === source.worker);
  const belongs = (line: Line) => line.attempt === key && (line.cluster ?? 'local') === source.cluster;
  const ids = [...new Set(matching.filter(belongs).map(line => line.id))].sort();
  return { ...source, ids, ambiguous: matching.some(line => !belongs(line)) || ids.some(id => lineOwners(f, id).size !== 1) };
}

const rowsFor = (slots: Slot[]) => slots.map(({ attempt, ids, ambiguous, gap }) =>
  ({ attempt, ids, ambiguous, ...(gap === undefined ? {} : { gap }) }));

function completeSlots(f: DiagnosisFixture, slots: Slot[]) {
  const occupied = new Set(slots.map(scope));
  return f.attempts.length > 0 && occupied.size === slots.length && slots.length === f.attempts.length * 2 &&
    f.attempts.every(a => sides.every(side => a[side] && occupied.has(scope(origin(f, side, a.key)))));
}

export function diagnosisReport(f: DiagnosisFixture, evidence: Record<string, Json>) {
  const slots = evidence.slots as Slot[];
  const verdict = slots.some(item => item.ambiguous) ? 'AMBIGUOUS' : object(evidence.gateway).status === 'rejected' ? 'REJECTED' :
    object(evidence.gateway).status === 'hit' && completeSlots(f, slots) && slots.every(item => item.ids.length) ? 'CONFIRMED' : 'INCONCLUSIVE';
  return { verdict, rev: f.rev, proof: signature(evidence), rows: rowsFor(slots), slots, prefillCount: evidence.prefillCount,
    bothSides: evidence.bothSides, gateway: evidence.gateway, frontend: evidence.frontend };
}

function belongsToProbe(f: DiagnosisFixture, sink: OfflineTarget, slot: Slot, id: string) {
  const sources = lineOwners(f, id);
  return (sources.size === 0 || (sources.size === 1 && sources.has(scope(slot)))) &&
    !sink.diagnosisProbeHasOtherOwner(f.request, slot.side, slot.attempt, id);
}

export function readDiagnosisSupplement(f: DiagnosisFixture, sink: OfflineTarget, ordinal: number) {
  const target = f.followup!;
  const slot = { ...origin(f, target.side, target.attempt), ids: [], ambiguous: false };
  const read = sink.readDiagnosisProbe(f.request, target.side, target.attempt, ordinal);
  const ids = read.filter(id => belongsToProbe(f, sink, slot, id));
  return { ids, ambiguous: ids.length !== read.length };
}

export function extendDiagnosis(f: DiagnosisFixture, prior: Record<string, Json>, ordinal: number, supplement: Json) {
  const target = f.followup!;
  const expected = scope(origin(f, target.side, target.attempt));
  const { ids, ambiguous } = object(supplement);
  const changed = (ids as string[]).length > 0 || ambiguous === true;
  const slots = (prior.slots as Slot[]).map(slot => scope(slot) !== expected ? slot : {
    ...slot, ids: [...new Set([...slot.ids, ...ids as string[]])].sort(), ambiguous: slot.ambiguous || ambiguous === true
  });
  const { verdict, rows, proof } = diagnosisReport(f, { ...prior, slots });
  return { ...prior, changed, rev: f.rev + Number(changed), rows, slots, verdict, proof, probeOrdinal: ordinal };
}

export function reviewDiagnosis(f: DiagnosisFixture, sink: OfflineTarget, value: Json) {
  const data = object(value), rev = Number(data.rev), target = f.followup;
  const current = rev === f.rev ? f.reviewedRev === rev : !!target && rev === f.rev + 1;
  if (!f.proof) return { ...data, current, qualified: false };
  const slots = data.slots as Slot[];
  const probeOrdinal = data.probeOrdinal;
  const probe = target && rev === f.rev + 1 && (probeOrdinal === 1 || probeOrdinal === 2) ? {
    source: scope(origin(f, target.side, target.attempt)), ids: sink.readDiagnosisProbe(f.request, target.side, target.attempt, probeOrdinal)
  } : undefined;
  let readBack = 0, attributed = true, allRead = true;
  for (const slot of slots) {
    const slotKey = scope(slot);
    if (slotKey !== scope(origin(f, slot.side, slot.attempt)) || !slot.worker || slot.ambiguous ||
      !f.proof.attributed.includes(slot.attempt)) attributed = false;
    for (const id of new Set(slot.ids)) {
      const sources = lineOwners(f, id);
      const owned = (sources.size === 1 && sources.has(slotKey)) ||
        (probe?.source === slotKey && probe.ids.includes(id) && belongsToProbe(f, sink, slot, id));
      // A legacy read-back ID proves existence only after an independent source establishes ownership.
      if (owned && sink.diagnosisLinePresent(f.request, rev, id)) readBack++;
      else allRead = false;
    }
  }
  const gateway = object(data.gateway);
  const direct = f.proof.direct === `e-${f.request}` && f.proof.direct === gateway.row &&
    gateway.source === 'offline-envoy-v1' && gateway.status === 'hit';
  const attribution = attributed && f.attempts.length > 0 && f.attempts.every(row => f.proof!.attributed.includes(row.key));
  return { ...data, verdict: data.verdict !== 'CONFIRMED' ? data.verdict : f.proof.report, current, readBack, direct, attribution,
    qualified: current && data.verdict === 'CONFIRMED' && f.proof.report === 'CONFIRMED' && direct && attribution &&
      completeSlots(f, slots) && slots.every(slot => slot.ids.length > 0) && allRead };
}

type ReadHooks = Partial<Record<Side | 'history' | 'envoy' | 'frontend' | 'review' | 'archive', (ctx: GraphActionContext) => Promise<void>>>;
export function offlineDiagnosis(fixture: DiagnosisFixture, sink: OfflineTarget, before: ReadHooks = {}): Workflow {
  const f = structuredClone(fixture);
  const target = f.followup;
  if (target && (!f.proof || f.aggregate || !f.attempts.some(a => a.key === target.attempt && a[target.side]))) {
    throw new Error('Targeted follow-up requires one unambiguous worker key and an independent review');
  }
  const gateway = { status: f.envoy, row: f.envoy === 'unobserved' ? '' : 'e-' + f.request, source: 'offline-envoy-v1' };
  const frontend = { row: 'f-' + f.request, source: 'offline-frontend-v1' };
  const source = (id: string, action: string, needs: string[], value: Json): GraphNode => f.readSources ?
    { id, kind: 'action', needs, action: `private:${action}`, input: { request: f.request, rev: f.rev },
      verify: result => signature(result) === signature(value) } : reduce(id, needs, () => value);
  const history = { source: 'history-not-proof' };
  const unwrap = (value: Json | undefined) => Array.isArray(value) ? value.map(row => object(row).value) : [];
  const review = (value: Json) => reviewDiagnosis(f, sink, value);
  const nodes: GraphNode[] = [
    source('D01', 'history', [], history),
    reduce('D02', [], () => ({ request: f.request, independent: f.independent, rev: f.rev, frontend: f.frontend !== false && f.envoy !== 'rejected' })),
    source('D03', 'envoy', ['D02'], gateway),
    { ...source('D04', 'frontend', f.independent ? ['D02'] : ['D02', 'D03'], frontend), when: { node: 'D02', field: 'frontend', equals: true } },
    { ...reduce('D05', ['D03'], ({ results }) => {
      const attempts = results.D04 ? f.attempts : [];
      return { prefill: attempts.filter(row => !!row.prefill || (f.aggregate && !!row.decode)).map(row => row.key),
        decode: f.aggregate ? [] : attempts.filter(row => !!row.decode).map(row => row.key), frontend: results.D04 ?? null };
    }), view: { results: { D03: true, D04: true } }, selectedNeeds: { nodes: ['D04'], allowEmpty: true } },
    ...sides.map((side, index): GraphNode => ({ id: index === 0 ? 'D06' : 'D07', kind: 'action',
      needs: ['D05'], action: `private:${side}`, input: ({ instance }) => instance ?? null,
      verify: value => typeof object(value).ambiguous === 'boolean' || Array.isArray(object(value).aggregate),
      expand: { from: 'D05', field: side, max: 8 } })),
    { ...reduce('D08', ['D03', 'D05'], ({ results }) => {
      const p = unwrap(results.D06), d = unwrap(results.D07);
      const slots = (f.aggregate ? p.flatMap(row => object(row).aggregate as Json[]) : [...p, ...d]) as Slot[];
      return { gateway: results.D03, frontend: object(results.D05).frontend, slots, expert: f.expert, prefillCount: p.length,
        bothSides: completeSlots(f, slots) };
    }), view: { results: { D03: true, D05: true, D06: true, D07: true } }, selectedNeeds: { nodes: ['D06', 'D07'], allowEmpty: true } },
    { ...source('D09', 'expert', ['D08'], { consulted: true }), when: { node: 'D08', field: 'expert', equals: true } },
    { ...reduce('D10', ['D01', 'D08'], ({ results }) => diagnosisReport(f, object(results.D08))),
      selectedNeeds: { nodes: ['D09'], allowEmpty: true } },
    f.proof ? { id: 'D11', kind: 'action', needs: ['D10'], view: { results: { D10: true } }, action: 'private:review',
      input: ({ results }) => results.D10, verify: value => typeof object(value).qualified === 'boolean' } :
      reduce('D11', ['D10'], ({ results }) => review(results.D10)),
    { id: 'D12', kind: 'action', needs: ['D11'], view: { results: { D11: true } }, action: 'private:archive',
      input: ({ results }) => results.D11, verify: value => object(value).saved === true }
  ];
  const workerRead = (side: Side) => {
    const target = `${side}-read`, failed = new Set<string>();
    return sink.action(target, (value, ctx): Json => {
      if (failed.delete(ctx.key)) return correlateDiagnosis(f, side, String(value), true);
      return side === 'prefill' && f.aggregate ? { aggregate: sides
        .filter(channel => f.attempts.some(item => item.key === value && item[channel])).map(channel => correlateDiagnosis(f, channel, String(value))) } :
        correlateDiagnosis(f, side, String(value));
    }, { async beforeEffect(ctx) {
      const read = before[side];
      if (!read) return;
      const ms = f.workerDeadlineMs;
      if (ms === undefined) { await read(ctx); return; }
      if (!Number.isSafeInteger(ms) || ms <= 0 || ms > 5000) throw new Error('Invalid offline worker deadline');
      const stop = new AbortController();
      try {
        const readCtx = { ...ctx, signal: AbortSignal.any([ctx.signal, stop.signal]) };
        const expired = await Promise.race([read(readCtx).then(() => false), sleep(ms, true, { signal: readCtx.signal })]);
        if (expired) { failed.add(ctx.key); sink.stage(target, ctx, 'read-timeout'); }
      } finally { stop.abort(); }
    } });
  };
  const actions: Record<string, Action> = {
    prefill: workerRead('prefill'), decode: workerRead('decode'),
    archive: sink.action('diagnosis-case', value => {
      const report = object(value);
      return sink.archiveDiagnosis(f.request, Number(report.rev), String(report.proof), report.qualified === true);
    }, { beforeEffect: before.archive }),
    ...(f.readSources ? {
      history: sink.action('history', () => history, { beforeEffect: before.history, resourceMode: 'read' }),
      envoy: sink.action('envoy', () => gateway, { beforeEffect: before.envoy, resourceMode: 'read' }),
      frontend: sink.action('frontend', () => frontend, { beforeEffect: before.frontend, resourceMode: 'read' }),
      expert: sink.action('expert', () => ({ consulted: true }), { resourceMode: 'read' })
    } : {}),
    ...(target ? { probe: sink.action('diagnosis-probe', value => {
      const choice = object(value);
      if (choice.side !== target.side || choice.attempt !== target.attempt) throw new Error('Follow-up target changed');
      return readDiagnosisSupplement(f, sink, Number(choice.ordinal));
    }, { resourceMode: 'read' }) } : {}),
    ...(f.proof ? { review: sink.action('diagnosis-review', review, { beforeEffect: before.review, resourceMode: 'read' }) } : {})
  };
  return { name: 'offline-diagnosis', version: 1, graphFormat: 1,
    uses: { actions: Object.keys(actions).map(key => `private:${key}` as const) }, resources: { actions }, async run(ctx) {
      const result = await ctx.graph({ id: 'diagnosis', version: 1, generation: 1, input: f,
        ...(f.readSources ? { limits: { action: 4 } } : {}), nodes });
      let receipt = result.nodes.find(node => node.id === 'D11')?.output;
      let archived = result.nodes.find(node => node.id === 'D12')?.output;
      let passed = result.passed, exhausted = false;
      if (target && passed && object(receipt).current && object(archived).stale !== true) {
        const prior = object(receipt);
        const sources = (prior.slots as Slot[]).filter(slot => scope(slot) === scope(origin(f, target.side, target.attempt)));
        if (sources.length === 1 && !sources[0].ambiguous && !sources[0].ids.length) {
          // Repeat only a read; the first novel fact opens one new reviewed revision.
          for (let ordinal = 1; ordinal <= 2; ordinal++) {
            const next = await ctx.graph({ id: 'diagnosis', version: 1, generation: ordinal + 1, input: { target, ordinal, previous: prior }, nodes: [
              { id: 'probe', kind: 'action', action: 'private:probe', input: { ...target, ordinal },
                verify: v => Array.isArray(object(v).ids) && typeof object(v).ambiguous === 'boolean' },
              reduce('D10', ['probe'], ({ results }) => extendDiagnosis(f, prior, ordinal, results.probe)),
              { id: 'D11', kind: 'action', needs: ['D10'], when: { node: 'D10', field: 'changed', equals: true }, action: 'private:review',
                view: { results: { D10: true } }, input: ({ results }) => results.D10, verify: v => typeof object(v).qualified === 'boolean' },
              { id: 'D12', kind: 'action', needs: ['D10'], selectedNeeds: { nodes: ['D11'], allowEmpty: true },
                when: { node: 'D10', field: 'changed', equals: true }, action: 'private:archive', view: { results: { D11: true } },
                input: ({ results }) => results.D11, verify: v => object(v).saved === true }
            ] });
            passed &&= next.passed;
            if (!passed) break;
            if (next.nodes.find(node => node.id === 'D11')?.status === 'verified') {
              receipt = next.nodes.find(node => node.id === 'D11')!.output;
              archived = next.nodes.find(node => node.id === 'D12')!.output;
              break;
            }
            exhausted = ordinal === 2;
          }
        }
      }
      await ctx.conclude({ passed: passed && object(receipt).current === true && object(archived).stale !== true,
        output: target ? { ...object(receipt), exhausted } : receipt ?? null });
    } };
}
