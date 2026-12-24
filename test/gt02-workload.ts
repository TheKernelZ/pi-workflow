import assert from 'node:assert/strict';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { availableParallelism, loadavg } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Workflows, type GraphAgentNode, type Run, type State, type Task, type Workflow } from '../src/index.ts';
import { agent, reply, scripted } from './support.ts';

export const ids = ['D01', 'D02', 'D03', 'D04', 'join'] as const;
export type Job = typeof ids[number] | 'slow';
export type Mode = 'serial' | 'group' | 'graph' | 'graph-limit1';
export type Observation = 'none' | 'normal' | 'slow';
const duration: Record<Job, number> = { D01: 100, D02: 10, D03: 40, D04: 40, join: 5, slow: 160 };
const needs: Record<Job, Job[]> = { D01: [], D02: [], D03: ['D02'], D04: ['D02'], join: ['D01', 'D03', 'D04'], slow: [] };
type Row = { phase: string; job: string; tick: number; ms: number };
type Clock = { tick: number };
type Driver = { engine: Workflows; run: Run; tape: Row[]; clock: Clock; releases: Map<Job, { due: number; release: PromiseWithResolvers<void> }> };
type Frame = { at: number; delivered: number; status: string; verified: string[]; seq: number };
function iobytes() {
  try { return Number(/^write_bytes:\s*(\d+)/m.exec(readFileSync('/proc/self/io', 'utf8'))?.[1] ?? 0); }
  catch { return null; }
}

export async function executeProbe(root: string, mode: Mode, observation: Observation, virtual?: { unrelated: boolean; drive(d: Driver): Promise<void> }) {
  const graph = mode.startsWith('graph'), jobs: Job[] = virtual?.unrelated ? [...ids, 'slow'] : [...ids];
  const clock = { tick: 0 }, tape: Row[] = [], frames: Frame[] = [], samples: { start: number; end: number; delivered: number; seq: number }[] = [];
  const releases = new Map(jobs.map(job => [job, { due: 0, release: Promise.withResolvers<void>() }]));
  const cpu0 = process.cpuUsage(), io0 = iobytes(), hostLoadBefore = loadavg(), origin = performance.now(), epoch = Date.now();
  const since = () => performance.now() - origin;
  const note = (phase: string, job: string) => tape.push({ phase, job, tick: virtual ? clock.tick : 0, ms: since() });
  const provider = async (ctx: unknown) => {
    const key = /GT02-work-(D0[1-4]|join|slow)/.exec(JSON.stringify(ctx))?.[1] as Job;
    assert.ok(releases.has(key));
    assert.ok(!tape.some(e => e.phase === 'enter' && e.job === key), 'each workload item has one actual invocation');
    note('enter', key);
    if (virtual) {
      const gate = releases.get(key)!;
      gate.due = clock.tick + duration[key];
      await gate.release.promise;
    } else await delay(duration[key]);
    note('release', key);
    return reply(`evidence:${key}`);
  };
  const faux = scripted(...jobs.map(() => provider));
  const verify = (id: Job, output: unknown) => {
    if (output !== `evidence:${id}`) return false;
    note('verify', id);
    return true;
  };
  const legacy = (id: Job): Task => ({ id, agent, prompt: `GT02-work-${id}`, needs: needs[id], allow: [], verify: v => verify(id, v) });
  const gnodes: GraphAgentNode[] = jobs.map(id => ({ id, kind: 'agent', agent, prompt: `GT02-work-${id}`, needs: needs[id], allow: [], verify: v => verify(id, v) }));
  const batches: Job[][] = mode === 'group' ? [['D01', 'D02'], ['D03', 'D04'], ['join']] : jobs.map(id => [id]);
  const flow: Workflow = { name: 'gt02-scheduling', version: 1, ...(graph ? { graphFormat: 1 as const } : {}), async run(ctx) {
    const outputs = new Map<string, string>();
    if (graph) {
      const max = mode === 'graph-limit1' ? 1 : 4;
      const got = await ctx.graph({ id: 'timed-work', generation: 1, version: 1, limits: { total: max, agent: max }, nodes: gnodes });
      assert.ok(got.passed && got.nodes.every(node => node.status === 'verified' && !!node.evidence?.digest));
      for (const n of got.nodes) outputs.set(n.id, String(n.output));
    } else {
      for (const batch of batches) {
        const result = batch.length > 1 ? await ctx.parallel(batch.map(legacy)) : [await ctx.run(legacy(batch[0]))];
        for (const n of result) {
          assert.equal(n.status, 'verified');
          outputs.set(n.id, n.text); note('batch-accepted', n.id);
        }
      }
    }
    const values = jobs.map(id => outputs.get(id)!);
    await ctx.conclude({ passed: true, output: values });
  } };
  const engine = new Workflows({ ...faux, directory: root, workflows: [flow], ...(virtual && graph ? { now: () => 900_000 + clock.tick } : {}) });
  const engineStarted = since(), run = await engine.start(flow.name, 'local scheduler comparison');
  let interval: NodeJS.Timeout | undefined, observationError: unknown, pending: Promise<void> | undefined, previous = '';
  function poll() {
    if (pending) return pending;
    pending = (async () => {
      const start = since();
      const frame = graph ? await engine.observeGraph(run.id) : undefined;
      const state = graph ? undefined : await engine.status(run.id);
      const status = frame?.snapshot.status ?? state!.status;
      const verified = (frame?.snapshot.graphs[0]?.nodes ?? state?.steps ?? []).filter(n => n.status === 'verified').map(n => n.id).sort();
      const seq = frame?.snapshot.seq ?? verified.length;
      const at = since(), key = JSON.stringify([status, verified]);
      if (key !== previous) {
        previous = key;
        if (observation === 'slow') await delay(60);
        frames.push({ at, delivered: since(), status, verified, seq });
      }
      samples.push({ start, end: at, delivered: since(), seq });
    })().catch(error => { observationError = error; }).finally(() => { pending = undefined; });
    return pending;
  }
  if (observation !== 'none') { interval = setInterval(() => { void poll(); }, 20); void poll(); }
  let done: State;
  try {
    if (virtual) await virtual.drive({ engine, run, tape, releases, clock });
    done = await run.done;
  } finally {
    clearInterval(interval);
    for (const gate of releases.values()) gate.release.resolve();
    await run.done.catch(() => {});
  }
  const engineEnded = since(), cpu = process.cpuUsage(cpu0), rssKiB = process.resourceUsage().maxRSS, io1 = iobytes();
  const files = readdirSync(join(root, run.id)).sort().map(name => [name, statSync(join(root, run.id, name)).size] as [string, number]);
  if (observation !== 'none') { await pending; await poll(); }
  if (observationError) throw observationError;
  const events = (done.graphEvents ?? []).map(e => ({ seq: e.seq, type: e.type, job: e.node ?? '', at: e.at }));
  const phases = jobs.map((id, index) => {
    const entered = tape.find(e => e.phase === 'enter' && e.job === id)!.ms;
    const freed = tape.find(e => e.phase === 'release' && e.job === id)!.ms;
    const verified = tape.find(e => e.phase === 'verify' && e.job === id)!.ms;
    const accepted = (member: Job) => {
      if (!graph) return tape.find(e => e.phase === 'batch-accepted' && e.job === member)!.ms;
      const event = events.find(e => e.type === 'verified' && e.job === member)!;
      return event.at - (virtual ? 900_000 : epoch);
    };
    const priorBatch = batches.findIndex(b => b.includes(id));
    const prereqs = graph ? needs[id] : priorBatch === 0 ? [] : batches[priorBatch - 1];
    const eligible = prereqs.length ? Math.max(...prereqs.map(accepted)) : engineStarted;
    const event = events.find(e => e.type === 'ready' && e.job === id);
    const ready = graph && event && !virtual ? event.at - epoch : eligible;
    const workMs = freed - entered;
    if (!virtual) assert.ok(workMs >= duration[id] - 2, `actual imposed work duration for ${id}`);
    const firstFrame = frames.find(f => f.verified.includes(id));
    // Legacy reports an interval for the intrinsic prerequisites' durability: each
    // verifier returned before the durable batch call settled. Only the latter
    // authorizes the successor. The graph journal records exact acceptance events.
    const bounds = needs[id].map(key => ({ key,
      lower: graph ? accepted(key) : tape.find(e => e.phase === 'verify' && e.job === key)!.ms,
      upper: accepted(key) }));
    const minimum = bounds.length ? Math.max(...bounds.map(b => b.lower)) : engineStarted;
    const maximum = bounds.length ? Math.max(...bounds.map(b => b.upper)) : engineStarted;
    const dependencyToEntryMs = virtual ? null : [Math.max(0, entered - maximum), Math.max(0, entered - minimum)];
    return { id, index, entered, released: freed, verified, accepted: accepted(id), eligible, ready, queueMs: Math.max(0, entered - eligible), workMs,
      constraintDelay: dependencyToEntryMs, prerequisiteBounds: bounds, resourceWaitMs: 0, approvalWaitMs: 0, firstVisible: firstFrame?.delivered ?? null,
      visibilityMs: firstFrame && !virtual ? Math.max(0, firstFrame.delivered - accepted(id)) : null };
  });
  return { id: run.id, status: done.status, quality: done.conclusion?.output as string[], calls: faux.faux.state.callCount, turns: done.turns.length,
    retries: done.decisions.filter(d => d.action === 'retry').length + (done.graphs?.[0]?.nodes.filter(n => n.attempt > 1).length ?? 0),
    waits: done.waits?.length ?? 0, actionCount: done.actions?.length ?? 0, errors: done.status === 'completed' ? 0 : 1, tape,
    observations: frames, samples, phases, events, virtualElapsed: clock.tick, engineStarted, engineEnded, engineMs: engineEnded - engineStarted,
    observerDrainMs: since() - engineEnded, cpu: { userUs: cpu.user, systemUs: cpu.system }, rssKiB, files,
    writeBytesOS: io0 === null || io1 === null ? null : io1 - io0, journalBytes: files.reduce((sum, f) => sum + f[1], 0),
    machine: { cores: availableParallelism(), loadBefore: hostLoadBefore, loadAfter: loadavg(), node: process.version } };
}

export type ProbeResult = Awaited<ReturnType<typeof executeProbe>>;