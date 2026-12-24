import { renameSync, unlinkSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness } from '@earendil-works/pi-durable';
import type { GraphEvent } from './graph-types.ts';
import type { GraphControl } from './graph-observe.ts';
import { graphRefreshMs } from './graph-watch.ts';
import { checked, readText } from './paths.ts';
import { journal, snapshot } from './runtime.ts';
import { runFile } from './store.ts';
import type { State } from './types.ts';

const filename = 'graph-status.json';
const publishedId = (id: string) => /^[\w@-]{1,110}$/.test(id) ? id : 'redacted';
const queueReasons = new Set(['total_budget', 'agent_budget', 'action_budget', 'resource_wait', 'coordination_busy']);

function outerWait(run: State) {
  if (run.status !== 'waiting' || !run.waitingFor || !/^[a-f0-9]{64}$/.test(run.waitingFor)) return;
  const wait = run.waits?.find(item => item.key === run.waitingFor);
  if (!wait || !['input', 'event', 'approval'].includes(wait.kind)) return;
  return { kind: wait.kind, key: wait.key, answered: !!wait.response,
    next: wait.response ? 'resume' : wait.kind === 'approval' ? 'approve' : 'respond' };
}

function projection(state: State, control?: GraphControl) {
  return {
    id: publishedId(state.id), status: state.status, seq: state.graphSeq ?? 0, updatedAt: Date.now(),
    business: state.conclusion?.passed ?? null, outerWait: outerWait(state),
    graphs: (state.graphs ?? []).map(graph => ({ id: publishedId(graph.id), position: graph.position,
      generation: graph.generation, limits: graph.limits, passed: graph.passed,
      nodes: graph.nodes.map(node => ({ id: publishedId(node.id), key: publishedId(node.key),
        status: node.status, revision: node.revision, deadline: node.deadline, attempt: node.attempt,
        needs: graph.edges?.[node.id]?.map(publishedId),
        activity: control?.activity.get(`${graph.position}/${node.key}`), progress: node.lastProgressAt,
        stalled: node.warned === true,
        next: node.queueReason && queueReasons.has(node.queueReason) ? node.queueReason :
          node.status === 'awaiting_response' ? (node.wait?.response ? 'resume' : 'respond') :
            node.status === 'queued' ? 'queue_state_unknown' : node.status === 'pending' ? 'dependencies' : undefined,
        wait: node.status === 'awaiting_response' && node.wait ? {
          kind: node.wait.kind, key: node.wait.key, answered: !!node.wait.response
        } : undefined })) })),
    events: (state.graphEvents ?? []).slice(-512) as GraphEvent[]
  };
}

type Projection = ReturnType<typeof projection>;
export type GraphObservation = { realtime: boolean; gap: boolean; snapshot: Omit<Projection, 'events'>; events: GraphEvent[] };

function observation(data: Projection, after?: number, realtime = false): GraphObservation {
  const { events, ...snapshot } = data;
  const cursor = after ?? 0;
  if (!Number.isSafeInteger(cursor) || cursor < 0) throw new Error('Invalid event sequence');
  const gap = cursor > snapshot.seq || (events.length > 0 && cursor < events[0].seq - 1);
  return { realtime, gap, snapshot, events: gap ? [] : events.filter(event => event.seq > cursor) };
}

export function liveObservation(state: State, control: GraphControl, after?: number) {
  return observation(projection(state, control), after, state.status === 'running');
}

export function readObservation(directory: string, id: string, after?: number) {
  const route = runFile(directory, id);
  if (!route.graph) return undefined;
  const root = dirname(route.file);
  const file = join(root, filename);
  if (!checked(root, file, 'file', true)) throw new Error('Graph observation unavailable');
  const data = JSON.parse(readText(root, file, 1024 * 1024)) as Projection;
  if (data.id !== id) throw new Error('Graph observation identity mismatch');
  // A sidecar is a historical projection. It cannot prove which process, if any, is still running.
  return observation(data, after);
}

/** Publish a redacted snapshot only while the caller owns the run lock. */
export function writeGraphObservation(directory: string, run: State, control?: GraphControl) {
  const temporary = join(directory, `.graph-status-${randomUUID()}.tmp`);
  try {
    writeFileSync(temporary, JSON.stringify(projection(run, control)), { flag: 'wx', mode: 0o600 });
    renameSync(temporary, join(directory, filename));
  } catch {
    try { unlinkSync(temporary); } catch { /* Projection is best effort; the journal is authoritative. */ }
  }
}

export async function publishGraph(h: Harness, directory: string, control: GraphControl) {
  const write = (run: State) => writeGraphObservation(directory, run, control);
  const watch = await h.watchDoc(journal, bg);
  if (!watch) throw new Error("Graph journal observation unavailable");
  let latest = watch.value?.run;
  let watermark = '';
  function flush() {
    if (!latest) return;
    const next = JSON.stringify([latest.status, latest.graphSeq, outerWait(latest), [...control.activity]]);
    if (watermark !== next) {
      write(latest);
      watermark = next;
    }
  }
  watch.start(async next => { latest = next?.run; });
  flush();
  const interval = setInterval(flush, graphRefreshMs);
  interval.unref();
  return async () => {
    clearInterval(interval);
    try { write(await snapshot(h)); } catch { /* No publication for failed storage. */ }
    await watch.stop();
  };
}
