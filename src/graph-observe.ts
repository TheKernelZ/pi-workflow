import type { GraphNodeState, GraphState } from './graph-types.ts';
import type { State } from './types.ts';

export const graphNow = (now = Date.now) => {
  const at = now();
  if (!Number.isSafeInteger(at) || at < 0) throw new Error('Invalid graph clock');
  return at;
};

/** Event and transition share the run-journal transaction. Only internal reason codes may be passed here. */
export function graphEvent(run: State, graph: GraphState, at: number, type: string, node?: GraphNodeState,
  reason?: string, safeRef?: string) {
  if (run.graphNow !== undefined && at < run.graphNow) throw new Error('Graph clock moved backwards');
  run.graphNow = at;
  const seq = run.graphSeq = (run.graphSeq ?? 0) + 1;
  // The journal uses transaction-scoped drafts; read an inserted array back before mutating it.
  run.graphEvents ??= [];
  const events = run.graphEvents;
  events.push({ seq, position: graph.position, graph: graph.id, generation: graph.generation, type, at, ...(node ? { node: node.key, attempt: node.attempt } : {}),
    ...(reason === undefined ? {} : { reason }), ...(safeRef === undefined ? {} : { safeRef }) });
  if (events.length > 512) events.splice(0, events.length - 512);
  return seq;
}

/** A wake-up generation, not a queue of potentially unbounded callbacks. */
export class GraphControl {
  private wake = Promise.withResolvers<void>();
  version = 0;
  readonly activity = new Map<string, number>();
  readonly requestedResponses = new Set<string>();
  activateResponses?: (run: State, at: number, keys: ReadonlySet<string>) => void;

  notify() {
    const previous = this.wake;
    this.wake = Promise.withResolvers<void>();
    this.version++;
    previous.resolve();
  }

  async wait(version: number, signal: AbortSignal, ms?: number) {
    if (this.version !== version || signal.aborted) return;
    const stop = Promise.withResolvers<void>();
    const abort = () => stop.resolve();
    signal.addEventListener('abort', abort, { once: true });
    const timer = ms === undefined ? undefined : setTimeout(abort, ms);
    try { await Promise.race([this.wake.promise, stop.promise]); }
    finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', abort);
    }
  }
}

export const graphStallAfter = (timeoutMs: number) => Math.min(120_000, timeoutMs * 0.6);

export function stalled(node: GraphNodeState, at: number, activity?: number) {
  if (node.status !== 'running' || node.warned || node.startedAt === undefined || node.deadline === undefined) return;
  if (at - (node.lastProgressAt ?? node.startedAt) < graphStallAfter(node.deadline - node.startedAt)) return;
  return activity !== undefined && at - activity <= 15_000 ? 'active_without_progress' : 'activity_unobserved';
}
