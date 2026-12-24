import type { GraphObservation } from './graph-projection.ts';

export const graphRefreshMs = 250;
export const graphWatchFinished = (frame: GraphObservation) =>
  ['completed', 'blocked', 'paused', 'waiting', 'interrupted'].includes(frame.snapshot.status);

function watermark(frame: GraphObservation) {
  const { realtime, snapshot } = frame;
  return JSON.stringify([realtime, snapshot.seq, snapshot.status, snapshot.outerWait,
    snapshot.graphs.flatMap(graph => graph.nodes.map(node => node.activity ?? null))]);
}

/** A consumer cursor bounds memory to one watermark; late or duplicate frames never roll it back. */
export class GraphFrameCursor {
  private last: string | undefined;
  private sequence = 0;
  private updatedAt = 0;
  private settled = false;
  get seq() { return this.sequence; }

  take(frame: GraphObservation): GraphObservation | undefined {
    const next = watermark(frame);
    const { seq, status, updatedAt } = frame.snapshot;
    if (seq < this.sequence || next === this.last ||
      (seq === this.sequence && (updatedAt < this.updatedAt || (this.settled && status !== 'completed' && status !== 'blocked')))) return;
    const events = frame.events.filter(event => event.seq > this.sequence);
    const gap = frame.gap || events.some((event, i) => event.seq !== this.sequence + i + 1) ||
      frame.snapshot.seq !== this.sequence + events.length;
    this.sequence = seq;
    this.updatedAt = updatedAt;
    this.settled = status === 'completed' || status === 'blocked';
    this.last = next;
    return { ...frame, gap, events: gap ? [] : events };
  }
}

/** Read only after the previous snapshot and delivery settle; never queue slow UI deliveries. */
export function watchGraph(initial: GraphObservation, read: (after: number) => Promise<GraphObservation | undefined>,
  deliver: (frame: GraphObservation) => void | Promise<void>, detached: () => void) {
  const cursor = new GraphFrameCursor();
  cursor.take(initial);
  let busy = false, active = true;
  function stop() {
    if (!active) return;
    active = false;
    clearInterval(interval);
    detached();
  }
  async function poll() {
    if (busy || !active) return;
    busy = true;
    try {
      const observed = await read(cursor.seq);
      if (!active || !observed) return;
      const frame = cursor.take(observed);
      if (!frame) return;
      await deliver(frame);
      if (graphWatchFinished(frame)) stop();
    } catch { stop(); }
    finally { busy = false; }
  }
  const interval = setInterval(function pollGraphWatch() { void poll(); }, graphRefreshMs);
  interval.unref();
  return stop;
}
