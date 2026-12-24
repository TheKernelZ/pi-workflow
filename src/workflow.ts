import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness } from '@earendil-works/pi-durable';
import { respond as recordResponse, responseFor } from './actions.ts';
import { Coordinator, coordinationBusy } from './coordination.ts';
import { boundedText } from './data.ts';
import { graphResponse, requestCancel, responseKeys, type GraphCancel } from './graph-controls.ts';
import { GraphControl, graphEvent, graphNow } from './graph-observe.ts';
import { liveObservation, publishGraph, readObservation, writeGraphObservation } from './graph-projection.ts';
import { legacyOperations } from './replay.ts';
import { resources, type ResolvedResources } from './resources.ts';
import { acquire, checkFormat, list, type Store } from './store.ts';
import { journal, snapshot } from './runtime.ts';
import { execute } from './compose.ts';
import type { Options, Run, Workflow, State, WaitResponse } from './types.ts';

// Explicit stale-ticket cleanup keeps the run writer while retrying, but cannot hold it indefinitely.
async function retryWithdrawal<T>(work: () => T): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    try { return work(); }
    catch (error) { if (attempt === 6 || !coordinationBusy(error)) throw error; }
    await sleep(Math.min(20 * 2 ** attempt, 250));
  }
}

type Live = { store: Store; done: Promise<State>; pause: () => void; control: GraphControl };

export class Workflows {
  private readonly options: Options;
  private readonly active = new Map<string, Live>();

  constructor(options: Options) {
    this.options = options;
    const tools = options.readOnlyTools ?? [];
    if (new Set(tools.map(tool => tool.name)).size !== tools.length) throw new Error('Duplicate tool');
    const names = new Set<string>();
    for (const flow of options.workflows) {
      if (names.has(flow.name) || (flow.graphFormat !== undefined && flow.graphFormat !== 1) || !Number.isSafeInteger(flow.version) || flow.version < 1 || typeof flow.run !== 'function') {
        throw new Error('Invalid or duplicate workflow: ' + flow.name);
      }
      names.add(flow.name);
    }
  }

  private find(name: string) {
    const flow = this.options.workflows.find(f => f.name === name);
    if (!flow) throw new Error('Unknown workflow: ' + name);
    return flow;
  }

  list() { return list(this.options.directory); }

  async start(name: string, goal: string): Promise<Run> {
    const workflow = this.find(name);
    boundedText(goal, 60000, 'workflow goal');
    const selected = resources(this.options, workflow);
    const { provider, modelId } = this.options.model;
    if (!this.options.models.getModel(provider, modelId)) throw new Error('Model unavailable: ' + modelId);
    const id = randomUUID();
    const store = await acquire(this.options, id, true, workflow.graphFormat === 1);
    try {
      await store.h.root(bg);
      const initial: State = {
        id, workflow: name, version: workflow.version, goal, model: { provider, modelId },
        ...(store.graph ? { format: 'graph-v1', graphs: [] } as const : {}),
        status: 'running', groups: [], steps: [], turns: [], decisions: [], operations: [], fingerprint: selected.fingerprint
      };
      await store.h.commit(async tx => { (await tx.doc(journal)).run = initial; }, bg);
      return this.launch(store, workflow, initial, selected);
    } catch (error) {
      await store.release();
      throw error;
    }
  }

  async resume(id: string): Promise<Run> {
    const live = this.active.get(id);
    if (live?.store.graph) {
      const deferred = await live.store.h.commit(async tx => {
        const run = (await tx.doc(journal)).run!;
        const flow = this.find(run.workflow);
        if (flow.version !== run.version || flow.graphFormat !== 1) throw new Error('Workflow version mismatch');
        this.checkedResources(run, flow);
        if (run.status !== 'running') return [];
        const keys = responseKeys(run);
        if (!live.control.activateResponses) return keys;
        live.control.activateResponses(run, graphNow(this.options.now), new Set(keys));
        return [];
      }, bg);
      for (const key of deferred) live.control.requestedResponses.add(key);
      live.control.notify();
      return { id, done: live.done, format: 'graph-v1' };
    }
    const store = await acquire(this.options, id);
    let running = false;
    try {
      const state = await snapshot(store.h);
      checkFormat(state, store);
      if (state.id !== id) throw new Error('Workflow ID mismatch');
      const flow = this.find(state.workflow);
      if (flow.version !== state.version) throw new Error('Workflow version mismatch');
      if (store.graph !== (flow.graphFormat === 1)) throw new Error('Workflow registration format mismatch');
      if (state.status === 'completed' || state.status === 'blocked') {
        return { id, done: Promise.resolve(state) };
      }
      const selected = this.checkedResources(state, flow);
      if (state.status === 'waiting' && !state.graphs?.some(graph => !graph.complete)) {
        const wait = state.waits?.find(item => item.key === state.waitingFor);
        if (!wait) throw new Error('Missing active wait');
        if (!wait.response) return { id, done: Promise.resolve(state) };
      }
      if (state.status === 'waiting' && state.graphs?.some(graph => !graph.complete) &&
        !state.graphs.some(graph => graph.nodes.some(node => node.status === 'awaiting_response' && node.wait?.response))) {
        return { id, done: Promise.resolve(state) };
      }
      await store.h.commit(async tx => {
        const run = (await tx.doc(journal)).run!;
        const graphPending = run.graphs?.some(graph => !graph.complete);
        const now = store.graph ? graphNow(this.options.now) : Date.now();
        if (run.graphNow !== undefined && now < run.graphNow) throw new Error('Graph clock moved backwards');
        const pausedFor = run.pausedAt === undefined ? 0 : Math.max(0, now - run.pausedAt);
        for (const turn of graphPending ? [] : run.turns) {
          if ((await tx.task(turn.task))?.state.status === 'terminal') continue;
          if (!this.options.models.getModel(turn.model.provider, turn.model.modelId)) {
            throw new Error('Model unavailable: ' + turn.model.modelId);
          }
          turn.deadline += pausedFor;
        }
        if (!graphPending) delete run.pausedAt;
        delete run.waitingFor;
        run.operations ??= legacyOperations(run);
        run.fingerprint ??= selected.fingerprint;
        run.status = 'running';
      }, bg);
      const run = this.launch(store, flow, state, selected);
      running = true;
      return run;
    } finally {
      if (!running) await store.release();
    }
  }

  async respond(id: string, key: string, response: WaitResponse): Promise<State> {
    const normalized = responseFor(response);
    const live = this.active.get(id);
    const store = live?.store.graph ? live.store : await acquire(this.options, id);
    try {
      const state = await snapshot(store.h);
      checkFormat(state, store);
      if (state.id !== id) throw new Error('Workflow ID mismatch');
      const flow = this.find(state.workflow);
      if (flow.version !== state.version) throw new Error('Workflow version mismatch');
      if (store.graph !== (flow.graphFormat === 1)) throw new Error('Workflow registration format mismatch');
      this.checkedResources(state, flow);
      await store.h.commit(async tx => {
        const run = (await tx.doc(journal)).run!;
        if (store.graph && graphResponse(run, key, normalized, graphNow(this.options.now))) return;
        recordResponse(run, key, normalized);
      }, bg);
      const saved = await snapshot(store.h);
      if (!live && store.graph) writeGraphObservation(store.dir, saved);
      return saved;
    } finally { if (store !== live?.store) await store.release(); }
  }

  async cancelNode(id: string, request: GraphCancel) {
    const live = this.active.get(id);
    const store = live?.store.graph ? live.store : await acquire(this.options, id);
    try {
      await store.h.commit(async tx => {
        const run = (await tx.doc(journal)).run!;
        checkFormat(run, store);
        const flow = this.find(run.workflow);
        if (run.id !== id || flow.version !== run.version || flow.graphFormat !== 1) throw new Error('Graph cancellation format mismatch');
        this.checkedResources(run, flow);
        requestCancel(run, request, graphNow(this.options.now));
        if (run.status === 'waiting') run.status = 'interrupted';
      }, bg);
      live?.control.notify();
      const saved = await snapshot(store.h);
      if (!live && store.graph) writeGraphObservation(store.dir, saved);
      return saved;
    } finally { if (store !== live?.store) await store.release(); }
  }

  private checkedResources(state: State, workflow: Workflow) {
    const selected = resources(this.options, workflow);
    if (state.fingerprint !== undefined && state.fingerprint !== selected.fingerprint) {
      throw new Error('Workflow source/resource fingerprint mismatch; refusing resume');
    }
    return selected;
  }

  async status(id: string): Promise<State> {
    const live = this.active.get(id);
    if (live) return snapshot(live.store.h);
    const store = await acquire(this.options, id);
    try {
      const state = await snapshot(store.h);
      checkFormat(state, store);
      if (state.id !== id) throw new Error('Workflow ID mismatch');
      if (state.status === 'running') state.status = 'interrupted';
      return state;
    } finally {
      await store.release();
    }
  }

  /** Remove only still-queued tickets after acquiring the previous owner's run lock. No grants are revoked. */
  async withdrawGraphQueue(id: string) {
    if (!this.options.coordination) throw new Error('Graph coordination unavailable');
    const store = await acquire(this.options, id);
    try {
      const state = await snapshot(store.h);
      checkFormat(state, store);
      if (!store.graph || state.id !== id) throw new Error('Not a graph workflow');
      const flow = this.find(state.workflow);
      if (flow.graphFormat !== 1 || flow.version !== state.version) throw new Error('Workflow registration format mismatch');
      this.checkedResources(state, flow);
      const tickets = this.queuedGraphActions(state);
      if (!tickets.length) return 0;
      const config = this.options.coordination;
      const ledger = await retryWithdrawal(() => new Coordinator(config));
      let removed = 0;
      for (const ticket of tickets) {
        if (await retryWithdrawal(() => ledger.withdraw(ticket.key, state.id, ticket.claims))) removed++;
      }
      return removed;
    } finally { await store.release(); }
  }

  private queuedGraphActions(state: State) {
    return (state.graphs ?? []).flatMap(graph => graph.nodes.filter(node => node.action?.authorization === undefined &&
      (node.status === 'queued' || node.status === 'ready' ||
        (node.status === 'awaiting_response' && node.wait?.activated && node.wait.response?.type === 'approve')))
      .flatMap(node => node.action ? [node.action] : []));
  }

  private withdrawQueued(state: State) {
    const config = this.options.coordination;
    if (!config) return 0;
    const tickets = this.queuedGraphActions(state);
    if (tickets.length === 0) return 0;
    const ledger = new Coordinator(config);
    return tickets.filter(ticket => ledger.withdraw(ticket.key, state.id, ticket.claims)).length;
  }

  async observeGraph(id: string, after?: number) {
    const live = this.active.get(id);
    if (live?.store.graph) return liveObservation(await snapshot(live.store.h), live.control, after);
    return readObservation(this.options.directory, id, after);
  }

  async pause(id: string) {
    const live = this.active.get(id);
    if (!live) throw new Error('No active workflow: ' + id);
    live.pause();
    return live.done;
  }

  async close() {
    await Promise.all([...this.active.keys()].map(id => this.pause(id)));
  }

  private launch(store: Store, flow: Workflow, state: State, selected: ResolvedResources): Run {
    const { id } = state;
    const stop = Promise.withResolvers<State>();
    const controller = new AbortController();
    const control = new GraphControl();
    if (store.graph) for (const key of responseKeys(state)) control.requestedResponses.add(key);
    let parking: Promise<State> | undefined;
    const pause = () => {
      parking ??= park(store.h, store.graph ? this.options.now : undefined).then(state => {
        if (store.graph) try { this.withdrawQueued(state); } catch { /* Leave an unproven or busy ticket intact. */ }
        return state;
      });
      controller.abort();
      stop.resolve(parking);
    };
    let executionFailed = false;
    const execution = execute(store.h, flow, state, selected, controller.signal, this.options, control).catch(async error => {
      if (parking) return parking;
      executionFailed = true;
      if (store.graph) try {
        await store.h.commit(async tx => {
          const run = (await tx.doc(journal)).run!;
          if (parking || run.status !== 'running') return;
          run.status = 'interrupted';
          const graph = run.graphs?.at(-1);
          if (graph) {
            let at = run.graphNow ?? graph.createdAt;
            try { at = Math.max(at, graphNow(this.options.now)); } catch { /* Clock failure is also an interruption. */ }
            graphEvent(run, graph, at, 'graph_interrupted', undefined, 'execution_failed');
          }
        }, bg);
      } catch { /* Do not hide the execution error or publish a fabricated transition. */ }
      throw error;
    });
    const projection = store.graph ? publishGraph(store.h, store.dir, control).catch(() => undefined) : undefined;
    const done = Promise.race([stop.promise, execution]).finally(async () => {
      try {
        const closeProjection = await projection;
        if (closeProjection) await closeProjection();
        else if (store.graph) writeGraphObservation(store.dir, await snapshot(store.h));
      } catch { /* Observation is best effort. */ }
      finally {
        try { await store.release(); }
        catch (error) { if (!store.graph || !executionFailed) throw error; }
        finally { this.active.delete(id); }
      }
    });
    this.active.set(id, { store, done, pause, control });
    return store.graph ? { id, done, format: 'graph-v1' } : { id, done };
  }
}

async function park(h: Harness, now = Date.now) {
  await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status === 'running') {
      run.status = 'paused';
      run.pausedAt = graphNow(now);
      const graph = run.graphs?.find(item => !item.complete);
      if (graph) graphEvent(run, graph, run.pausedAt, 'graph_paused');
    }
  }, bg);
  return snapshot(h);
}
