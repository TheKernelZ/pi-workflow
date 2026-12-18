import { randomUUID } from 'node:crypto';
import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness } from '@earendil-works/pi-durable';
import { acquire, list, type Store } from './store.ts';
import { invoke, journal, snapshot } from './runtime.ts';
import type { Options, Run, Workflow, Result, State } from './types.ts';

type Live = { store: Store; done: Promise<State>; pause: () => void };

export class Workflows {
  private readonly options: Options;
  private readonly active = new Map<string, Live>();

  constructor(options: Options) {
    this.options = options;
    const names = new Set<string>();
    for (const flow of options.workflows) {
      if (names.has(flow.name) || !Number.isSafeInteger(flow.version) || flow.version < 1) {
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
    const id = randomUUID();
    const store = await acquire(this.options, id, true);
    try {
      await store.h.root(bg);
      const initial: State = {
        id, workflow: name, version: workflow.version, goal, model: this.options.model,
        status: 'running', steps: [], turns: []
      };
      await store.h.commit(async tx => { (await tx.doc(journal)).run = initial; }, bg);
      return this.launch(store, workflow, initial);
    } catch (error) {
      await store.release();
      throw error;
    }
  }

  async resume(id: string): Promise<Run> {
    const store = await acquire(this.options, id);
    let running = false;
    try {
      const state = await snapshot(store.h);
      if (state.id !== id) throw new Error('Workflow ID mismatch');
      const flow = this.find(state.workflow);
      if (flow.version !== state.version) throw new Error('Workflow version mismatch');
      if (state.status === 'completed' || state.status === 'blocked') {
        return { id, done: Promise.resolve(state) };
      }
      await store.h.commit(async tx => { (await tx.doc(journal)).run!.status = 'running'; }, bg);
      const run = this.launch(store, flow, state);
      running = true;
      return run;
    } finally {
      if (!running) await store.release();
    }
  }

  async status(id: string): Promise<State> {
    const live = this.active.get(id);
    if (live) return snapshot(live.store.h);
    const store = await acquire(this.options, id);
    try {
      const state = await snapshot(store.h);
      if (state.status === 'running') state.status = 'interrupted';
      return state;
    } finally {
      await store.release();
    }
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

  private launch(store: Store, flow: Workflow, state: State): Run {
    const { id } = state;
    const stop = Promise.withResolvers<State>();
    let parking: Promise<State> | undefined;
    const pause = () => {
      parking ??= park(store.h);
      stop.resolve(parking);
    };
    const done = Promise.race([stop.promise, execute(store.h, flow, state)])
      .finally(async () => {
        this.active.delete(id);
        await store.release();
      });
    this.active.set(id, { store, done, pause });
    return { id, done };
  }
}

async function park(h: Harness) {
  await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status === 'running') run.status = 'paused';
  }, bg);
  return snapshot(h);
}

async function execute(h: Harness, workflow: Workflow, initial: State): Promise<State> {
  const used = new Set<string>();
  await workflow.run({
    goal: initial.goal,
    async run(task) {
      if (used.has(task.id)) throw new Error('Duplicate step: ' + task.id);
      used.add(task.id);
      const cached = initial.steps.find(s => s.id === task.id);
      if (cached) return cached;
      const { text, error } = await invoke(h, task.id, task.agent, task.prompt);
      const result: Result = !error && task.verify(text) === true
        ? { id: task.id, status: 'verified', text }
        : { id: task.id, status: 'blocked', text, reason: error || 'verification failed' };
      await h.commit(async tx => { (await tx.doc(journal)).run!.steps.push(result); }, bg);
      return result;
    }
  });
  await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status !== 'running') return;
    run.status = run.steps.length && run.steps.every(s => s.status === 'verified') ? 'completed' : 'blocked';
  }, bg);
  return snapshot(h);
}
