import { randomUUID } from 'node:crypto';
import type { ConversationId, Harness } from '@earendil-works/pi-durable';
import { actions } from './actions.ts';
import { key, signature, textHash } from './data.ts';
import { GraphControl } from './graph-observe.ts';
import { graphPlan, type GraphHandle } from './graph-plan.ts';
import { executeGraph } from './graph-run.ts';
import { records } from './records.ts';
import { runTask, validateBudget } from './recovery.ts';
import { parked, Replay } from './replay.ts';
import type { ResolvedResources } from './resources.ts';
import { configureAgent, snapshot } from './runtime.ts';
import type { Agent, AgentSpec, Context, Options, Result, State, Task, Workflow } from './types.ts';

function prepare(task: Task, goal: string, prior: Map<string, Result>, resources: ResolvedResources) {
  validateBudget(task);
  if (typeof task.verify !== 'function') throw new Error('Expected a step verifier');
  const tools = resources.tools(task.agent, task.allow);
  const view = task.view;
  const selected = view?.results === 'all' ? [...prior.keys()] : view?.results ?? [];
  const results = selected.map(id => {
    const step = prior.get(id);
    if (!step) throw new Error('Unknown context source: ' + id);
    return { id, status: step.status, text: step.status === 'verified' ? step.text.slice(0, 2000) : '' };
  });
  const prompt = view ? JSON.stringify({
    task: task.prompt, goal: view.goal ? goal : undefined, results
  }) : task.prompt;
  if (!prompt.trim() || prompt.length > 64000) throw new Error('Invalid prompt length');
  return { task, prompt, tools };
}

async function perform(h: Harness, prepared: ReturnType<typeof prepare>, prior: Map<string, Result>,
  conversation?: ConversationId): Promise<Result> {
  const { task, prompt, tools } = prepared;
  const { id } = task;
  const failed = task.needs?.find(key => prior.get(key)?.status !== 'verified');
  if (failed !== undefined) return { id, status: 'blocked', text: '', reason: 'Unverified dependency: ' + failed };
  return runTask(h, task, prompt, tools, prior, conversation);
}

export async function execute(h: Harness, workflow: Workflow, initial: State, resources: ResolvedResources,
  signal: AbortSignal, options: Options, control: GraphControl): Promise<State> {
  const replay = new Replay(h, initial, signal);
  const prior = new Map<string, Result>();
  const seen = new Set<string>();
  const agents = new Map<string, GraphHandle>();
  let group = 0;
  let graphStepsAdded = 0;

  async function spawn(id: string, spec: AgentSpec, options?: { allow?: readonly string[] }) {
    key(id);
    if (agents.has(id) || agents.size >= 64) throw new Error('Duplicate Agent handle or reached limit: ' + id);
    const agent = resources.agent(spec);
    const allowed = options?.allow;
    const tools = initial.format === 'graph-v1' ? resources.tools({ ...agent,
      tools: agent.tools?.filter(name => allowed?.includes(name)) }, allowed) : resources.tools(agent, allowed);
    const model = agent.model ?? initial.model;
    const configHash = signature({ agent, model, tools: tools.map(tool => tool.name) });
    const record = await replay.atomic('spawn', id, configHash, async (run, tx) => {
      if (run.agents?.some(item => item.handle.id === id)) throw new Error('Duplicate Agent handle: ' + id);
      const conversation = (await tx.createConversation({ ownership: { kind: 'ownerless' } })).id;
      await configureAgent(tx, conversation, agent, model, tools);
      const spawned = { handle: { runId: run.id, id, token: randomUUID() }, conversation, configHash };
      (run.agents ??= []).push(spawned);
      return spawned;
    });
    agents.set(id, { ...record, agent, allowed: tools.map(tool => tool.name) });
    return { ...record.handle };
  }

  const parallel: Context['parallel'] = tasks => {
    // Keep the original byte-for-byte group digest for pre-operation journals.
    const digest = textHash(JSON.stringify(tasks, (_key, value) => typeof value === 'function' ? String(value) : value));
    return replay.effect('group', String(group++), digest, async position => {
      const graphSteps = initial.graphs?.filter(graph => graph.position < position).reduce((n, g) => n + g.reserved, 0) ?? 0;
      if (!tasks.length || tasks.length > 16 || seen.size + tasks.length + graphSteps + graphStepsAdded > 128) {
        throw new Error('Expected 1–16 tasks per group and at most 128 steps');
      }
      const sessions = new Set<ConversationId>();
      const plans = tasks.map(task => {
        if (!/^[A-Za-z0-9_-]{1,80}$/.test(task.id) || seen.has(task.id)) throw new Error('Invalid or duplicate step: ' + task.id);
        seen.add(task.id);
        let agent: Agent;
        let conversation: ConversationId | undefined;
        if ('handle' in task) {
          const handle = task.handle;
          const record = agents.get(handle?.id);
          if (!record || handle.runId !== initial.id || record.handle.token !== handle.token) {
            throw new Error('Foreign or unknown Agent handle');
          }
          conversation = record.conversation;
          if (sessions.has(conversation)) throw new Error('Concurrent sends to the same Agent handle');
          sessions.add(conversation);
          agent = record.agent;
          if (initial.format === 'graph-v1' && (agent.tools ?? []).some(tool => !record.allowed.includes(tool))) {
            throw new Error('Graph Agent handle tool denied');
          }
        } else agent = resources.agent(task.agent);
        const resolved = { ...task, agent, recovery: resources.recovery(task.recovery) };
        return { ...prepare(resolved, initial.goal, prior, resources), conversation };
      });
      const settled = await Promise.allSettled(plans.map(async plan => {
        const cached = initial.steps.find(s => s.id === plan.task.id);
        if (cached) return cached;
        signal.throwIfAborted();
        const result = await perform(h, plan, prior, plan.conversation);
        await replay.change(run => { run.steps.push(result); });
        return result;
      }));
      const ordered = settled.map(item => {
        if (item.status === 'rejected') throw item.reason;
        return item.value;
      });
      for (const result of ordered) prior.set(result.id, result);
      return structuredClone(ordered);
    });
  };

  try {
    await workflow.run({
      goal: initial.goal, spawn, parallel, ...records(replay), ...actions(replay, resources),
      async graph(definition) {
        if (initial.format !== 'graph-v1') throw new Error('Graph mode must be selected before creating a workflow');
        const plan = graphPlan(definition, initial, resources, options, agents);
        return replay.effect('graph', plan.definition.id, plan.digest, async position => {
          const result = await executeGraph(h, replay, plan, position, seen.size, options, control);
          if (!initial.graphs?.some(graph => graph.position === position)) graphStepsAdded += plan.reserved;
          return result;
        });
      },
      run: async task => (await parallel([task]))[0],
      send: async (handle, task) => (await parallel([{ ...task, handle }]))[0]
    });
    replay.complete();
    await replay.change(run => {
      const hasWork = seen.size > 0 || run.conclusion?.passed || run.actions?.some(item => item.status === 'completed');
      const passed = hasWork && run.steps.length === seen.size && run.steps.every(s => s.status !== 'blocked') &&
        run.conclusion?.passed !== false;
      if (run.format === 'graph-v1') {
        const graphsPassed = !!run.graphs?.length && run.graphs.every(graph => graph.complete && graph.passed);
        run.status = passed && graphsPassed && run.conclusion?.passed === true ? 'completed' : 'blocked';
      } else run.status = passed ? 'completed' : 'blocked';
    });
  } catch (error) {
    if (error !== parked) throw error;
  }
  return snapshot(h);
}
