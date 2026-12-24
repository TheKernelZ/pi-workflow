import { BACKGROUND_CONTEXT as bg, withAbortSignal } from '@earendil-works/chord/context';
import type { Models } from '@earendil-works/pi-ai';
import {
  AssistantEntry, configure, createRegistry, defineDoc, defineExtension, defineTask, Harness,
  LiveDoc, ROOT_CONVERSATION_ID, type ConversationId, type ToolRegistration, type Tx
} from '@earendil-works/pi-durable';
import { openNodeSqliteStorage } from '@earendil-works/pi-durable/storage/sqlite/node';
import { signature, snapshotData } from './data.ts';
import type { GraphTurn } from './graph-types.ts';
import type { Agent, Model, Reply, State, Turn } from './types.ts';

export const journal = defineDoc<{ run?: State }>({
  kind: 'workflow.run', version: 1, scope: 'session', initial: () => ({})
});

type Delivery = { conversation: ConversationId; prompt: string };
type Checkpoint = { phase: 'send' } | { phase: 'expire'; partial: string };

function finish(result: Reply) {
  return { status: 'terminal', outcome: { status: 'completed', result } } as const;
}

const deliver = defineTask<Delivery, Checkpoint, Reply>({
  name: 'workflow.turn',
  version: 1,
  initial: () => ({ phase: 'send' }),
  phases: {
    async send(task, runtime, context) {
      const { conversation, prompt } = task.input;
      const state = await runtime.snapshot(journal, context);
      const turn = state?.run?.turns.find(t => t.task === task.id);
      if (!turn) throw new Error('Missing durable turn');
      const { deadline } = turn;
      if (turn.graph) {
        const graph = state?.run?.graphs?.find(g => g.position === turn.graph?.position);
        const node = graph?.nodes.find(n => n.key === turn.graph?.node);
        if (!node || graph?.generation !== turn.graph.generation || (node.phase ?? 'work') !== turn.graph.phase ||
          node.attempt !== turn.graph.attempt || signature(prompt) !== turn.graph.promptHash) throw new Error('Graph turn binding lost');
        if (node.status === 'cancelling') {
          await runtime.commit(() => finish({ text: '', error: 'cancelled' }), context);
          return;
        }
      }
      const requestId = 'turn:' + task.id;
      if (runtime.now() < deadline) {
        const child = await runtime.conversation(conversation, context);
        if (!child) throw new Error('Missing agent conversation');
        const submission = await child.submit({ type: 'input', content: prompt, requestId }, context);
        await Promise.race([submission.wait(context), runtime.sleep(deadline, context)]);
      }
      await runtime.commit(async tx => {
        const receipt = await tx.submissionByRequest(conversation, requestId);
        if (receipt?.status === 'done' && receipt.type === 'input') {
          const message = (await tx.entry(AssistantEntry, receipt.answer))?.model?.[0];
          const content = message?.content ?? [];
          const text = typeof content === 'string' ? content :
            content.flatMap(block => block.type === 'text' ? [block.text] : []).join('');
          return finish(text.trim() ? { text } : { text: '', error: 'empty answer' });
        }
        if (receipt?.status === 'unanswered') return finish({ text: '', error: receipt.reason });
        const live = await tx.doc(LiveDoc, conversation);
        const partial = live.generation?.message?.content
          .flatMap(block => block.type === 'text' ? [block.text] : []).join('').slice(-2000) ?? '';
        return { status: 'running', checkpoint: { phase: 'expire', partial } };
      }, context);
    },
    async expire(task, runtime, context) {
      const child = await runtime.conversation(task.input.conversation, context);
      if (!child) throw new Error('Missing agent conversation');
      await child.abort(context);
      await runtime.commit(() => finish({ text: task.state.checkpoint.partial, error: 'timeout' }), context);
    }
  },
  abort: (_, runtime, context) =>
    runtime.commit(() => ({ status: 'terminal', outcome: { status: 'aborted' } }), context)
});

export async function open(file: string, models: Models, tools: readonly ToolRegistration[] = [], now?: () => number, graph = false) {
  const registry = createRegistry();
  const registrations = graph ? snapshotData(tools) : tools;
  registry.install(defineExtension({ name: 'workflow', tasks: [deliver], tools: registrations.map(tool => ({
    ...tool,
    async execute(...args) {
      const result = await tool.execute(...args);
      // A tool result cannot authorize additional tools on subsequent model calls.
      if (!result.control?.addTools) return result;
      return { ...result, control: { ...result.control, addTools: undefined } };
    }
  })) }));
  const storage = await openNodeSqliteStorage(file);
  return Harness.open(storage, {
    models, registry, now, settings: {
      retry: { enabled: false }, stream: { maxRetries: 0 }, compaction: { enabled: false }
    }
  }, bg);
}

export async function snapshot(h: Harness): Promise<State> {
  const run = (await h.snapshot(journal, bg))?.run;
  if (!run) throw new Error('Missing workflow state');
  return structuredClone(run);
}

export type Invocation = {
  key: string;
  agent: Agent;
  prompt: string;
  tools?: readonly ToolRegistration[];
  timeoutMs: number;
  resume?: ConversationId;
  graph?: Omit<GraphTurn, 'createdAt' | 'pausedMs'>;
};

export function configureAgent(tx: Parameters<typeof configure>[0], conversation: ConversationId, agent: Agent,
  model: Model, tools: readonly ToolRegistration[]) {
  return configure(tx, conversation, { instructions: agent.instructions, model, tools,
    thinkingLevel: agent.thinkingLevel ?? 'off' });
}

export function turnConfig(input: Invocation, model: Model) {
  return signature({ model, agent: input.agent, tools: (input.tools ?? []).map(tool => tool.name), resume: input.resume });
}

/** Preparing a durable turn does not start the scheduler. The graph commits node admission with the task. */
export async function prepareTurn(tx: Tx, run: State, input: Invocation, at: number): Promise<Turn> {
  const { key, agent, prompt, tools = [], timeoutMs, resume, graph } = input;
  if (run.status !== 'running') throw new Error('Not running');
  if (!graph && run.graphs?.some(item => !item.complete)) throw new Error('Legacy turn cannot schedule an unsettled graph');
  const { provider, modelId } = agent.model ?? run.model;
  const model = { provider, modelId };
  const existing = run.turns.find(turn => turn.key === key);
  if (existing) {
    if (graph || existing.graph || existing.agent !== agent.name || existing.model.provider !== provider ||
      existing.model.modelId !== modelId || (resume !== undefined && existing.conversation !== resume)) {
      throw new Error('Durable turn configuration changed: ' + key);
    }
    await configureAgent(tx, existing.conversation, agent, model, tools);
    return { ...existing };
  }
  const conversation = resume ?? (await tx.createConversation({ ownership: { kind: 'ownerless' } })).id;
  await configureAgent(tx, conversation, agent, model, tools);
  const deadline = at + timeoutMs;
  const task = await tx.createTask(deliver, { conversation, prompt }, {
    ownership: { kind: 'conversation' }, background: true, conversationId: ROOT_CONVERSATION_ID
  });
  const record: Turn = { key, agent: agent.name, model, task, conversation, deadline,
    ...(graph ? { graph: { ...graph, createdAt: at, pausedMs: 0 } } : {}) };
  run.turns.push(record);
  return record;
}

export async function waitTurn(h: Harness, turn: Turn, signal?: AbortSignal, forced?: 'timeout' | 'cancelled') {
  const context = signal ? withAbortSignal(signal, bg) : bg;
  // Terminal tasks need no scheduler activation. In particular, a completed reply may only need verification.
  const current = await h.getTask(turn.task, context);
  const { outcome } = current?.state.status === 'terminal' ? current.state : (await h.waitForTask(turn.task, context)).state;
  if (forced === 'cancelled' || (forced === 'timeout' && turn.timeoutDisposition && outcome.status === 'aborted')) {
    return { text: '', error: forced, conversation: turn.conversation };
  }
  if (outcome.status !== 'completed') throw new Error('Durable turn ' + turn.key + ': ' + outcome.status);
  return { ...outcome.result, conversation: turn.conversation };
}

export async function invoke(h: Harness, input: Invocation) {
  const turn = await h.commit(async tx => prepareTurn(tx, (await tx.doc(journal)).run!, input, Date.now()), bg);
  // Legacy invocation semantics remain unchanged; graph recovery uses the explicit admission barrier.
  const { outcome } = (await h.waitForTask(turn.task, bg)).state;
  if (outcome.status !== 'completed') throw new Error('Durable turn ' + turn.key + ': ' + outcome.status);
  return { ...outcome.result, conversation: turn.conversation };
}
