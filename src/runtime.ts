import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Models } from '@earendil-works/pi-ai';
import {
  AssistantEntry, configure, createRegistry, defineDoc, defineExtension, defineTask, Harness,
  LiveDoc, ROOT_CONVERSATION_ID, type ConversationId, type ToolRegistration
} from '@earendil-works/pi-durable';
import { openNodeSqliteStorage } from '@earendil-works/pi-durable/storage/sqlite/node';
import type { Agent, Reply, State } from './types.ts';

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

export async function open(file: string, models: Models, tools: readonly ToolRegistration[] = []) {
  const registry = createRegistry();
  registry.install(defineExtension({ name: 'workflow', tasks: [deliver], tools }));
  const storage = await openNodeSqliteStorage(file);
  return Harness.open(storage, {
    models, registry, settings: {
      retry: { enabled: false }, stream: { maxRetries: 0 }, compaction: { enabled: false }
    }
  }, bg);
}

export async function snapshot(h: Harness): Promise<State> {
  const run = (await h.snapshot(journal, bg))?.run;
  if (!run) throw new Error('Missing workflow state');
  return structuredClone(run);
}

type Invocation = {
  key: string;
  agent: Agent;
  prompt: string;
  tools?: readonly ToolRegistration[];
  timeoutMs: number;
  resume?: ConversationId;
};

/** Commit the conversation, task and lookup key together. waitForTask enables durable scheduling. */
export async function invoke(h: Harness, input: Invocation) {
  const { key, agent, prompt, tools = [], timeoutMs, resume } = input;
  const turn = await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status !== 'running') throw new Error('Not running');
    const existing = run.turns.find(turn => turn.key === key);
    if (existing) return { ...existing };
    const conversation = resume ?? (await tx.createConversation({ ownership: { kind: 'ownerless' } })).id;
    const { provider, modelId } = agent.model ?? run.model;
    const model = { provider, modelId };
    if (resume === undefined) {
      await configure(tx, conversation, { instructions: agent.instructions, model, tools });
    }
    const deadline = Date.now() + timeoutMs;
    const task = await tx.createTask(deliver, { conversation, prompt }, {
      ownership: { kind: 'conversation' }, background: true, conversationId: ROOT_CONVERSATION_ID
    });
    const record = { key, agent: agent.name, model, task, conversation, deadline };
    run.turns.push(record);
    return record;
  }, bg);
  const { outcome } = (await h.waitForTask(turn.task, bg)).state;
  if (outcome.status !== 'completed') throw new Error('Durable turn ' + key + ': ' + outcome.status);
  return { ...outcome.result, conversation: turn.conversation };
}
