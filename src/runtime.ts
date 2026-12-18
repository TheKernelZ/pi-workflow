import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Models } from '@earendil-works/pi-ai';
import {
  AssistantEntry, configure, createRegistry, defineDoc, defineExtension, defineTask, Harness,
  ROOT_CONVERSATION_ID, type ConversationId, type ToolRegistration
} from '@earendil-works/pi-durable';
import { openNodeSqliteStorage } from '@earendil-works/pi-durable/storage/sqlite/node';
import type { Agent, Reply, State } from './types.ts';

export const journal = defineDoc<{ run?: State }>({
  kind: 'workflow.run', version: 1, scope: 'session', initial: () => ({})
});

type Delivery = { conversation: ConversationId; prompt: string };
const deliver = defineTask<Delivery, { phase: 'send' }, Reply>({
  name: 'workflow.turn',
  version: 1,
  initial: () => ({ phase: 'send' }),
  phases: {
    async send(task, runtime, context) {
      const child = await runtime.conversation(task.input.conversation, context);
      if (!child) throw new Error('Missing agent conversation');
      const submission = await child.submit({
        type: 'input', content: task.input.prompt, requestId: 'turn:' + task.id
      }, context);
      const receipt = await submission.wait(context);
      await runtime.commit(async tx => {
        let result: Reply;
        if (receipt.status === 'done' && receipt.type === 'input') {
          const message = (await tx.entry(AssistantEntry, receipt.answer))?.model?.[0];
          const content = message?.content ?? [];
          const text = typeof content === 'string' ? content :
            content.flatMap(block => block.type === 'text' ? [block.text] : []).join('');
          result = text.trim() ? { text } : { text: '', error: 'empty answer' };
        } else {
          result = { text: '', error: receipt.reason ?? 'unanswered' };
        }
        return { status: 'terminal', outcome: { status: 'completed', result } };
      }, context);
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

export async function invoke(h: Harness, key: string, agent: Agent, prompt: string,
  tools: readonly ToolRegistration[] = []): Promise<Reply> {
  const taskId = await h.commit(async tx => {
    const run = (await tx.doc(journal)).run!;
    if (run.status !== 'running') throw new Error('Not running');
    const existing = run.turns.find(turn => turn.key === key);
    if (existing) return existing.task;
    const child = await tx.createConversation({ ownership: { kind: 'ownerless' } });
    await configure(tx, child.id, {
      instructions: agent.instructions, model: agent.model ?? { ...run.model }, tools
    });
    const task = await tx.createTask(deliver, { conversation: child.id, prompt }, {
      ownership: { kind: 'conversation' }, background: true, conversationId: ROOT_CONVERSATION_ID
    });
    run.turns.push({ key, task, conversation: child.id });
    return task;
  }, bg);
  const { outcome } = (await h.waitForTask(taskId, bg)).state;
  if (outcome.status === 'completed') return outcome.result;
  return { text: '', error: outcome.status };
}
