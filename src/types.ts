import type { Models } from '@earendil-works/pi-ai';
import type { ConversationId, TaskId } from '@earendil-works/pi-durable';

export type Model = { provider: string; modelId: string };
export type Agent = { name: string; instructions: string; model?: Model };
export type Task = {
  id: string;
  agent: Agent;
  prompt: string;
  verify: (text: string) => boolean;
};

export type Result = {
  id: string;
  status: 'verified' | 'blocked';
  text: string;
  reason?: string;
};

export type Context = {
  readonly goal: string;
  run(task: Task): Promise<Result>;
};
export type Workflow = {
  name: string;
  version: number;
  run(ctx: Context): Promise<void>;
};

export type Reply = { text: string; error?: string };
export type Turn = {
  key: string;
  conversation: ConversationId;
  task: TaskId<Reply>;
};
export type State = {
  id: string;
  workflow: string;
  version: number;
  model: Model;
  goal: string;
  status: 'running' | 'interrupted' | 'paused' | 'completed' | 'blocked';
  steps: Result[];
  turns: Turn[];
  reason?: string;
};
export type Options = {
  directory: string;
  model: Model;
  models: Models;
  workflows: readonly Workflow[];
};
export type Run = { id: string; done: Promise<State> };
