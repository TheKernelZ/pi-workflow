import type { Models } from '@earendil-works/pi-ai';
import type { ConversationId, TaskId, ToolRegistration } from '@earendil-works/pi-durable';

export type Model = { provider: string; modelId: string };
export type Agent = { name: string; instructions: string; model?: Model; tools?: readonly string[] };
export type View = { goal?: boolean; results?: 'all' | readonly string[] };
export type Evidence = { reference: string; text: string };
export type Recovery = {
  analysis: Agent;
  coordinator: Agent;
  maxRetries: number;
  timeoutMs?: number;
  evidence?: (input: { runId: string; step: string; attempt: number }) => Evidence | undefined;
};
export type Decision = {
  step: string;
  attempt: number;
  action: 'resume' | 'retry' | 'skip' | 'accept' | 'block';
  reason: string;
  summary: string;
  proof?: Evidence;
};
export type Task = {
  id: string;
  agent: Agent;
  prompt: string;
  needs?: readonly string[];
  view?: View;
  allow?: readonly string[];
  timeoutMs?: number;
  optional?: boolean;
  effects?: 'read-only' | 'unknown';
  recovery?: Recovery;
  verify: (text: string) => boolean;
};

export type Result = {
  id: string;
  status: 'verified' | 'blocked' | 'skipped';
  text: string;
  reason?: string;
};

export type Context = {
  readonly goal: string;
  run(task: Task): Promise<Result>;
  parallel(tasks: readonly Task[]): Promise<Result[]>;
};
export type Workflow = {
  name: string;
  version: number;
  run(ctx: Context): Promise<void>;
};

export type Reply = { text: string; error?: string };
export type Turn = {
  key: string;
  agent: string;
  model: Model;
  conversation: ConversationId;
  task: TaskId<Reply>;
  deadline: number;
};
export type State = {
  id: string;
  workflow: string;
  version: number;
  model: Model;
  goal: string;
  status: 'running' | 'interrupted' | 'paused' | 'completed' | 'blocked';
  groups: string[];
  steps: Result[];
  turns: Turn[];
  decisions: Decision[];
  pausedAt?: number;
};
export type Options = {
  directory: string;
  model: Model;
  models: Models;
  workflows: readonly Workflow[];
  readOnlyTools?: readonly ToolRegistration[];
};
export type Run = { id: string; done: Promise<State> };
