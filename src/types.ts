import type { Models, ModelThinkingLevel } from '@earendil-works/pi-ai';
import type { ConversationId, TaskId, ToolRegistration } from '@earendil-works/pi-durable';

import type { GraphActionAdapter, GraphCoordination, GraphDefinition, GraphEvent, GraphLimits, GraphResult, GraphState, GraphTurn } from './graph-types.ts';

export type Model = { provider: string; modelId: string };
export type ResourceRef = `private:${string}` | `shared:${string}`;
export type Agent = {
  name: string; instructions: string; model?: Model; thinkingLevel?: ModelThinkingLevel;
  tools?: readonly string[]; skills?: readonly ResourceRef[];
};
export type AgentSpec = Agent | ResourceRef;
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

export type RecoverySpec = Omit<Recovery, 'analysis' | 'coordinator'> & { analysis: AgentSpec; coordinator: AgentSpec };
export type TaskSpec = Omit<Task, 'agent' | 'recovery'> & { agent: AgentSpec; recovery?: RecoverySpec | ResourceRef };
export type SendTask = Omit<TaskSpec, 'agent'>;
export type AgentHandle = { readonly runId: string; readonly id: string; readonly token: string };

export type Json = null | boolean | number | string | Json[] | { [key: string]: Json };
export type Artifact = { id: string; data: Json };
export type EvidenceSource = { kind: 'step' | 'artifact' | 'action' | 'wait'; id: string } |
  { kind: 'external'; reference: string } |
  { kind: 'graph'; position: number; node: string; generation: number; digest: string };
export type EvidenceRecord = { id: string; source: EvidenceSource; data: Json };
export type Conclusion = { passed: boolean; output: Json; evidence?: readonly string[] };

export type ActionContext = { readonly runId: string; readonly key: string; readonly input: Json; readonly signal: AbortSignal };
export type Reconciliation = { status: 'completed'; output: Json } | { status: 'unknown'; reason?: string };
export type Action = {
  version: number;
  /** Separate opt-in adapter; legacy execute/reconcile are not graph safe. */
  graph?: GraphActionAdapter;
  timeoutMs?: number;
  requiresApproval?: boolean;
  validate?(input: Json): boolean;
  execute(context: ActionContext): Promise<Json>;
  reconcile(context: ActionContext): Promise<Reconciliation>;
};
export type ActionRequest = { id: string; action: ResourceRef; input: Json; approval?: { message: string } };
export type ActionResult = { key: string; output: Json };
export type ActionRecord = {
  id: string; action: ResourceRef; version: number; input: Json; inputHash: string; key: string;
  status: 'approval' | 'intent' | 'completed' | 'rejected' | 'unknown'; output?: Json; reason?: string;
};
export type WaitRequest = { id: string; kind: 'input' | 'event'; message: string };
export type WaitResponse = { type: 'answer'; value: Json } | { type: 'approve' } | { type: 'reject'; reason?: string };
export type WaitRecord = {
  id: string; kind: WaitRequest['kind'] | 'approval'; message: string; key: string;
  actionKey?: string; response?: WaitResponse;
};

export type Resources = {
  roles?: Readonly<Record<string, Agent | (Omit<Agent, 'name' | 'instructions'> & { markdown: true })>>;
  skills?: Readonly<Record<string, string>>;
  policies?: Readonly<Record<string, RecoverySpec>>;
  actions?: Readonly<Record<string, Action>>;
};
export type ResourceSelection = { [K in keyof Resources]?: readonly ResourceRef[] };
export type Context = {
  readonly goal: string;
  graph(definition: GraphDefinition): Promise<GraphResult>;
  run(task: TaskSpec): Promise<Result>;
  parallel(tasks: readonly (TaskSpec | (SendTask & { handle: AgentHandle }))[]): Promise<Result[]>;
  spawn(id: string, agent: AgentSpec, options?: { allow?: readonly string[] }): Promise<AgentHandle>;
  send(handle: AgentHandle, task: SendTask): Promise<Result>;
  get(key: string): Promise<Json | undefined>;
  set(key: string, value: Json): Promise<void>;
  artifact(id: string, data: Json): Promise<Artifact>;
  readArtifact(id: string): Promise<Artifact | undefined>;
  evidence(id: string, evidence: Omit<EvidenceRecord, 'id'>): Promise<EvidenceRecord>;
  conclude(conclusion: Conclusion): Promise<void>;
  action(request: ActionRequest): Promise<ActionResult>;
  waitFor(request: WaitRequest): Promise<Json>;
};
export type Workflow = {
  /** Select a journal that pre-graph versions cannot execute, before creating the run. */
  graphFormat?: 1;
  name: string;
  version: number;
  run(ctx: Context): Promise<void>;
  uses?: ResourceSelection;
  resources?: Resources;
  /** Private roles/ and skills/ for an explicitly supplied definition. */
  resourceDirectory?: string;
};

export type Operation = {
  kind: 'group' | 'spawn' | 'get' | 'set' | 'artifact' | 'readArtifact' | 'evidence' | 'conclude' | 'action' | 'wait' | 'graph';
  key: string;
  inputHash: string;
  done?: true;
  result?: Json;
};
export type Spawned = { handle: AgentHandle; conversation: ConversationId; configHash: string };

export type Reply = { text: string; error?: string };
export type Turn = {
  key: string;
  agent: string;
  model: Model;
  conversation: ConversationId;
  task: TaskId<Reply>;
  deadline: number;
  graph?: GraphTurn;
  timeoutDisposition?: { key: string; task: TaskId<Reply>; phase: GraphTurn['phase']; attempt: number;
    deadline: number; decidedAt: number };
};
export type State = {
  id: string;
  workflow: string;
  version: number;
  model: Model;
  goal: string;
  status: 'running' | 'interrupted' | 'paused' | 'waiting' | 'completed' | 'blocked';
  groups: string[];
  steps: Result[];
  turns: Turn[];
  decisions: Decision[];
  pausedAt?: number;
  fingerprint?: string;
  operations?: Operation[];
  agents?: Spawned[];
  values?: Record<string, Json>;
  artifacts?: Artifact[];
  evidence?: EvidenceRecord[];
  conclusion?: Omit<Conclusion, 'evidence'> & { evidence: string[] };
  actions?: ActionRecord[];
  waits?: WaitRecord[];
  waitingFor?: string;
  format?: 'graph-v1';
  graphs?: GraphState[];
  graphSeq?: number;
  graphEvents?: GraphEvent[];
  graphNow?: number;
};
export type Options = {
  graphLimits?: Partial<GraphLimits>;
  graphApproval?: 'every-agent-and-action';
  coordination?: GraphCoordination;
  /** Host clock, for isolated testing. Default: wall clock. */
  now?: () => number;
  directory: string;
  model: Model;
  models: Models;
  workflows: readonly Workflow[];
  readOnlyTools?: readonly ToolRegistration[];
  resources?: Resources;
  /** Shared roles/ and skills/ for explicitly supplied definitions. */
  resourceDirectory?: string;
};
export type Run = { id: string; done: Promise<State>; format?: State['format'] };
