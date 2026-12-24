import type { AgentHandle, AgentSpec, Json, RecoverySpec, ResourceRef, WaitResponse } from './types.ts';

export type GraphLimits = { total: number; agent: number; action: number };
export type GraphView = {
  /** Explicit fields of the immutable graph input. */
  input?: readonly string[];
  /** Explicit fields of a verified ancestor; true grants that ancestor's entire result. */
  results?: Readonly<Record<string, true | readonly string[]>>;
};
export type GraphData = { input: Json; results: Readonly<Record<string, Json>>; instance?: string | number };
export type GraphSelection = { node: string; field?: string; equals: Json };
export type GraphExpansion = {
  /** A verified dependency containing a bounded list of string or non-negative integer business keys. */
  from: string; field?: string; max: number;
};
export type GraphNodeBase = {
  id: string;
  needs?: readonly string[];
  /** Explicitly selection-aware dependencies; normal needs never treat not_selected as verified. */
  selectedNeeds?: { nodes: readonly string[]; allowEmpty?: boolean };
  view?: GraphView;
  when?: GraphSelection;
  expand?: GraphExpansion;
  optional?: boolean;
  /** Increment when the verifier's semantics (including captured values) change. */
  verifierVersion?: number;
  verify(value: Json, view: GraphData): boolean;
};
export type GraphReceiptBinding = {
  runId: string; position: number; generation: number; node: string; attempt: number; inputHash: string;
};
export type GraphAgentReceipt = GraphReceiptBinding & { text: string; producerVersion: number };
export type GraphAgentNode = GraphNodeBase & {
  kind: 'agent'; prompt: string; allow?: readonly string[]; timeoutMs?: number;
  recovery?: RecoverySpec | ResourceRef;
  /** Trusted out-of-band artifact source. Not a tool or model output channel. */
  receipt?: { version: number; read(binding: GraphReceiptBinding): GraphAgentReceipt | undefined };
} & ({ agent: AgentSpec; handle?: never } | { handle: AgentHandle; agent?: never });
export type GraphReduceNode = GraphNodeBase & { kind: 'reduce'; reduce(view: GraphData): Json };
export type GraphWaitNode = GraphNodeBase & { kind: 'wait'; wait: 'input' | 'event'; message: string };
export type GraphActionNode = GraphNodeBase & {
  kind: 'action'; action: ResourceRef; input: Json | ((view: GraphData) => Json);
  approval?: string; timeoutMs?: number; claims?: readonly ResourceClaim[];
};
export type GraphNode = GraphAgentNode | GraphReduceNode | GraphWaitNode | GraphActionNode;
export type GraphDefinition = {
  id: string; version: number; generation: number;
  input?: Json; limits?: Partial<GraphLimits>; nodes: readonly GraphNode[];
};
export type GraphNodeStatus = 'pending' | 'ready' | 'queued' | 'awaiting_response' | 'running' | 'recovering' |
  'reconciling' | 'cancelling' | 'verified' | 'blocked' | 'not_selected' | 'skipped' | 'cancelled';
export type GraphEvidence = GraphReceiptBinding & {
  outputHash: string; producerVersion: number; verifierVersion: number; digest: string;
};
export type GraphNodeResult = {
  id: string; key: string; instance?: string | number; status: GraphNodeStatus;
  output?: Json; reason?: string; evidence?: GraphEvidence;
};
export type GraphResult = { id: string; version: number; generation: number; position: number; nodes: GraphNodeResult[]; passed: boolean };
export type GraphWait = {
  key: string; kind: 'input' | 'event' | 'approval'; message: string; response?: WaitResponse; activated?: true;
};
export type GraphPhase = 'work' | 'analysis' | 'decision';
export type GraphQueueReason = 'total_budget' | 'action_budget' | 'agent_budget' | 'resource_wait' | 'coordination_busy';
export type GraphNodeState = GraphNodeResult & {
  revision: number; readyAt?: number; attempt: number; queueReason?: GraphQueueReason;
  phase?: GraphPhase; inputHash?: string;
  failed?: string; summary?: string; handoff?: string; resumedFrom?: string;
  wait?: GraphWait; startedAt?: number; deadline?: number; lastProgressAt?: number;
  milestones?: string[]; warned?: true;
  selected?: boolean; selectionHash?: string;
  action?: { key: string; input: Json; claims: ResourceClaim[]; requiredClaims?: ResourceClaim[];
    targetHash: string; approvalScope: string; revoked?: true; interrupted?: true; unknown?: true;
    authorization?: number; receipt?: GraphActionReceipt; disposition?: 'released' | 'quarantined'; };
};
export type GraphState = {
  position: number; id: string; version: number; generation: number; digest: string; reserved: number;
  limits: GraphLimits; createdAt: number; nodes: GraphNodeState[];
  edges?: Record<string, string[]>;
  manifests: Record<string, { keys: (string | number)[]; digest: string }>;
  complete?: true; passed?: boolean;
};
export type GraphTurn = {
  position: number; generation: number; node: string; attempt: number; phase: GraphPhase;
  promptHash: string; configHash: string; timeoutMs: number; createdAt: number; pausedMs: number;
};

export type ResourceClaim = { key: string; mode: 'read' | 'write' | 'pool' };
/** Coordinates only explicitly enrolled local resources. Canonicalization is a trusted host concern. */
export type GraphIsolationProof = { key: string; owner: string; authorization: number; claims: readonly ResourceClaim[]; proof: Json };
export type GraphCoordination = {
  directory: string; domain: string; resources: Readonly<Record<string, { capacity?: number }>>;
  version: number;
  /** Return a canonical enrolled resource key; unknown/external ownership must throw. */
  resolve(claim: ResourceClaim): string;
  /** Optional trusted administrative proof verifier, independent from normal Action execution. */
  verifyCleared?(proof: GraphIsolationProof): boolean;
};
export type GraphActionBinding = GraphReceiptBinding & { key: string; authorization: number; targetHash: string };
export type GraphActionReceipt = GraphActionBinding & {
  /** Adapter must verify a trusted source and prove safety before release. */
  safe: boolean; output: Json;
};
export type GraphActionContext = GraphActionBinding & {
  input: Json; signal: AbortSignal;
  /** Pinned canonical targets; do not select a new physical object after checking the fence. */
  requiredClaims: readonly Readonly<ResourceClaim>[];
  authorized(): boolean;
  activity(): void;
  milestone(value: Json): void;
};
export type GraphActionAdapter = {
  /** Minimum lock set from the approved target. Definitions can only add claims. */
  claims(input: Json): readonly ResourceClaim[];
  execute(context: GraphActionContext): Promise<GraphActionReceipt>;
  /** Only read back the original key; unknown is never a license to execute. */
  reconcile(context: GraphActionContext): Promise<GraphActionReceipt | undefined>;
  verifyReceipt(receipt: GraphActionReceipt): boolean;
  verifyMilestone?(value: Json): boolean;
};

export type GraphEvent = {
  seq: number; position: number; graph: string; generation: number; node?: string; attempt?: number;
  type: string; at: number; reason?: string; safeRef?: string;
};
