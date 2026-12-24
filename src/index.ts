import { extension } from './extension.ts';
import { builtins } from './builtins.ts';
import type { ExtensionAPI } from '@earendil-works/pi-coding-agent';
import { discover } from './discovery.ts';

export default async function register(pi: ExtensionAPI) {
  const { getAgentDir } = await import('@earendil-works/pi-coding-agent');
  const { workflows, diagnostics } = await discover(getAgentDir(), builtins);
  extension({ workflows: [...builtins, ...workflows] }, { aliases: workflows.map(w => w.name), diagnostics })(pi);
}
export { extension, builtins };
export { Workflows } from './workflow.ts';
export type {
  Action, ActionContext, ActionRecord, ActionRequest, ActionResult, Agent, AgentHandle, AgentSpec, Artifact,
  Conclusion, Context, Decision, Evidence, EvidenceRecord, EvidenceSource, Json, Model, Operation, Options,
  Reconciliation, Recovery, RecoverySpec, ResourceRef, ResourceSelection, Resources, Result, Run, SendTask,
  State, Task, TaskSpec, View, WaitRecord, WaitRequest, WaitResponse, Workflow
} from './types.ts';
export type {
  GraphActionAdapter, GraphActionBinding, GraphActionContext, GraphActionNode, GraphActionReceipt,
  GraphAgentNode, GraphAgentReceipt, GraphCoordination, GraphData, GraphDefinition, GraphEvent, GraphEvidence,
  GraphExpansion, GraphIsolationProof, GraphLimits, GraphNode, GraphNodeResult, GraphNodeStatus, GraphReceiptBinding, GraphReduceNode,
  GraphResult, GraphSelection, GraphView, GraphWaitNode, ResourceClaim
} from './graph-types.ts';
export { initializeGraphCoordination, clearGraphIsolation } from './coordination.ts';
export type { GraphCancel } from './graph-controls.ts';
