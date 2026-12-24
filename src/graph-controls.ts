import { signature } from './data.ts';
import { graphEvent } from './graph-observe.ts';
import { graphBinding } from './graph-action.ts';
import type { GraphNodeState, GraphState, GraphWait } from './graph-types.ts';
import { terminal } from './graph-plan.ts';
import type { State, WaitResponse } from './types.ts';

export function graphWaitKey(run: State, graph: GraphState, node: GraphNodeState, kind: GraphWait['kind']) {
  return signature([graphBinding(run, graph, node), graph.digest, kind, node.action?.targetHash]);
}

export function graphResponse(run: State, key: string, response: WaitResponse, at: number) {
  const graph = run.graphs?.find(item => item.nodes.some(node => node.wait?.key === key));
  const node = graph?.nodes.find(item => item.wait?.key === key);
  const wait = node?.wait;
  if (!graph || !node || !wait) return false;
  if (wait.key !== graphWaitKey(run, graph, node, wait.kind)) throw new Error('Graph approval digest mismatch');
  if (graph.complete || terminal(node) || node.status !== 'awaiting_response') throw new Error('Graph wait key is no longer active');
  if (wait.response) {
    if (signature(wait.response) !== signature(response)) throw new Error('Conflicting graph response');
    return true;
  }
  if (response.type !== 'reject' && (wait.kind === 'approval') !== (response.type === 'approve')) {
    throw new Error('Response does not match the graph wait kind');
  }
  wait.response = response;
  graphEvent(run, graph, at, 'response_recorded', node);
  return true;
}

export function responseKeys(run: State) {
  return (run.graphs ?? []).filter(graph => !graph.complete).flatMap(graph => graph.nodes.flatMap(node =>
    node.status === 'awaiting_response' && node.wait?.response && !node.wait.activated ? [node.wait.key] : []));
}

export function activateResponses(run: State, graph: GraphState, at: number, keys: ReadonlySet<string>,
  admit: (node: GraphNodeState) => boolean) {
  if (graph.complete) return;
  for (const node of graph.nodes) {
    const wait = node.wait;
    if (node.status !== 'awaiting_response' || !wait?.response || wait.activated || !keys.has(wait.key)) continue;
    if (wait.key !== graphWaitKey(run, graph, node, wait.kind)) throw new Error('Graph approval digest mismatch');
    if (!admit(node)) continue;
    wait.activated = true;
    graphEvent(run, graph, at, 'response_activated', node);
  }
}

export type GraphCancel = { position: number; generation: number; node: string; revision: number };
export function requestCancel(run: State, request: GraphCancel, at: number) {
  const graph = run.graphs?.find(item => item.position === request.position && item.generation === request.generation);
  const node = graph?.nodes.find(item => item.key === request.node);
  if (!graph || !node) throw new Error('Unknown graph cancellation target');
  if (node.status === 'cancelled' || node.status === 'cancelling') return;
  if (graph.complete || terminal(node) || node.revision !== request.revision) throw new Error('Stale graph cancellation target');
  node.status = node.status === 'running' || node.status === 'reconciling' || node.action ? 'cancelling' : 'cancelled';
  node.revision++;
  delete node.queueReason;
  // The prior failure reason belongs to the persisted analysis prompt, not to cancellation.
  graphEvent(run, graph, at, node.status, node, 'cancel_requested');
}
