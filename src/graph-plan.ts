import type { ConversationId, ToolRegistration } from '@earendil-works/pi-durable';
import { canonicalClaims, validateClaims } from './coordination.ts';
import { boundedText, copy, json, key, signature, snapshotData, timeout } from './data.ts';
import type { GraphData, GraphDefinition, GraphLimits, GraphNode, GraphNodeState, GraphState } from './graph-types.ts';
import type { ResolvedResources } from './resources.ts';
import type { Action, Agent, Json, Model, Options, Recovery, Spawned, State } from './types.ts';

export type GraphHandle = Spawned & { agent: Agent; allowed: readonly string[] };
export type NodePlan = {
  node: GraphNode; needs: string[]; selected: string[]; ancestors: Set<string>;
  agent?: Agent; tools?: ToolRegistration[]; conversation?: ConversationId; recovery?: Recovery;
  action?: Action; timeoutMs: number; approval: boolean;
};
export type GraphPlan = {
  definition: GraphDefinition; input: Json; nodes: Map<string, NodePlan>; limits: GraphLimits;
  reserved: number; digest: string;
};

function positive(value: number, max = Number.MAX_SAFE_INTEGER) {
  return Number.isSafeInteger(value) && value >= 1 && value <= max;
}

function limitsFor(definition: GraphDefinition, options: Options): GraphLimits {
  const defaults = { total: 4, agent: 4, action: 2 };
  const nodeKinds = ['total', 'agent', 'action'] as const;
  for (const bound of [definition.limits, options.graphLimits]) {
    if (bound && (Object.keys(bound).some(k => !nodeKinds.some(id => id === k)) ||
      Object.values(bound).some(n => !positive(n, 16)))) throw new Error('Invalid graph concurrency limit');
  }
  const result = { ...defaults };
  for (const k of nodeKinds) result[k] = Math.min(options.graphLimits?.[k] ?? 16,
    definition.limits?.[k] ?? defaults[k]);
  return result;
}

export function graphPlan(definition: GraphDefinition, run: State, resources: ResolvedResources, options: Options,
  handles: ReadonlyMap<string, GraphHandle>): GraphPlan {
  key(definition.id);
  if (!positive(definition.version) || !positive(definition.generation) ||
    !Array.isArray(definition.nodes) || !positive(definition.nodes.length, 128)) throw new Error('Invalid graph definition');
  const input = json(definition.input ?? null);
  // Hash and execute the same plan, even while callers retain the original objects during a wait.
  definition = snapshotData({ ...definition, input });
  const limits = limitsFor(definition, options);
  const nodes = new Map<string, NodePlan>();
  let reserved = 0;
  function ids(entries: readonly string[]) {
    if (!Array.isArray(entries) || entries.length > 128 || new Set(entries).size !== entries.length) {
      throw new Error('Invalid graph references');
    }
    return entries.map(key);
  }
  function modelAvailable(agent: Agent) {
    const model: Model = agent.model ?? run.model;
    if (!options.models.getModel(model.provider, model.modelId)) throw new Error('Graph model unavailable: ' + model.modelId);
  }
  for (const node of definition.nodes) {
    const id = key(node.id);
    if (nodes.has(id) || typeof node.verify !== 'function' || !positive(node.verifierVersion ?? 1)) {
      throw new Error('Duplicate graph node or invalid verifier: ' + id);
    }
    const needs = ids(node.needs ?? []);
    const selected = ids(node.selectedNeeds?.nodes ?? []);
    if (selected.some(id => needs.includes(id)) || (node.selectedNeeds && !selected.length)) {
      throw new Error('Invalid selection join: ' + id);
    }
    if (node.when) {
      if (!needs.includes(node.when.node)) throw new Error('Selection must read a required dependency: ' + id);
      if (node.when.field !== undefined) key(node.when.field);
      json(node.when.equals);
    }
    if (node.expand) {
      if (!positive(node.expand.max, 128) || !needs.includes(node.expand.from)) throw new Error('Invalid expansion: ' + id);
      if (node.expand.field !== undefined) key(node.expand.field);
    }
    reserved += node.expand?.max ?? 1;
    if (reserved > 128) throw new Error('Graph expansion exceeds step limit (128)');
    const plan: NodePlan = { node, needs, selected, ancestors: new Set(), timeoutMs: 0, approval: false };
    switch (node.kind) {
      case 'agent': {
        const { handle } = node;
        const record = handle && handles.get(handle.id);
        if (handle && (!record || handle.runId !== run.id || record.handle.token !== handle.token)) {
          throw new Error('Foreign or unknown graph Agent handle');
        }
        if (record && node.expand && node.expand.max !== 1) throw new Error('Concurrent expansion on one Agent handle');
        const agent = snapshotData(record ? record.agent : resources.agent(node.agent!));
        const tools = snapshotData(resources.tools(agent, node.allow));
        if (record && tools.some(tool => !record.allowed.includes(tool.name))) throw new Error('Graph Agent handle tool denied');
        if (node.receipt && (!positive(node.receipt.version) || typeof node.receipt.read !== 'function')) {
          throw new Error('Invalid graph Agent receipt source');
        }
        boundedText(node.prompt, 48000, 'graph prompt');
        modelAvailable(agent);
        const recovery = snapshotData(resources.recovery(node.recovery));
        if (recovery) {
          if (!positive(recovery.maxRetries, 3) || recovery.analysis.tools?.length || recovery.coordinator.tools?.length) {
            throw new Error('Invalid graph recovery budget or recovery tools');
          }
          timeout(recovery.timeoutMs ?? 120_000);
          modelAvailable(recovery.analysis);
          modelAvailable(recovery.coordinator);
        }
        Object.assign(plan, { agent, tools, recovery, conversation: record?.conversation,
          timeoutMs: timeout(node.timeoutMs ?? 300_000), approval: options.graphApproval !== undefined });
        break;
      }
      case 'action': {
        const action = snapshotData(resources.action(node.action));
        const adapter = action.graph;
        if (!options.coordination || !adapter || [adapter.claims, adapter.execute, adapter.reconcile, adapter.verifyReceipt]
          .some(fn => typeof fn !== 'function')) throw new Error('Graph Action has no trusted coordinated adapter: ' + id);
        validateClaims(node.claims ?? []);
        if (node.approval !== undefined) boundedText(node.approval, 2000, 'graph approval');
        if (action.requiresApproval && node.approval === undefined) throw new Error('Graph Action requires explicit approval: ' + id);
        if (typeof node.input !== 'function') {
          const value = json(node.input);
          if (action.validate && action.validate(copy(value)) !== true) throw new Error('Invalid Graph Action input: ' + id);
          // Recorded requests are revalidated at admission, with the original ticket available for cleanup.
          if (!run.graphs?.some(graph => graph.id === definition.id && graph.generation === definition.generation)) {
            canonicalClaims(options.coordination, adapter.claims(copy(value)), node.claims);
          }
        }
        Object.assign(plan, { action, timeoutMs: timeout(node.timeoutMs ?? action.timeoutMs ?? 30_000),
          approval: node.approval !== undefined || options.graphApproval !== undefined });
        break;
      }
      case 'wait':
        if (node.wait !== 'input' && node.wait !== 'event') throw new Error('Invalid graph wait kind');
        boundedText(node.message, 2000, 'graph wait');
        break;
      case 'reduce':
        if (typeof node.reduce !== 'function') throw new Error('Missing graph reducer: ' + id);
        break;
      default: throw new Error('Invalid graph node kind');
    }
    nodes.set(id, plan);
  }

  const visiting = new Set<string>();
  const done = new Set<string>();
  function visit(id: string): Set<string> {
    const plan = nodes.get(id);
    if (!plan) throw new Error('Unknown graph dependency: ' + id);
    if (visiting.has(id)) throw new Error('Graph cycle: ' + id);
    if (done.has(id)) return plan.ancestors;
    visiting.add(id);
    for (const needed of [...plan.needs, ...plan.selected]) {
      plan.ancestors.add(needed);
      for (const ancestor of visit(needed)) plan.ancestors.add(ancestor);
    }
    visiting.delete(id);
    done.add(id);
    return plan.ancestors;
  }
  for (const [id, plan] of nodes) {
    visit(id);
    if (plan.node.expand && nodes.get(plan.node.expand.from)?.node.expand) throw new Error('Nested graph expansion');
    if (plan.node.when && nodes.get(plan.node.when.node)?.node.expand) throw new Error('Selection over an expanded template');
    ids(plan.node.view?.input ?? []);
    for (const [source, fields] of Object.entries(plan.node.view?.results ?? {})) {
      if (!plan.ancestors.has(source)) throw new Error('Unauthorized graph view: ' + source);
      if (fields !== true) ids(fields);
    }
    if (plan.conversation) for (const [other, candidate] of nodes) {
      if (other !== id && candidate.conversation === plan.conversation &&
        !plan.ancestors.has(other) && !visit(other).has(id)) throw new Error('Unordered graph sends to one Agent handle');
    }
  }
  const { coordination } = options;
  const digest = signature({ format: 1, definition: { ...definition, input }, limits, approval: options.graphApproval,
    runModel: run.model, fingerprint: resources.fingerprint,
    coordination: coordination && { ...coordination, directory: coordination.directory },
    executors: [...nodes].map(([id, item]) => [id, item.agent, item.recovery, item.tools, item.conversation, item.action]) });
  return { definition, input, nodes, limits, reserved, digest };
}

export const terminal = (state: GraphNodeState) => ['verified', 'blocked', 'not_selected', 'skipped', 'cancelled'].includes(state.status);
export function field(value: Json | undefined, name?: string): Json | undefined {
  if (name === undefined) return value;
  if (value && typeof value === 'object' && !Array.isArray(value) && Object.hasOwn(value, name)) return value[name];
  return undefined;
}

export function sources(graph: GraphState, plan: GraphPlan, node: GraphNodeState, dependency: string) {
  const source = plan.nodes.get(dependency)!.node.expand;
  const target = plan.nodes.get(node.id)!.node.expand;
  if (source && !Object.hasOwn(graph.manifests, dependency)) return undefined;
  return graph.nodes.filter(other => other.id === dependency && (!target || !source ||
    target.from !== source.from || target.field !== source.field || other.instance === node.instance ||
    (other.instance === undefined && other.reason === 'invalid_expansion' && other.status === 'blocked')));
}

export function viewFor(graph: GraphState, plan: GraphPlan, node: GraphNodeState): GraphData {
  const view = plan.nodes.get(node.id)!.node.view;
  const select = (value: Json, fields: readonly string[]): Json => Object.fromEntries(fields.flatMap(name => {
    const found = field(value, name);
    return found === undefined ? [] : [[name, found]];
  }));
  const results: Record<string, Json> = {};
  for (const [id, fields] of Object.entries(view?.results ?? {})) {
    const verified = (sources(graph, plan, node, id) ?? []).filter(item => item.status === 'verified').map(item => ({
      value: fields === true ? item.output! : select(item.output!, fields), ...(item.instance === undefined ? {} : { instance: item.instance })
    }));
    if (verified.length) results[id] = plan.nodes.get(id)!.node.expand ? verified : verified[0].value;
  }
  const viewData: GraphData = { input: select(plan.input, view?.input ?? []), results,
    ...(node.instance === undefined ? {} : { instance: node.instance }) };
  return json(viewData) as GraphData;
}
