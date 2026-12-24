import { canonicalClaims, type Coordinator } from './coordination.ts';
import { copy, json, signature } from './data.ts';
import { terminal, viewFor, type GraphPlan } from './graph-plan.ts';
import type { GraphActionBinding, GraphActionReceipt, GraphNodeState, GraphReceiptBinding, GraphState } from './graph-types.ts';
import type { Json, Options, State } from './types.ts';

export function graphBinding(run: State, graph: GraphState, node: GraphNodeState): GraphReceiptBinding {
  return { runId: run.id, position: graph.position, generation: graph.generation,
    node: node.key, attempt: node.attempt, inputHash: node.inputHash! };
}

export function prepareGraphAction(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState, options: Options) {
  const item = plan.nodes.get(node.id)!;
  if (item.node.kind !== 'action' || !options.coordination || !item.action?.graph) throw new Error('Graph Action unavailable');
  const input = json(typeof item.node.input === 'function' ? item.node.input(viewFor(graph, plan, node)) : item.node.input);
  if (item.action.validate && item.action.validate(copy(input)) !== true) throw new Error('Invalid graph Action input');
  const { requiredClaims, claims } = canonicalClaims(options.coordination, item.action.graph.claims(copy(input)), item.node.claims);
  return { input, claims, requiredClaims, ...actionIdentity(run, graph, plan, node, { input, claims, requiredClaims }) };
}

function actionIdentity(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState,
  record: Pick<NonNullable<GraphNodeState['action']>, 'input' | 'claims' | 'requiredClaims'>) {
  const item = plan.nodes.get(node.id)!;
  if (item.node.kind !== 'action' || !item.action) throw new Error('Unexpected graph Action record');
  const { input, claims, requiredClaims } = record;
  const base = [item.node.action, item.action.version, input, claims];
  const targetHash = signature(requiredClaims ? [...base, requiredClaims] : base);
  const key = signature([graphBinding(run, graph, node), graph.id, graph.digest, targetHash]);
  const approvalScope = signature([item.node.action, (requiredClaims ?? claims).map(item => item.key)]);
  return { key, targetHash, approvalScope };
}

/** Reuse the resolved necessary/full sets from one derivation; never re-resolve a canonical key. */
export function currentGraphTarget(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState, options: Options) {
  try {
    const record = node.action!;
    const expected = prepareGraphAction(run, graph, plan, node, options);
    // Without a separately recorded set, only a definition with no extras proves the old set was necessary.
    const spec = plan.nodes.get(node.id)!.node;
    if (spec.kind !== 'action') return false;
    if (record.requiredClaims === undefined && spec.claims?.length) return false;
    const identity = record.requiredClaims === undefined ?
      actionIdentity(run, graph, plan, node, { input: expected.input, claims: expected.claims }) : expected;
    return record.key === identity.key && record.targetHash === identity.targetHash && record.approvalScope === identity.approvalScope &&
      signature(record.claims) === signature(expected.claims) && signature(record.input) === signature(expected.input);
  } catch { return false; }
}

export function rejectedGraphScope(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState) {
  const spec = plan.nodes.get(node.id)!.node, record = node.action;
  if (spec.kind !== 'action' || !record) return false;
  return run.graphs?.some(prior => prior.position <= graph.position && prior.nodes.some(other => {
    if (prior.position === graph.position && other.key === node.key) return false;
    const denied = other.action;
    if (other.wait?.response?.type !== 'reject' || !denied) return false;
    if (denied.approvalScope === record.approvalScope) return true;
    if (denied.requiredClaims !== undefined) return false;
    // A legacy denial has only the full lock set. Don't treat any subset which could have been
    // the necessary set as a fresh target for the same Action.
    const keys = denied.claims.map(claim => claim.key);
    return denied.approvalScope === signature([spec.action, keys]) &&
      (record.requiredClaims ?? record.claims).every(claim => keys.includes(claim.key));
  })) ?? false;
}

function authorization(run: State, graph: GraphState, node: GraphNodeState): GraphActionBinding {
  const action = node.action;
  if (!action?.authorization) throw new Error('Missing graph Action authorization');
  return { ...graphBinding(run, graph, node), key: action.key, authorization: action.authorization, targetHash: action.targetHash };
}

export function graphReceipt(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState, raw: unknown) {
  const receipt = json(raw) as GraphActionReceipt;
  if (!receipt || typeof receipt !== 'object' || typeof receipt.safe !== 'boolean') throw new Error('Invalid graph Action receipt');
  const { output, safe: _safe, ...bound } = receipt;
  if (output === undefined || signature(bound) !== signature(authorization(run, graph, node)) ||
    plan.nodes.get(node.id)!.action!.graph!.verifyReceipt(copy(receipt)) !== true) throw new Error('Untrusted graph Action receipt');
  return receipt;
}

/** Verify all recorded graph Action grants before opening the Harness scheduling barrier. */
export function admitActions(run: State, graph: GraphState, plan: GraphPlan, options: Options, ledger: Coordinator | undefined) {
  let active = 0;
  for (const node of graph.nodes) {
    const record = node.action;
    if (!record) continue;
    if (!ledger) throw new Error('Graph coordination missing');
    const identity = actionIdentity(run, graph, plan, node, record);
    if (identity.key !== record.key || identity.targetHash !== record.targetHash || identity.approvalScope !== record.approvalScope) {
      throw new Error('Graph Action record identity mismatch');
    }
    const inFlight = ['running', 'reconciling', 'cancelling'].includes(node.status);
    if (record.unknown && (record.authorization === undefined || record.receipt !== undefined || record.revoked ||
      record.interrupted || (!inFlight && !(node.status === 'blocked' && record.disposition === 'quarantined')))) {
      throw new Error('Contradictory graph Action unknown disposition');
    }
    // Cleanup uses only the saved binding. An already durable unknown can only finish(false),
    // even when the current resolver no longer maps to the original target.
    const entry = ledger.inspect(record.key, run.id, record.claims);
    const intentFreeCleanup = record.authorization === undefined && (['queued', 'cancelling'].includes(node.status) ||
      (node.status === 'ready' && !!entry) || (node.status === 'awaiting_response' && !!entry && node.wait?.activated === true) ||
      node.wait?.response?.type === 'reject' || rejectedGraphScope(run, graph, plan, node));
    if (!terminal(node) && !intentFreeCleanup && !record.unknown && !currentGraphTarget(run, graph, plan, node, options)) {
      throw new Error('Graph Action target or input changed');
    }
    if (record.authorization !== undefined) {
      if (!Number.isSafeInteger(record.authorization) || record.authorization < 1 || !entry ||
        entry.authorization !== record.authorization || entry.status === 'queued' ||
        (entry.status === 'released' && record.receipt?.safe !== true) ||
        (entry.status === 'quarantined' && !record.unknown && record.receipt?.safe !== false) ||
        (record.disposition !== undefined && record.disposition !== entry.status)) throw new Error('Graph Action ledger disagrees with intent');
      if (record.receipt) graphReceipt(run, graph, plan, node, record.receipt);
      if (inFlight) active++;
    } else if (entry && (entry.status === 'quarantined' || entry.status === 'released')) {
      const cleaned = entry.status === 'released' && (node.status === 'cancelled' || node.status === 'cancelling' ||
        (node.status === 'blocked' && record.revoked));
      if (!cleaned) throw new Error('Graph coordination has settlement without intent');
    }
  }
  if (active > graph.limits.action) throw new Error('Graph recovery Action budget exceeded');
  return active;
}

export async function callGraphAction(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState, options: Options,
  ledger: Coordinator, controller: AbortController, fresh: boolean, activity: () => void,
  milestone: (value: Json) => void, targetDrift: () => void): Promise<GraphActionReceipt | undefined> {
  const action = node.action!;
  const item = plan.nodes.get(node.id)!;
  const adapter = item.action!.graph!;
  const bound = authorization(run, graph, node);
  let targetChanged = false;
  const authorized = () => {
    if (controller.signal.aborted || targetChanged) return false;
    if (!currentGraphTarget(run, graph, plan, node, options)) {
      targetChanged = true;
      targetDrift();
      return false;
    }
    try {
      const entry = ledger.inspect(action.key, run.id, action.claims);
      return entry?.status === 'granted' && entry.authorization === action.authorization;
    } catch { return false; }
  };
  const stop = Promise.withResolvers<undefined>();
  const interrupt = () => stop.resolve(undefined);
  controller.signal.addEventListener('abort', interrupt, { once: true });
  const timer = setTimeout(() => controller.abort(new Error('Graph Action deadline')), item.timeoutMs);
  try {
    if (!authorized()) return undefined;
    const requiredClaims = Object.freeze((action.requiredClaims ?? action.claims).map(claim => Object.freeze({ ...claim })));
    const context = { ...bound, input: copy(action.input), requiredClaims, signal: controller.signal, authorized, activity,
      milestone: (value: Json) => {
        try { const safe = json(value); if (adapter.verifyMilestone?.(copy(safe)) === true) milestone(safe); }
        catch { /* Observer/validator failures cannot authorize work or revoke a receipt. */ }
      } };
    const call = fresh ? adapter.execute(context) : adapter.reconcile(context);
    return await Promise.race([stop.promise, call]);
  } catch { return undefined; }
  finally {
    clearTimeout(timer);
    controller.signal.removeEventListener('abort', interrupt);
  }
}
