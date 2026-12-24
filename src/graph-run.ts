import { BACKGROUND_CONTEXT as bg, withAbortSignal } from '@earendil-works/chord/context';
import type { Harness, Tx } from '@earendil-works/pi-durable';
import { Coordinator, coordinationBusy } from './coordination.ts';
import { admitActions, callGraphAction, currentGraphTarget, graphBinding as binding, graphReceipt, prepareGraphAction,
  rejectedGraphScope } from './graph-action.ts';
import { copy, json, signature } from './data.ts';
import { field, sources, terminal, viewFor, type GraphPlan } from './graph-plan.ts';
import { admitTurns, invocation, recordTimeout } from './graph-turn.ts';
import { activateResponses, graphWaitKey } from './graph-controls.ts';
import { GraphControl, graphEvent, graphNow, stalled } from './graph-observe.ts';
import type { GraphActionReceipt, GraphNodeResult, GraphNodeState, GraphQueueReason, GraphResult, GraphState } from './graph-types.ts';
import { parked, type Replay } from './replay.ts';
import { prepareTurn, snapshot, waitTurn } from './runtime.ts';
import type { Options, State, Turn } from './types.ts';

type ModelReply = Awaited<ReturnType<typeof waitTurn>>;
type Delivery = { key: string; revision: number } & ({ reply: ModelReply } |
  { action: true; fresh: boolean; targetChanged: boolean; receipt?: GraphActionReceipt } | { error: unknown });

function makeNode(id: string, instance?: string | number): GraphNodeState {
  return { id, key: instance === undefined ? id : `${id}@${signature(instance).slice(0, 24)}`,
    ...(instance === undefined ? {} : { instance }), status: 'pending', revision: 0, attempt: 1 };
}

function graphResult(graph: GraphState): GraphResult {
  const { id, version, generation, position } = graph;
  const nodes: GraphNodeResult[] = graph.nodes.map(({ id, key, instance, status, output, reason, evidence }) =>
    ({ id, key, instance, status, output, reason, evidence }));
  return copy({ id, version, generation, position, nodes, passed: graph.passed === true });
}

function graphState(run: State, position: number) {
  const graph = run.graphs?.find(item => item.position === position);
  if (!graph) throw new Error('Missing graph state');
  return graph;
}

function setStatus(run: State, graph: GraphState, node: GraphNodeState, at: number, status: GraphNodeState['status'], reason?: string) {
  node.status = status;
  node.revision++;
  delete node.queueReason;
  if (reason) node.reason = reason;
  else delete node.reason;
  graphEvent(run, graph, at, status, node, reason, node.evidence?.digest);
}

function recordQueue(run: State, graph: GraphState, node: GraphNodeState, at: number, reason: GraphQueueReason) {
  const transition = !!node.action && node.status !== 'queued' && reason !== 'coordination_busy';
  if (transition) { node.status = 'queued'; node.revision++; }
  if (!transition && node.queueReason === reason) return;
  node.queueReason = reason;
  graphEvent(run, graph, at, 'queued', node, reason);
}

function workHash(graph: GraphState, plan: GraphPlan, node: GraphNodeState) {
  return signature([graph.digest, node.key, viewFor(graph, plan, node)]);
}

function verified(run: State, graph: GraphState, plan: GraphPlan, node: GraphNodeState, at: number, raw: unknown, producerVersion: number) {
  try {
    const output = json(raw);
    const spec = plan.nodes.get(node.id)!.node;
    if (spec.verify(copy(output), viewFor(graph, plan, node)) !== true) return false;
    const evidence = { ...binding(run, graph, node), outputHash: signature(output), producerVersion,
      verifierVersion: spec.verifierVersion ?? 1 };
    node.output = output;
    node.evidence = { ...evidence, digest: signature(evidence) };
  } catch { return false; }
  node.lastProgressAt = at;
  setStatus(run, graph, node, at, 'verified');
  return true;
}

function expand(run: State, graph: GraphState, plan: GraphPlan, at: number) {
  for (const { node } of plan.nodes.values()) {
    if (!node.expand || Object.hasOwn(graph.manifests, node.id)) continue;
    const trigger = graph.nodes.find(item => item.id === node.expand!.from)!;
    if (!terminal(trigger)) continue;
    const value = field(trigger.output, node.expand.field);
    const valid = trigger.status === 'verified' && Array.isArray(value) && value.length <= node.expand.max &&
      value.every(item => (typeof item === 'string' && /^[A-Za-z0-9_-]{1,80}$/.test(item)) ||
        (typeof item === 'number' && Number.isSafeInteger(item) && item >= 0)) && new Set(value).size === value.length;
    const keys = valid ? [...value as (string | number)[]].sort((a, b) => {
      const aa = JSON.stringify(a), bb = JSON.stringify(b);
      return aa < bb ? -1 : aa > bb ? 1 : 0;
    }) : [];
    const digest = signature([trigger.evidence?.digest, keys]);
    graph.manifests[node.id] = { keys, digest };
    graphEvent(run, graph, at, 'manifest', undefined, undefined, digest);
    if (!keys.length) {
      const state = makeNode(node.id);
      graph.nodes.push(state);
      // Insertion clones a JSON value; transition the attached draft, not the detached seed.
      setStatus(run, graph, graph.nodes.at(-1)!, at, valid ? 'not_selected' : 'blocked', valid ? 'empty_expansion' : 'invalid_expansion');
    } else graph.nodes.push(...keys.map(item => makeNode(node.id, item)));
  }
  const rank = new Map([...plan.nodes.keys()].map((id, i) => [id, i]));
  graph.nodes.sort((a, b) => rank.get(a.id)! - rank.get(b.id)!);
}

function readiness(run: State, graph: GraphState, plan: GraphPlan, at: number, options: Options) {
  for (const node of graph.nodes) {
    if (node.status !== 'pending') continue;
    const item = plan.nodes.get(node.id)!;
    const needed = item.needs.map(id => sources(graph, plan, node, id));
    const chosen = item.selected.map(id => sources(graph, plan, node, id));
    const hard = needed.flatMap(group => group ?? []);
    const selected = chosen.flatMap(group => group ?? []).filter(source => source.status !== 'not_selected');
    if (hard.some(source => terminal(source) && source.status !== 'verified') ||
      selected.some(source => terminal(source) && source.status !== 'verified')) {
      setStatus(run, graph, node, at, 'blocked', 'dependency');
      continue;
    }
    if (needed.some(group => !group?.length) || chosen.some(group => group === undefined) ||
      [...hard, ...selected].some(source => source.status !== 'verified')) continue;
    if (item.selected.length && !selected.length && item.node.selectedNeeds?.allowEmpty !== true) {
      setStatus(run, graph, node, at, 'blocked', 'empty_selection');
      continue;
    }
    const condition = item.node.when;
    if (condition) {
      const source = graph.nodes.find(candidate => candidate.id === condition.node)!;
      const value = field(source.output, condition.field);
      if (value === undefined) {
        setStatus(run, graph, node, at, 'blocked', 'missing_selection_value');
        continue;
      }
      node.selected = signature(value) === signature(condition.equals);
      node.selectionHash = signature([condition.node, source.evidence?.digest, value, node.selected]);
      graphEvent(run, graph, at, 'selection', node, undefined, node.selectionHash);
      if (!node.selected) {
        setStatus(run, graph, node, at, 'not_selected');
        continue;
      }
    }
    node.inputHash = workHash(graph, plan, node);
    if (item.node.kind === 'action') {
      let prepared: ReturnType<typeof prepareGraphAction>;
      try { prepared = prepareGraphAction(run, graph, plan, node, options); }
      catch {
        setStatus(run, graph, node, at, 'blocked', 'action_target_unavailable');
        continue;
      }
      node.action = prepared;
      if (rejectedGraphScope(run, graph, plan, node)) {
        setStatus(run, graph, node, at, 'blocked', 'previous_rejection');
        continue;
      }
    }
    node.readyAt = (run.graphSeq ?? 0) + 1;
    setStatus(run, graph, node, at, 'ready');
  }
}

function validateState(graph: GraphState, plan: GraphPlan) {
  if (graph.digest !== plan.digest || graph.id !== plan.definition.id || graph.generation !== plan.definition.generation ||
    graph.version !== plan.definition.version || graph.reserved !== plan.reserved || signature(graph.limits) !== signature(plan.limits) ||
    graph.nodes.length > graph.reserved || new Set(graph.nodes.map(n => n.key)).size !== graph.nodes.length) {
    throw new Error('Graph contract changed; refusing replay');
  }
  const expectedKeys = new Set<string>();
  for (const { node } of plan.nodes.values()) {
    const manifest = graph.manifests[node.id];
    if (node.expand) {
      if (!manifest) continue;
      const trigger = graph.nodes.find(item => item.id === node.expand!.from);
      if (!trigger || !terminal(trigger) || manifest.keys.length > node.expand.max ||
        manifest.digest !== signature([trigger.evidence?.digest, manifest.keys])) throw new Error('Graph expansion manifest mismatch');
    } else if (manifest) throw new Error('Unexpected graph expansion manifest');
    if (manifest?.keys.length) for (const instance of manifest.keys) expectedKeys.add(makeNode(node.id, instance).key);
    else expectedKeys.add(node.id);
  }
  if (expectedKeys.size !== graph.nodes.length || graph.nodes.some(node => !expectedKeys.has(makeNode(node.id, node.instance).key) ||
    node.key !== makeNode(node.id, node.instance).key || !Number.isSafeInteger(node.attempt) || node.attempt < 1 ||
    node.attempt > (plan.nodes.get(node.id)?.recovery?.maxRetries ?? 0) + 1 ||
    (node.inputHash !== undefined && node.inputHash !== workHash(graph, plan, node)))) throw new Error('Graph node identity or input mismatch');
}

async function readCoordination<T>(read: () => T, control: GraphControl, signal: AbortSignal): Promise<T> {
  for (let delay = 20;; delay = Math.min(delay * 2, 250)) {
    signal.throwIfAborted();
    const version = control.version;
    try { return read(); }
    catch (error) { if (!coordinationBusy(error)) throw error; }
    await control.wait(version, signal, delay);
  }
}

// The read-only opening barrier is distinct from later live snapshots and dispatch transactions.
export const graphAdmission = { snapshot };

export async function executeGraph(h: Harness, replay: Replay, plan: GraphPlan, position: number, seenSteps: number,
  options: Options, control: GraphControl): Promise<GraphResult> {
  const time = () => graphNow(options.now);
  const ledger = [...plan.nodes.values()].some(item => item.node.kind === 'action') ?
    await readCoordination(() => new Coordinator(options.coordination!), control, replay.signal) : undefined;
  const change = <T>(fn: (run: State, graph: GraphState, at: number, tx: Tx) => T | Promise<T>) => replay.change((run, tx) => {
    const at = time();
    if (run.graphNow !== undefined && at < run.graphNow) throw new Error('Graph clock moved backwards');
    return fn(run, graphState(run, position), at, tx);
  });
  await replay.change(run => {
    const { id, version, generation } = plan.definition;
    const graphs = run.graphs ??= [];
    if (graphs.some(item => item.position === position)) return;
    if (graphs.some(item => !item.complete || (item.id === id && item.generation >= generation))) {
      throw new Error('Graph generation is not a new, settled generation');
    }
    if (seenSteps + plan.reserved + graphs.reduce((sum, item) => sum + item.reserved, 0) > 128) {
      throw new Error('Workflow graph/step limit (128)');
    }
    const at = time();
    const graph: GraphState = { position, id, version, generation, digest: plan.digest, reserved: plan.reserved,
      limits: plan.limits, createdAt: at, nodes: [...plan.nodes.values()].filter(item => !item.node.expand).map(item => makeNode(item.node.id)),
      edges: Object.fromEntries([...plan.nodes].map(([id, item]) => [id, [...item.needs, ...item.selected]])), manifests: {} };
    graphs.push(graph);
    graphEvent(run, graph, at, 'graph_open');
  });
  const initial = await graphAdmission.snapshot(h);
  const graph = graphState(initial, position);
  validateState(graph, plan);
  if (graph.nodes.some(node => node.wait && node.wait.key !== graphWaitKey(initial, graph, node, node.wait.kind))) {
    throw new Error('Graph approval digest mismatch');
  }
  if (graph.complete) return graphResult(graph);
  if (initial.operations?.length !== position + 1 || initial.graphs?.some(item => item.position > position)) {
    throw new Error('Unsettled graph is not the current replay position');
  }
  const admit = () => admitActions(initial, graph, plan, options, ledger);
  const actionsInFlight = ledger ? await readCoordination(admit, control, replay.signal) : admit();
  const at = time();
  if (initial.graphNow !== undefined && at < initial.graphNow) throw new Error('Graph clock moved backwards');
  const pausedFor = initial.pausedAt === undefined ? 0 : at - initial.pausedAt;
  if (pausedFor < 0) throw new Error('Graph pause clock moved backwards');
  const attach = await admitTurns(h, initial, graph, plan, options, at, pausedFor);
  if (actionsInFlight + attach.size > graph.limits.total) throw new Error('Graph recovery total budget exceeded');
  if (initial.pausedAt !== undefined || [...attach.values()].some(item => item.expired && !item.turn.timeoutDisposition)) {
    await change((run, stored, committedAt) => {
      for (const [id, assignment] of attach) {
        const turn = run.turns.find(item => item.task === assignment.turn.task)!;
        const node = stored.nodes.find(item => item.key === id)!;
        if (signature(turn) !== signature(assignment.turn)) throw new Error('Admitted graph turn changed');
        if (assignment.live && pausedFor && !turn.timeoutDisposition) {
          turn.deadline += pausedFor;
          turn.graph!.pausedMs += pausedFor;
          node.deadline = turn.deadline;
          if (node.startedAt !== undefined) node.startedAt += pausedFor;
          if (node.lastProgressAt !== undefined) node.lastProgressAt += pausedFor;
          assignment.turn = copy(turn);
        }
        if (assignment.expired && !turn.timeoutDisposition && node.status !== 'cancelling') {
          recordTimeout(turn, assignment.turn, node, at);
          assignment.turn = copy(turn);
          graphEvent(run, stored, committedAt, 'timeout_disposition', node);
        }
      }
      if (run.pausedAt !== undefined) {
        delete run.pausedAt;
        graphEvent(run, stored, committedAt, 'graph_resumed');
      }
    });
  }
  function revoke(run: State, graph: GraphState, node: GraphNodeState, at: number,
    reason: 'previous_rejection' | 'action_target_changed') {
    if (!node.action || node.action.authorization !== undefined) throw new Error('Cannot revoke a graph Action intent');
    node.action.revoked = true;
    // Persist the refusal before withdrawing a ticket. A crash after cleanup cannot re-use the approval.
    setStatus(run, graph, node, at, 'cancelling', reason);
  }
  const activate = (run: State, at: number, keys: ReadonlySet<string>) => {
    const activeGraph = graphState(run, position);
    activateResponses(run, activeGraph, at, keys, node => {
      if (!node.action || node.wait!.response?.type !== 'approve') return true;
      const refusal = targetRefusal(run, activeGraph, node);
      if (!refusal) return true;
      revoke(run, activeGraph, node, at, refusal);
      return false;
    });
  };
  function sameCandidate(node: GraphNodeState | undefined, candidate: GraphNodeState): node is GraphNodeState {
    return !!node && node.revision === candidate.revision && node.status === candidate.status &&
      node.attempt === candidate.attempt && node.inputHash === candidate.inputHash &&
      node.action?.key === candidate.action?.key && node.action?.authorization === undefined;
  }
  function approved(run: State, graph: GraphState, node: GraphNodeState) {
    const wait = node.wait;
    return !plan.nodes.get(node.id)!.approval || (node.phase ?? 'work') !== 'work' ||
      (wait?.kind === 'approval' && wait.activated && wait.response?.type === 'approve' &&
        wait.key === graphWaitKey(run, graph, node, 'approval'));
  }
  function targetRefusal(run: State, graph: GraphState, node: GraphNodeState) {
    if (rejectedGraphScope(run, graph, plan, node)) return 'previous_rejection' as const;
    if (!currentGraphTarget(run, graph, plan, node, options)) return 'action_target_changed' as const;
  }
  function dispatchRefusal(run: State, graph: GraphState, node: GraphNodeState) {
    return targetRefusal(run, graph, node) ?? (!approved(run, graph, node) ? 'action_target_changed' : undefined);
  }
  const pending = new Map<string, Promise<void>>();
  const activeNodes = (graph: GraphState) => graph.nodes.filter(node => pending.has(node.key) ||
    (node.action?.authorization !== undefined && !terminal(node)));
  function limitReason(graph: GraphState, active: GraphNodeState[], kind: 'agent' | 'action'): GraphQueueReason | undefined {
    if (active.length >= graph.limits.total) return 'total_budget';
    if (active.filter(node => plan.nodes.get(node.id)!.node.kind === kind).length >= graph.limits[kind]) {
      return kind === 'agent' ? 'agent_budget' : 'action_budget';
    }
  }
  const agentTurns = new Map<string, Turn>();
  const cancelling = new Set<string>();
  const actionControllers = new Map<string, { controller: AbortController; fresh: boolean }>();
  const activity = control.activity;
  const activityKey = (key: string) => `${position}/${key}`;
  const milestones = new Map<string, string>();
  const awaitExplicit = new Set<string>();
  const mail: Delivery[] = [];
  const context = withAbortSignal(replay.signal, bg);
  function start(node: GraphNodeState, work: () => Promise<ModelReply>) {
    const { key, revision } = node;
    if (pending.has(key)) throw new Error('Duplicate graph dispatch');
    pending.set(key, Promise.resolve().then(work).then(reply => { mail.push({ key, revision, reply }); },
      error => { mail.push({ key, revision, error }); }).finally(() => control.notify()));
  }
  function startAction(run: State, graph: GraphState, node: GraphNodeState, fresh: boolean) {
    const controller = new AbortController();
    actionControllers.set(node.key, { controller, fresh });
    const signal = AbortSignal.any([controller.signal, replay.signal]);
    const abort = () => controller.abort(signal.reason);
    if (replay.signal.aborted) abort();
    else replay.signal.addEventListener('abort', abort, { once: true });
    const { key, revision } = node;
    let targetChanged = false;
    pending.set(key, Promise.resolve().then(() => callGraphAction(run, graph, plan, node, options, ledger!, controller, fresh,
      () => { if (!signal.aborted) activity.set(activityKey(key), time()); },
      value => { if (!signal.aborted) { milestones.set(key, signature(value)); control.notify(); } },
      () => { targetChanged = true; }))
      .then(receipt => { mail.push({ key, revision, action: true, fresh, targetChanged, receipt }); }, error => { mail.push({ key, revision, error }); })
      .finally(() => { replay.signal.removeEventListener('abort', abort); control.notify(); }));
  }

  async function finishActions(state: State, observed: GraphState) {
    for (const node of observed.nodes) {
      const record = node.action;
      if (!record || terminal(node) || pending.has(node.key) || awaitExplicit.has(node.key)) continue;
      if (node.status === 'cancelling' && record.authorization === undefined) {
        const entry = ledger!.inspect(record.key, state.id, record.claims);
        if (entry?.status === 'granted') {
          // No stored intent/turn exists; this writer has never called execute for the operation.
          ledger!.finish(record.key, state.id, record.claims, entry.authorization!, true);
        } else if (entry?.status === 'queued') ledger!.withdraw(record.key, state.id, record.claims);
        else if (entry?.status === 'quarantined') throw new Error('Graph Action cleanup cannot release quarantine');
        await change((run, graph, at) => {
          const current = graph.nodes.find(item => item.key === node.key)!;
          if (current.status === 'cancelling' && current.action?.key === record.key && current.action.authorization === undefined) {
            if (current.action.revoked) {
              setStatus(run, graph, current, at, 'blocked', current.reason === 'previous_rejection' ? current.reason : 'action_target_changed');
            } else setStatus(run, graph, current, at, 'cancelled');
          }
        });
        continue;
      }
      if (record.authorization === undefined) continue;
      if (!record.receipt && !record.unknown) {
        startAction(state, observed, node, false);
        continue;
      }
      const safe = record.receipt?.safe === true;
      ledger!.finish(record.key, state.id, record.claims, record.authorization, safe);
      await change((run, graph, at) => {
        const current = graph.nodes.find(item => item.key === node.key)!;
        const action = current.action!;
        action.disposition = safe ? 'released' : 'quarantined';
        graphEvent(run, graph, at, action.disposition, current);
        if (current.status === 'cancelling' && safe) setStatus(run, graph, current, at, 'cancelled');
        else if (!safe || !record.receipt) setStatus(run, graph, current, at, 'blocked', 'unproven_resource_safety');
        else if (!verified(run, graph, plan, current, at, record.receipt.output, plan.nodes.get(current.id)!.action!.version)) {
          setStatus(run, graph, current, at, 'blocked', 'verification_failed');
        }
      });
    }
  }

  async function observeTurn(node: GraphNodeState, turn: Turn) {
    const watch = await (await h.conversation(turn.conversation, context))?.watch(context).catch(() => undefined);
    let revision = watch && signature([watch.value.docs['pi.live'] ?? null, watch.value.entries.at(0)?.id ?? null]);
    try {
      watch?.start(async frame => {
        const next = signature([frame.docs['pi.live'] ?? null, frame.entries.at(0)?.id ?? null]);
        if (revision !== next) { revision = next; activity.set(activityKey(node.key), time()); }
      });
      return await waitTurn(h, turn, replay.signal);
    } finally { await watch?.stop(); }
  }

  async function stopTurn(turn: Turn, reason: 'timeout' | 'cancelled') {
    const signal = AbortSignal.any([replay.signal, AbortSignal.timeout(5000)]);
    const stopping = withAbortSignal(signal, bg);
    const child = await h.conversation(turn.conversation, stopping);
    if (!child) throw new Error('Graph Agent conversation lost');
    await h.abortTask(turn.task, stopping);
    await child.abort(stopping);
    return waitTurn(h, turn, signal, reason);
  }
  const admittedGraph = attach.size ? graphState(await snapshot(h), position) : graph;
  // abortTask only marks. After all timeout decisions are durable, mark every affected live
  // wrapper and child before any wait can start the shared scheduler.
  for (const [key, entry] of attach) {
    const state = admittedGraph.nodes.find(item => item.key === key)!;
    if (!entry.live || (!entry.expired && state.status !== 'cancelling')) continue;
    await h.abortTask(entry.turn.task, context);
    for (const { record } of entry.children) await h.abortTask(record.id, context);
  }
  for (const node of admittedGraph.nodes) {
    const entry = attach.get(node.key);
    if (!entry) continue;
    agentTurns.set(node.key, entry.turn);
    if (node.status === 'cancelling') cancelling.add(node.key);
    const reason = node.status === 'cancelling' ? 'cancelled' : entry.expired ? 'timeout' : undefined;
    start(node, () => !entry.live ? waitTurn(h, entry.turn, replay.signal, reason) :
      reason ? stopTurn(entry.turn, reason) : observeTurn(node, entry.turn));
  }
  function accept(run: State, graph: GraphState, node: GraphNodeState, at: number, reply: ModelReply) {
    const item = plan.nodes.get(node.id)!;
    if (item.node.kind !== 'agent') throw new Error('Graph reply without Agent');
    const { recovery } = item;
    const phase = node.phase ?? 'work';
    if (phase === 'analysis') {
      if (reply.error) return setStatus(run, graph, node, at, 'blocked', 'analysis_failed');
      node.summary = reply.text.slice(0, 2000);
      node.phase = 'decision';
      setStatus(run, graph, node, at, 'ready');
      return;
    }
    if (phase === 'decision') {
      let decision: unknown;
      try { const value = JSON.parse(reply.text); if (Object.keys(value).every(k => k === 'action' || k === 'reason')) decision = value.action; }
      catch { /* invalid decision is blocked */ }
      if (reply.error) decision = undefined;
      if (decision === 'skip' && item.node.optional === true) return setStatus(run, graph, node, at, 'skipped', 'optional');
      if (decision === 'resume' || (decision === 'retry' && item.conversation === undefined)) {
        const work = run.turns.find(turn => turn.graph?.position === graph.position && turn.graph.node === node.key &&
          turn.graph.attempt === node.attempt && turn.graph.phase === 'work');
        if (!work) throw new Error('Graph recovery lost original turn');
        node.attempt++;
        node.phase = 'work';
        delete node.wait;
        if (decision === 'resume') { node.resumedFrom = work.key; node.handoff = node.summary ?? ''; }
        else { delete node.resumedFrom; delete node.handoff; }
        setStatus(run, graph, node, at, 'ready');
      } else setStatus(run, graph, node, at, 'blocked', 'recovery_denied');
      return;
    }
    let text = reply.text;
    let producer = 1;
    const adapter = item.node.receipt;
    if (adapter) {
      try {
        const expected = binding(run, graph, node);
        const receipt = adapter.read(copy(expected));
        if (receipt) {
          const { text: given, producerVersion, ...matched } = receipt;
          if (signature(matched) !== signature(expected) || producerVersion !== adapter.version || typeof given !== 'string' ||
            !given.trim() || (text.trim() && given !== text) || (reply.error && reply.error !== 'empty answer')) {
            return setStatus(run, graph, node, at, 'blocked', 'conflicting_receipt');
          }
          text = given;
          producer = producerVersion;
        }
      } catch { return setStatus(run, graph, node, at, 'blocked', 'invalid_receipt'); }
    }
    if (text.trim() && (!reply.error || (reply.error === 'empty answer' && !reply.text.trim() && adapter)) &&
      verified(run, graph, plan, node, at, text, producer)) return;
    if (!recovery || node.attempt > recovery.maxRetries) return setStatus(run, graph, node, at, 'blocked',
      reply.error === 'timeout' ? 'timeout' : 'verification_failed');
    node.failed = text.slice(-2000);
    node.phase = 'analysis';
    setStatus(run, graph, node, at, 'ready', reply.error === 'timeout' ? 'timeout' : 'verification_failed');
  }

  let resourceDelay = 20;
  control.activateResponses = activate;
  try {
    for (;;) {
      replay.signal.throwIfAborted();
      const generation = control.version;
      const state = await snapshot(h);
      const observed = graphState(state, position);
      for (const node of observed.nodes) if (node.status === 'cancelling') {
        const active = actionControllers.get(node.key);
        if (active?.fresh) active.controller.abort();
      }
      for (const node of observed.nodes) {
        const turn = agentTurns.get(node.key);
        if (node.status !== 'cancelling' || !turn || cancelling.has(node.key)) continue;
        cancelling.add(node.key);
        // Replace only the mailbox generation, not the actual child turn.
        pending.delete(node.key);
        start(node, () => stopTurn(turn, 'cancelled'));
      }
      for (const delivery of mail.splice(0)) {
        if ('action' in delivery) {
          pending.delete(delivery.key);
          actionControllers.delete(delivery.key);
          await change((run, graph, at) => {
            const node = graph.nodes.find(item => item.key === delivery.key)!;
            if (node.revision !== delivery.revision && node.status !== 'cancelling') return;
            const action = node.action!;
            try { if (delivery.receipt) action.receipt = graphReceipt(run, graph, plan, node, delivery.receipt); }
            catch { /* Untrusted or conflicting receipt is not a safety proof. */ }
            if (action.receipt) {
              delete action.interrupted;
              graphEvent(run, graph, at, 'receipt_committed', node, undefined, signature(action.receipt));
            } else if (delivery.targetChanged) {
              // There is already an intent. Drift is not proof that nothing ran: quarantine the original
              // grant, rather than release it or prevent unrelated branches from finishing.
              action.unknown = true;
              delete action.interrupted;
              graphEvent(run, graph, at, 'unproven_receipt', node, 'action_target_changed');
            } else if (delivery.fresh && node.status === 'cancelling') {
              // Cancellation is not safety evidence. A separate bounded read-back may establish a safe stop.
              graphEvent(run, graph, at, 'cancel_readback_required', node);
            } else if (delivery.fresh) {
              action.interrupted = true;
              awaitExplicit.add(node.key);
              setStatus(run, graph, node, at, 'reconciling', 'explicit_resume_required');
            } else {
              action.unknown = true;
              delete action.interrupted;
              graphEvent(run, graph, at, 'unproven_receipt', node);
            }
          });
          continue;
        }
        const consumed = await change((run, graph, at) => {
          const node = graph.nodes.find(item => item.key === delivery.key)!;
          if (node.revision !== delivery.revision) return false;
          if ('error' in delivery) throw delivery.error;
          if (node.status === 'running') accept(run, graph, node, at, delivery.reply);
          else if (node.status === 'cancelling' && delivery.reply.error === 'cancelled') setStatus(run, graph, node, at, 'cancelled');
          return true;
        });
        if (consumed) { pending.delete(delivery.key); agentTurns.delete(delivery.key); }
      }
      const after = await snapshot(h);
      let ledgerBusy = false;
      try { await finishActions(after, graphState(after, position)); }
      catch (error) { if (!coordinationBusy(error)) throw error; ledgerBusy = true; }
      const requested = new Set(control.requestedResponses);
      const next = await change((run, graph, at) => {
        const seq = run.graphSeq;
        if (requested.size) activate(run, at, requested);
        for (const node of graph.nodes) {
          const milestone = milestones.get(node.key);
          if (milestone) {
            milestones.delete(node.key);
            if (node.status === 'running' && (node.milestones?.length ?? 0) < 128 && !node.milestones?.includes(milestone)) {
              node.milestones = [...(node.milestones ?? []), milestone];
              node.lastProgressAt = at;
              delete node.warned;
              graphEvent(run, graph, at, 'milestone_verified', node, undefined, milestone);
            }
          }
          const warning = stalled(node, at, activity.get(activityKey(node.key)));
          if (warning) {
            node.warned = true;
            graphEvent(run, graph, at, 'stalled', node, warning);
          }
        }
        if (awaitExplicit.size) {
          if (pending.size) return {};
          run.status = 'interrupted';
          graphEvent(run, graph, at, 'graph_interrupted');
          return { parked: true };
        }
        expand(run, graph, plan, at);
        readiness(run, graph, plan, at, options);
        const active = activeNodes(graph);
        if (graph.nodes.length && graph.nodes.every(terminal) && Object.keys(graph.manifests).length ===
          [...plan.nodes.values()].filter(item => item.node.expand).length && !active.length) {
          graph.complete = true;
          graph.passed = graph.nodes.some(node => node.status === 'verified') && graph.nodes.every(node =>
            ['verified', 'not_selected', 'skipped'].includes(node.status));
          graphEvent(run, graph, at, 'graph_complete', undefined, graph.passed ? 'verified' : 'blocked');
          return { result: graphResult(graph) };
        }
        const ready = graph.nodes.filter(node => ['ready', 'awaiting_response', 'queued'].includes(node.status))
          .sort((a, b) => (a.readyAt ?? 0) - (b.readyAt ?? 0) || (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
        const candidates: GraphNodeState[] = [];
        for (const node of ready) {
          const spec = plan.nodes.get(node.id)!;
          if (node.action && node.wait?.response?.type !== 'reject' && rejectedGraphScope(run, graph, plan, node)) {
            revoke(run, graph, node, at, 'previous_rejection');
            continue;
          }
          if (spec.node.kind === 'wait' || (spec.approval && (node.phase ?? 'work') === 'work')) {
            if (!node.wait) {
              const kind = spec.node.kind === 'wait' ? spec.node.wait : 'approval';
              const message = spec.node.kind === 'wait' ? spec.node.message : spec.node.kind === 'action' ?
                spec.node.approval ?? 'Approve graph Action' : 'Approve graph Agent';
              node.wait = { kind, message, key: graphWaitKey(run, graph, node, kind) };
              setStatus(run, graph, node, at, 'awaiting_response');
              continue;
            }
            const answer = node.wait.activated ? node.wait.response : undefined;
            if (!answer) continue;
            if (answer.type === 'reject') {
              setStatus(run, graph, node, at, 'blocked', 'rejected');
              continue;
            }
            if (spec.node.kind === 'wait') {
              if (answer.type !== 'answer' || !verified(run, graph, plan, node, at, answer.value, 1)) {
                setStatus(run, graph, node, at, 'blocked', 'invalid_answer');
              }
              continue;
            }
            if (answer.type !== 'approve') throw new Error('Invalid stored approval');
          }
          if (spec.node.kind === 'reduce') {
            try {
              const output = spec.node.reduce(viewFor(graph, plan, node));
              if (verified(run, graph, plan, node, at, output, 1)) continue;
            } catch { /* trusted reducer failed */ }
            setStatus(run, graph, node, at, 'blocked', 'verification_failed');
            continue;
          }
          const kind = spec.node.kind;
          if (kind !== 'action' && kind !== 'agent') continue;
          if (kind === 'action') {
            const refusal = dispatchRefusal(run, graph, node);
            if (refusal) {
              revoke(run, graph, node, at, refusal);
              continue;
            }
          }
          // A ready Action already has its saved binding. Don't publish 'queued' before observing
          // a real ticket or a budget constraint; the ledger and dispatch transaction follow below.
          const limited = limitReason(graph, active, kind);
          if (limited) recordQueue(run, graph, node, at, limited);
          else candidates.push(copy(node));
        }
        if (candidates.length) return { candidates };
        if (run.graphSeq !== seq) return { changed: true };
        const cleanup = graph.nodes.some(node => node.action && node.status === 'cancelling');
        if (ledgerBusy || active.length || cleanup) return { poll: !!ledger && (ledgerBusy || cleanup || active.some(node => !!node.action)) };
        if (!pending.size && graph.nodes.some(node => node.status === 'awaiting_response')) {
          run.status = 'waiting';
          graphEvent(run, graph, at, 'graph_waiting');
          return { parked: true };
        }
        if (!pending.size) throw new Error('Unreachable graph dependencies');
        return {};
      });
      for (const key of requested) control.requestedResponses.delete(key);
      if (next.result) return next.result;
      if (next.parked) throw parked;
      if (next.candidates) {
        let dispatched = false;
        for (const candidate of next.candidates) {
          replay.signal.throwIfAborted();
          const record = candidate.action;
          if (!record) {
            const started = await change(async (run, graph, at, tx) => {
              const node = graph.nodes.find(n => n.key === candidate.key);
              if (run.status !== 'running' || !sameCandidate(node, candidate) || limitReason(graph, activeNodes(graph), 'agent')) return;
              if (node.inputHash !== workHash(graph, plan, node) || !approved(run, graph, node)) {
                throw new Error('Graph Agent dispatch authority changed');
              }
              const turn = await prepareTurn(tx, run, invocation(run, graph, plan, node), at);
              node.deadline = turn.deadline;
              node.startedAt = node.lastProgressAt = at;
              delete node.warned;
              delete node.milestones;
              activity.delete(activityKey(node.key));
              // Keep the prior failure code pinned in the persisted recovery prompt.
              setStatus(run, graph, node, at, 'running', node.reason);
              return { turn: copy(turn), node: copy(node) };
            });
            if (!started) continue;
            agentTurns.set(started.node.key, started.turn);
            start(started.node, () => observeTurn(started.node, started.turn));
            dispatched = true;
            break;
          }
          const before = await snapshot(h);
          replay.signal.throwIfAborted();
          const currentGraph = graphState(before, position);
          const current = currentGraph.nodes.find(node => node.key === candidate.key);
          if (before.status !== 'running' || !sameCandidate(current, candidate) || limitReason(currentGraph, activeNodes(currentGraph), 'action')) continue;
          const refusal = dispatchRefusal(before, currentGraph, current);
          if (refusal) {
            await change((run, graph, at) => {
              const node = graph.nodes.find(node => node.key === candidate.key);
              if (sameCandidate(node, candidate)) revoke(run, graph, node, at, refusal);
            });
            dispatched = true;
            continue;
          }
          const queue = (reason: 'resource_wait' | 'coordination_busy') => change((run, graph, at) => {
            const node = graph.nodes.find(item => item.key === candidate.key);
            if (sameCandidate(node, candidate) && (reason !== 'coordination_busy' || node.queueReason !== 'resource_wait')) {
              recordQueue(run, graph, node, at, reason);
            }
          });
          let admission: ReturnType<Coordinator['acquire']>;
          try { admission = ledger!.acquire(record.key, before.id, record.claims); }
          catch (error) {
            if (!coordinationBusy(error)) throw error;
            await queue('coordination_busy');
            continue;
          }
          if (admission.status === 'queued') { await queue('resource_wait'); continue; }
          if (admission.status !== 'granted' || admission.authorization === null) throw new Error('Unexpected graph coordination grant');
          const started = await change((run, graph, at) => {
            const node = graph.nodes.find(n => n.key === candidate.key);
            if (run.status !== 'running' || !sameCandidate(node, candidate)) return;
            const refusal = dispatchRefusal(run, graph, node);
            if (refusal) {
              revoke(run, graph, node, at, refusal);
              return { revoked: true } as const;
            }
            if (limitReason(graph, activeNodes(graph), 'action')) throw new Error('Graph Action dispatch budget changed');
            // Even an immediate grant passed through ticket admission. Preserve the history event
            // without exposing a fictitious resource wait in the public snapshot.
            if (node.status !== 'queued' && !node.queueReason) setStatus(run, graph, node, at, 'queued', 'immediate_grant');
            node.action!.authorization = admission.authorization!;
            node.startedAt = node.lastProgressAt = at;
            node.deadline = at + plan.nodes.get(node.id)!.timeoutMs;
            setStatus(run, graph, node, at, 'running');
            graphEvent(run, graph, at, 'intent_committed', node);
            return { run: { id: run.id } as State, graph: copy(graph), node: copy(node) };
          });
          if (started && 'revoked' in started) { dispatched = true; continue; }
          if (started) { startAction(started.run, started.graph, started.node, true); dispatched = true; break; }
        }
        if (!dispatched) {
          await control.wait(generation, replay.signal, resourceDelay);
          resourceDelay = Math.min(resourceDelay * 2, 250);
        } else resourceDelay = 20;
      } else if (!next.changed) await control.wait(generation, replay.signal, next.poll ? 50 : pending.size ? 250 : undefined);
      // A promised callback enqueues exactly one completion; observe the wake generation before each scan.
    }
  } finally {
    // The workflow owner closes the Harness. All waiters are separately cancellable; no callback mutates the state.
    delete control.activateResponses;
    for (const { controller } of actionControllers.values()) controller.abort();
    pending.clear();
  }
}
