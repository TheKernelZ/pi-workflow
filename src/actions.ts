import { boundedText, copy, json, key, signature, timeout } from './data.ts';
import { parked, type Replay } from './replay.ts';
import type { ResolvedResources } from './resources.ts';
import type { ActionContext, ActionRecord, ActionRequest, ActionResult, Json, State, WaitRecord, WaitRequest, WaitResponse } from './types.ts';

function requestKey(run: State, operation: string, position: number, digest: string) {
  return signature([run.id, run.workflow, run.version, run.fingerprint ?? '', operation, position, digest]);
}

function wait(run: State, record: WaitRecord) {
  run.waits ??= [];
  let existing = run.waits.find(item => item.id === record.id);
  if (existing && existing.key !== record.key) throw new Error('Duplicate wait: ' + record.id);
  if (!existing) {
    run.waits.push(record);
    existing = record;
  }
  const response = copy(existing.response);
  if (!response) {
    run.waitingFor = existing.key;
    run.status = 'waiting';
  } else if (response.type === 'reject') run.status = 'blocked';
  return response;
}

export function responseFor(input: WaitResponse): WaitResponse {
  if (input?.type === 'answer') return { type: 'answer', value: json(input.value) };
  if (input?.type === 'approve') return { type: 'approve' };
  if (input?.type === 'reject') return input.reason === undefined ? { type: 'reject' } :
    { type: 'reject', reason: boundedText(input.reason, 1000, 'rejection reason') };
  throw new Error('Invalid wait response');
}

export function respond(run: State, key: string, response: WaitResponse) {
  const pending = run.waits?.find(item => item.key === key);
  if (!pending) throw new Error('Unknown wait key');
  if (pending.response) {
    if (signature(pending.response) !== signature(response)) throw new Error('Conflicting response for wait key');
    return;
  }
  if (run.status !== 'waiting' || run.waitingFor !== key) throw new Error('Wait key is not active');
  if (response.type !== 'reject' && (pending.kind === 'approval') !== (response.type === 'approve')) {
    throw new Error('Response does not match the wait kind');
  }
  pending.response = response;
}

class ActionTimeout extends Error {}

async function bounded<T>(parent: AbortSignal, ms: number, work: (signal: AbortSignal) => Promise<T>) {
  parent.throwIfAborted();
  const controller = new AbortController();
  const suspend = () => controller.abort(parent.reason);
  parent.addEventListener('abort', suspend, { once: true });
  const interrupt = Promise.withResolvers<never>();
  controller.signal.addEventListener('abort', () => interrupt.reject(controller.signal.reason), { once: true });
  const timer = setTimeout(() => controller.abort(new ActionTimeout('Action timeout')), ms);
  try {
    return await Promise.race([interrupt.promise, Promise.resolve().then(() => {
      controller.signal.throwIfAborted();
      return work(controller.signal);
    })]);
  } finally {
    clearTimeout(timer);
    parent.removeEventListener('abort', suspend);
  }
}

export function actions(replay: Replay, resources: ResolvedResources) {
  return {
    waitFor(request: WaitRequest) {
      const id = key(request.id);
      const kind = request.kind;
      if (kind !== 'input' && kind !== 'event') throw new Error('Invalid wait kind');
      const message = boundedText(request.message, 2000, 'wait message');
      const digest = signature([kind, message]);
      return replay.effect('wait', id, digest, async position => {
        const response = await replay.change(run => wait(run, {
          id, kind, message, key: requestKey(run, 'wait:' + id, position, digest)
        }));
        if (response?.type !== 'answer') throw parked;
        return response.value;
      });
    },
    action(request: ActionRequest): Promise<ActionResult> {
      if (replay.initial.format === 'graph-v1') throw new Error('Use a coordinated graph Action in graph-format workflows');
      const id = key(request.id);
      const ref = request.action;
      const action = resources.action(ref);
      const { version, requiresApproval, validate } = action;
      const input = json(request.input);
      if (validate && validate(copy(input)) !== true) throw new Error('Invalid Action input: ' + ref);
      if (requiresApproval && !request.approval) throw new Error('Action requires explicit approval: ' + ref);
      const approval = request.approval && boundedText(request.approval.message, 2000, 'approval message');
      const inputHash = signature(input);
      const digest = signature({ ref, version, inputHash, approval });
      const ms = timeout(action.timeoutMs ?? 30000);
      return replay.effect('action', id, digest, async position => {
        const prepared = await replay.change(run => {
          const key = requestKey(run, 'action:' + id, position, digest);
          run.actions ??= [];
          let record = run.actions.find(item => item.id === id);
          if (record && record.key !== key) throw new Error('Duplicate Action: ' + id);
          if (run.graphs?.some(graph => !graph.complete && position < graph.position) && record?.status !== 'completed') {
            throw new Error('Incomplete Action before active graph');
          }
          if (record && record.status !== 'approval') return { record: copy(record), fresh: false };
          if (!record) {
            run.actions.push({ id, action: ref, version, key, input, inputHash, status: 'approval' });
            record = run.actions[run.actions.length - 1];
          }
          if (approval) {
            const response = wait(run, { id, kind: 'approval', message: approval,
              key: signature(['approval', key]), actionKey: key });
            if (response?.type !== 'approve') {
              if (response?.type === 'reject') {
                record.status = 'rejected';
                record.reason = response.reason ?? 'Approval rejected';
              }
              return { record: copy(record), fresh: false };
            }
          }
          // This commit is the first durable intent. An existing intent can only be reconciled.
          record.status = 'intent';
          return { record: copy(record), fresh: true };
        });
        const { record, fresh } = prepared;
        if (record.status === 'completed') return { key: record.key, output: record.output! };
        if (record.status !== 'intent') throw parked;
        const context = (signal: AbortSignal): ActionContext => ({ runId: replay.initial.id, key: record.key, input: copy(record.input), signal });
        const update = (change: (stored: ActionRecord, run: State) => void) => replay.change(run => {
          const stored = run.actions!.find(item => item.key === record.key)!;
          if (stored.status !== 'intent') throw new Error('Action intent lost: ' + id);
          change(stored, run);
        });
        let output: Json | undefined;
        let reason: string | undefined;
        try {
          if (fresh) output = json(await bounded(replay.signal, ms, signal => action.execute(context(signal))));
          else {
            const result = await bounded(replay.signal, ms, signal => action.reconcile(context(signal)));
            if (result?.status === 'completed') output = json(result.output);
            else reason = result?.status === 'unknown' && typeof result.reason === 'string' ?
              result.reason.slice(0, 1000) || 'Unknown Action outcome' : 'Unknown Action outcome';
          }
        } catch (error) {
          replay.signal.throwIfAborted();
          reason = error instanceof ActionTimeout ? error.message : fresh ? 'Action execution failed' : 'Action reconciliation failed';
        }
        if (output === undefined) {
          await update((stored, run) => {
            stored.reason = fresh ? reason + '; reconcile on explicit resume' : reason ?? 'Unknown Action outcome';
            if (!fresh) stored.status = 'unknown';
            run.status = fresh ? 'interrupted' : 'blocked';
          });
          throw parked;
        }
        await update(stored => {
          stored.status = 'completed';
          stored.output = output;
          delete stored.reason;
        });
        return { key: record.key, output };
      });
    }
  };
}
