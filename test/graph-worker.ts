import { appendFileSync, existsSync, readFileSync, writeSync } from 'node:fs';
import { Harness } from '@earendil-works/pi-durable';
import { Coordinator } from '../src/coordination.ts';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { Workflows, type GraphActionBinding, type GraphActionReceipt, type GraphCoordination, type GraphIsolationProof, type ResourceClaim, type State, type Workflow } from '../src/index.ts';
import { waitingPair } from './graph-fixtures.ts';
import { agent, reply, scripted } from './support.ts';

export function coordination(directory: string): GraphCoordination {
  return { directory, domain: 'offline', version: 1, resources: { physical: {}, independent: {}, A: {}, B: {}, C: {}, pool: { capacity: 2 } },
    verifyCleared(input) { return readExternalProof(directory, input); },
    resolve: claim => {
      const [, key = claim.key] = claim.key.split(':');
      return key.startsWith('alias') ? 'physical' : key;
    } };
}

export function branches(drift = '', root?: string, chain = false, firstVerified = false): Workflow {
  const write = root ? publication(root).resources!.actions!.write : undefined;
  return { name: 'branches', graphFormat: 1, version: drift === 'definition-version' ? 2 : 1,
    resourceDirectory: root,
    uses: root ? { roles: ['private:second'], actions: ['private:write'] } : undefined,
    resources: write ? { actions: { write: { ...write, version: drift === 'action-version' ? 2 : 1 } },
      roles: { second: { markdown: true, model: { provider: 'faux', modelId: 'faux-2' } } } } : undefined,
    async run(ctx) {
    if (chain) await ctx.run({ id: 'legacy', agent, prompt: 'legacy-prefix', verify: value => value === 'OK' });
    await ctx.set('prefix', 1);
    if (drift === 'position') await ctx.set('extra', 2);
    const result = await ctx.graph({ id: 'reopen', version: 1, generation: 1, input: drift === 'input' ? 2 : 1,
      limits: drift === 'budget' ? { total: 1 } : undefined,
      nodes: [...['A', 'B'].map(id => ({ id, kind: 'agent' as const,
        agent: id === 'B' ? (drift === 'role' ? { ...agent, instructions: 'changed' } : root ? 'private:second' as const : agent) : agent,
        prompt: 'branch-' + id, needs: firstVerified && id === 'B' ? ['A'] : [], verify: (value: unknown) => value === 'OK' })),
        ...(root ? [{ id: 'publish', kind: 'action' as const, action: 'private:write' as const,
          needs: ['A', 'B'], input: 'independent', verify: (value: unknown) => value === 'proof' }] : [])] });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
}

function readExternalProof(root: string, proof: GraphIsolationProof) {
  const file = join(root, 'external.sqlite');
  if (!existsSync(file)) return false;
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    const row = db.prepare('SELECT owner,authorization,state,proof FROM external WHERE key=?').get(proof.key);
    return row?.state === 'stopped' && row.owner === proof.owner && row.authorization === proof.authorization && row.proof === proof.proof;
  } finally { db.close(); }
}

function releaseFor(key: string) {
  return new Promise<void>(resolve => {
    function release(message: { key?: string }) {
      if (message.key && message.key !== key) return;
      process.off('message', release);
      resolve();
    }
    process.on('message', release);
  });
}

export function publication(root: string, mode = 'continue'): Workflow {
  const effect = join(root, 'effects.jsonl');
  function receipt(input: GraphActionBinding, safe: boolean): GraphActionReceipt {
    const { key, authorization, runId, position, generation, node, attempt, inputHash, targetHash } = input;
    return { key, authorization, runId, position, generation, node, attempt, inputHash, targetHash, safe, output: 'proof' };
  }
  return { name: 'locked', graphFormat: 1, version: 1, uses: { actions: ['private:write'] }, resources: { actions: { write: {
    version: 1, async execute() { throw new Error('legacy executor forbidden'); }, async reconcile() { return { status: 'unknown' }; },
    graph: {
      claims(input) {
        const [method, key] = String(input).includes(':') ? String(input).split(':') : ['write', String(input)];
        const access: ResourceClaim['mode'] = method === 'read' || method === 'pool' ? method : 'write';
        return key.split('+').map(key => ({ key, mode: access }));
      },
      async execute(ctx) {
        if (!ctx.authorized()) throw new Error('no fence');
        appendFileSync(effect, JSON.stringify({ type: 'execute', key: ctx.key }) + '\n');
        appendFileSync(effect, JSON.stringify({ type: 'effect', key: ctx.key }) + '\n');
        process.send?.({ type: 'effect', key: ctx.key });
        if (mode === 'hold' || mode === 'remote') await releaseFor(ctx.key);
        appendFileSync(effect, JSON.stringify({ type: 'return', key: ctx.key }) + '\n');
        return receipt(ctx, true);
      },
      async reconcile(ctx) {
        appendFileSync(effect, JSON.stringify({ type: 'reconcile', key: ctx.key }) + '\n');
        const seen = existsSync(effect) && readFileSync(effect, 'utf8').trim().split('\n').map(line => JSON.parse(line))
          .some(item => item.type === 'effect' && item.key === ctx.key);
        const stopped = mode !== 'remote' || readExternalProof(root, { key: ctx.key, owner: ctx.runId,
          claims: [], authorization: ctx.authorization, proof: 'external-stopped' });
        return seen && stopped ? receipt(ctx, true) : undefined;
      },
      verifyReceipt: value => value.output === 'proof' && typeof value.targetHash === 'string'
    }
  } } }, async run(ctx) {
    const result = await ctx.graph({ id: 'write', version: 1, generation: 1, input: ctx.goal, nodes: [
      { id: 'write', kind: 'action', action: 'private:write', input: ctx.goal, verify: value => value === 'proof' }
    ] });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
}

export function poolRun(root: string, quota: number): Workflow {
  const flow = publication(root, 'hold');
  return { ...flow, async run(ctx) {
    const result = await ctx.graph({ id: 'pool', version: 1, generation: 1, limits: { total: quota, action: quota }, nodes:
      ['first', 'second'].map(id => ({ id, kind: 'action', action: 'private:write', input: 'pool:pool', verify: value => value === 'proof' })) });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
}

function boundary(key: string, runId: string): never {
  writeSync(1, JSON.stringify({ type: key, key: runId }) + '\n');
  // Only in the test child at a verified persistent boundary. Parent drives SIGKILL and joins exit.
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0);
  throw new Error('Crash barrier was unexpectedly released');
}

function blockAt(window: string) {
  const open = Harness.open;
  Harness.open = async (...args) => {
    const h = await open(...args);
    let seq = 0;
    let run: State | undefined;
    h.subscribeCommits(commit => {
      for (const change of commit.changes) if (change.type === 'document' && change.record.kind === 'workflow.run') {
        const current = change.value?.run as State | undefined;
        if (!current) continue;
        run = current;
        for (const event of run.graphEvents ?? []) {
          if (event.seq <= seq) continue;
          if ((window === 'intent' && event.type === 'intent_committed') ||
            (window === 'receipt' && event.type === 'receipt_committed') ||
            (window === 'verified' && event.node === 'write' && event.type === 'verified') ||
            (window === 'B-last-decision' && event.node === 'B' && event.type === 'ready' && event.attempt === 2)) {
            boundary(window, run.id);
          }
        }
        seq = run.graphSeq ?? 0;
      }
      if (window === 'B-answered' && run) {
        const child = run.turns.find(item => item.graph?.node === 'B');
        if (child && commit.changes.some(change => change.type === 'submission' && change.value.status === 'done' &&
          change.value.conversationId === child.conversation && change.value.requestId === 'turn:' + child.task)) boundary(window, run.id);
      }
    });
    return h;
  };
  if (window === 'prepared' || window === 'grant') {
    const acquire = Coordinator.prototype.acquire;
    Coordinator.prototype.acquire = function (...args) {
      // An immediate grant records 'queued' in the intent commit. Stop before touching the ledger.
      if (window === 'prepared') boundary(window, args[1]);
      const entry = acquire.apply(this, args);
      if (entry.status === 'granted') boundary(window, args[1]);
      return entry;
    };
  }
  if (window === 'release') {
    const finish = Coordinator.prototype.finish;
    Coordinator.prototype.finish = function (...args) {
      finish.apply(this, args);
      if (args[4]) boundary(window, args[1]);
    };
  }
}

export function retryAfterSibling(timeoutMs = 300_000): Workflow {
  return { name: 'sibling-retry', graphFormat: 1, version: 1, async run(ctx) {
    const result = await ctx.graph({ id: 'sibling', version: 1, generation: 1, nodes: [
      { id: 'A', kind: 'agent', agent, prompt: 'branch-A', verify: value => value === 'OK' },
      { id: 'B', kind: 'agent', agent, needs: ['A'], prompt: 'branch-B', timeoutMs, verify: value => value === 'OK',
        recovery: { maxRetries: 1, analysis: agent, coordinator: agent } }
    ] });
    await ctx.conclude({ passed: result.passed, output: null });
  } };
}

if (import.meta.main) {
  const [directory, variant, root, target] = process.argv.slice(2);
  if (['prepared', 'grant', 'intent', 'receipt', 'release', 'verified', 'B-answered', 'B-last-decision'].includes(variant)) blockAt(variant);
  if (variant === 'legacy-occupied') {
    const { Workflows: HistoricalWorkflows } = await import(join(target, 'src', 'index.ts')) as { Workflows: typeof Workflows };
    const asset = new DatabaseSync(join(root, 'fixture-device.sqlite'));
    const legacy: Workflow = { name: 'legacy-device', version: 1, uses: { actions: ['private:write'] },
      resources: { actions: { write: { version: 1,
        async execute({ input, key }) {
          asset.prepare('INSERT INTO held VALUES (?, ?, ?)').run(String(input), process.pid, key);
          asset.prepare('INSERT INTO history VALUES (?, ?)').run('legacy-enter', key);
          process.send?.({ type: 'legacy-held', key });
          await releaseFor(key);
          asset.prepare('DELETE FROM held WHERE key=?').run(key);
          asset.prepare('INSERT INTO history VALUES (?, ?)').run('legacy-release', key);
          return 'old completed';
        }, async reconcile() { return { status: 'unknown' }; }
      } } }, async run(ctx) {
        const result = await ctx.action({ id: 'device', action: 'private:write', input: 'fixture-device' });
        if (result.output !== 'old completed') throw new Error('Old Action failed');
      } };
    const old = new HistoricalWorkflows({ ...scripted(), directory, workflows: [legacy] });
    const run = await old.start(legacy.name, 'local simulator');
    process.send?.({ type: 'legacy-run', key: run.id });
    if ((await run.done).status !== 'completed') throw new Error('Old workflow did not finish');
    asset.close(); process.disconnect?.();
  } else if (variant === 'ledger-busy' || variant === 'ledger-busy-clear') {
    const db = new DatabaseSync(join(root, 'coordination-v1.sqlite'), { timeout: 250 });
    db.exec('BEGIN IMMEDIATE');
    process.send?.({ type: 'locked', key: 'write-transaction' });
    await releaseFor('write-transaction');
    if (variant === 'ledger-busy-clear') await sleep(75);
    db.exec('ROLLBACK'); db.close();
    process.send?.({ type: 'released', key: 'write-transaction' }); process.disconnect?.();
  } else if (variant === 'independent-external') {
    const db = new DatabaseSync(join(root, 'external.sqlite'));
    const { key, owner, authorization } = JSON.parse(target) as { key: string; owner: string; authorization: number };
    db.exec(`CREATE TABLE external (key TEXT PRIMARY KEY, owner TEXT NOT NULL, authorization INTEGER NOT NULL,
      state TEXT NOT NULL, proof TEXT) STRICT;`);
    db.prepare("INSERT INTO external VALUES (?,?,?,'live',NULL)").run(key, owner, authorization);
    process.send?.({ type: 'remote-live', key });
    await releaseFor(key);
    db.prepare("UPDATE external SET state='stopped',proof='external-stopped' WHERE key=? AND authorization=?").run(key, authorization);
    db.close();
    const line = JSON.stringify({ type: 'external-stopped', key });
    appendFileSync(join(root, 'effects.jsonl'), line + '\n');
    process.send?.({ type: 'remote-stopped', key }); process.disconnect?.();
  } else if (['B-answered', 'B-last-decision', 'B-offline'].includes(variant)) {
    const script = variant === 'B-answered' ? scripted(reply('OK'), reply('OK')) : variant === 'B-last-decision' ?
      scripted(reply('OK'), reply('bad'), reply('summary'), reply('{"action":"retry"}')) : scripted(reply('OK'), async (_ctx, options) => {
        process.send?.({ type: 'entered', key: 'B' });
        await new Promise<void>(resolve => options?.signal?.addEventListener('abort', () => resolve(), { once: true }));
        return reply('bad');
      });
    const flow = retryAfterSibling(variant === 'B-offline' ? 240_000 : undefined);
    const engine = new Workflows({ ...script, directory, workflows: [flow], now: variant === 'B-offline' ? () => 1_800_000 : undefined });
    const run = await engine.start(flow.name, 'test');
    process.send?.({ type: 'run', key: run.id });
    await run.done;
  } else if (variant === 'respond') {
    const flow = waitingPair();
    const script = scripted();
    const engine = new Workflows({ ...script, directory, workflows: [flow] });
    const saved = await engine.respond(root, target, { type: 'answer', value: 'first' });
    process.send?.({ type: 'response', key: saved.status + ':' + script.faux.state.callCount });
    process.disconnect?.();
  } else if (['models', 'chain', 'sibling'].includes(variant)) {
    const runProvider = async (value: unknown, options?: { signal?: AbortSignal }) => {
      const text = JSON.stringify(value);
      if (text.includes('legacy-prefix')) return reply('OK');
      const key = text.includes('branch-A') ? 'A' : 'B';
      process.send?.({ type: 'entered', key });
      if (variant === 'sibling' && key === 'A') return reply('OK');
      await new Promise<void>(resolve => options?.signal?.addEventListener('abort', () => resolve(), { once: true }));
      return reply('OK');
    };
    const engine = new Workflows({ ...scripted(runProvider, runProvider, runProvider), directory,
      workflows: [branches('', root || undefined, variant === 'chain', variant === 'sibling')], coordination: root ? coordination(root) : undefined });
    const run = await engine.start('branches', 'resume test');
    process.send?.({ type: 'run', key: run.id });
    await run.done;
  } else {
    const flow = variant === 'pool' ? poolRun(root, Number(target)) : publication(root, variant);
    const engine = new Workflows({ ...scripted(), directory, coordination: coordination(root), workflows: [flow],
      ...(variant === 'remote' ? { now: () => 1_800_000 } : {}) });
    const run = await engine.start('locked', target);
    process.send?.({ type: 'run', key: run.id });
    if (variant === 'cancel-queued') process.once('message', async () => {
      const state = await engine.status(run.id);
      const graph = state.graphs![0], action = graph.nodes[0];
      await engine.cancelNode(run.id, { position: graph.position, generation: graph.generation, node: action.key, revision: action.revision });
    });
    const result = await run.done;
    process.send?.({ type: 'done', key: result.status });
    process.disconnect?.();
  }
}
