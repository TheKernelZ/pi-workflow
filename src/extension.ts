import { createHash } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { stripVTControlCharacters } from 'node:util';
import type { Models } from '@earendil-works/pi-ai';
import type { ExtensionAPI, ExtensionCommandContext } from '@earendil-works/pi-coding-agent';
import { graphWatchFinished, watchGraph } from './graph-watch.ts';
import { checked } from './paths.ts';
import type { Json, Model, Options, Run, State } from './types.ts';
import { Workflows } from './workflow.ts';

type Configuration = Pick<Options, 'workflows' | 'readOnlyTools' | 'resources' | 'resourceDirectory' | 'coordination' | 'graphLimits' | 'graphApproval'> & { directory?: string };
type Command = ExtensionCommandContext;

/** Pi owns provider selection and authentication. This bridge only supports chat turns. */
function bridge(ctx: Command): Models {
  const registry = ctx.modelRegistry;
  return {
    getModel(provider: string, id: string) {
      if (ctx.scopedModels.length && !ctx.scopedModels.some(({ model }) =>
        model.provider === provider && model.id === id)) return undefined;
      return registry.find(provider, id);
    },
    streamSimple: registry.streamSimple.bind(registry)
  } as unknown as Models;
}

async function projectDirectory(cwd: string) {
  const { getAgentDir } = await import('@earendil-works/pi-coding-agent');
  const scope = createHash('sha256').update(realpathSync(cwd)).digest('hex').slice(0, 24);
  const agent = resolve(getAgentDir());
  const directory = join(agent, 'workflows', scope);
  checked(dirname(agent), directory, 'directory', true);
  return directory;
}

function clean(text: string) {
  return stripVTControlCharacters(text).replace(/[\x00-\x09\x0b-\x1f\x7f-\x9f]/g, ' ');
}

function describe(run: State) {
  const lines = [run.workflow + ' ' + run.id + ' ' + run.status];
  for (const step of run.steps) lines.push(step.id + ': ' + step.status + (step.reason ? ' — ' + step.reason : ''));
  for (const d of run.decisions) lines.push(d.step + '#' + d.attempt + ' → ' + d.action + ' ' + d.reason);
  const finished = new Set(run.steps.map(s => s.id));
  const latest = new Map(run.turns.map(t => [t.key.split(':')[0], t]));
  for (const [id, turn] of latest) {
    if (!finished.has(id)) lines.push(turn.key + ' · ' + turn.agent + ' · ' + turn.model.modelId);
  }
  lines.push('turns: ' + run.turns.length);
  for (const action of run.actions ?? []) {
    lines.push('action ' + action.id + ' [' + action.action + ' v' + action.version + ']: ' + action.status +
      (action.reason ? ' — ' + action.reason : ''));
  }
  if (run.conclusion) lines.push('business acceptance: ' + (run.conclusion.passed ? 'passed' : 'failed'));
  const pending = run.waits?.find(item => item.key === run.waitingFor);
  if (pending) {
    lines.push('wait ' + pending.kind + ' ' + pending.id + ' key=' + pending.key + ': ' + pending.message);
    if (pending.actionKey) {
      const action = run.actions?.find(item => item.key === pending.actionKey);
      if (action) lines.push('approval input sha256=' + action.inputHash + ': ' + JSON.stringify(action.input));
    }
    if (!pending.response) {
      const op = pending.kind === 'approval' ? 'approve' : 'respond';
      lines.push('/workflow ' + op + ' ' + run.id + ' ' + pending.key + (op === 'respond' ? ' <JSON>' : ''));
      lines.push('/workflow reject ' + run.id + ' ' + pending.key + ' [原因]');
    }
    lines.push('/workflow resume ' + run.id + (pending.response ? '' : ' (答复后)'));
  }
  return clean(lines.join('\n'));
}

function result(state: State) {
  const outputs = state.steps.filter(s => s.status === 'verified').map(s => s.id + ': ' + s.text);
  if (state.conclusion) outputs.push('business ' + (state.conclusion.passed ? 'passed' : 'failed') + ': ' +
    JSON.stringify(state.conclusion.output, null, 2));
  for (const item of state.artifacts ?? []) outputs.push('/workflow artifact ' + state.id + ' ' + item.id);
  for (const item of state.evidence ?? []) outputs.push('evidence ' + item.id + ': ' + JSON.stringify(item.source));
  return clean(outputs.join('\n\n')) || describe(state);
}

function answer(payload: string) {
  try { return JSON.parse(payload) as Json; }
  catch { throw new Error('Expected a JSON reply'); }
}

export function extension(config: Configuration, discovery?: { aliases: readonly string[]; diagnostics: readonly string[] }) {
  return function register(pi: ExtensionAPI) {
    let engine: Promise<Workflows> | undefined;
    let model: Model | undefined;
    let generation = 0;
    let followed = new WeakMap<Run['done'], Set<string>>();
    const watches = new Map<string, () => void>();
    const unwatch = (id: string) => watches.get(id)?.();
    async function publicObservation(engine: Workflows, id: string, after?: number) {
      try { return await engine.observeGraph(id, after); }
      catch { throw new Error('Workflow observation unavailable'); }
    }
    const summary = (observation: NonNullable<Awaited<ReturnType<Workflows['observeGraph']>>>) => JSON.stringify({
      realtime: observation.realtime, gap: observation.gap, ...observation.snapshot
    });
    const usage = '/workflow start <名称> <目标>  ·  definitions  ·  list  ·  status|result|pause|resume <id>\n' +
      '/workflow artifact <id> <产物>  ·  respond <id> <key> <JSON>  ·  approve|reject <id> <key>\n' +
      '/workflow watch|unwatch|events <id> [afterSeq]  ·  cancel-node <id> <position> <generation> <node> <revision>';

    async function current(ctx: Command) {
      if (ctx.model) model = { provider: ctx.model.provider, modelId: ctx.model.id };
      const pending = engine ??= (async () => new Workflows({
        ...config, directory: config.directory ?? await projectDirectory(ctx.cwd),
        models: bridge(ctx),
        get model() {
          if (!model) throw new Error('Choose a Pi model first');
          return model;
        }
      }))();
      try { return await pending; }
      catch (error) {
        if (engine === pending) engine = undefined;
        throw error;
      }
    }

    async function start(name: string, goal: string, ctx: Command) {
      if (!goal || goal.length > 60000 || !ctx.model) throw new Error('Choose a model and specify a goal (1–60000 characters)');
      follow(await (await current(ctx)).start(name, goal), ctx);
    }

    function follow(run: Run, ctx: Command, starting = true) {
      const session = generation;
      ctx.ui.notify('workflow ' + run.id + (starting ? ' running' : ' resume requested'), 'info');
      // Repeated active resumes share the same completion; an actual restart has a new promise.
      let ids = followed.get(run.done);
      if (ids?.has(run.id)) return;
      if (!ids) followed.set(run.done, ids = new Set());
      ids.add(run.id);
      void run.done.then(state => {
        if (session !== generation || state.status === 'paused') return;
        if (state.format === 'graph-v1') {
          ctx.ui.notify('workflow ' + state.id + ' ' + state.status + '\n/workflow status ' + state.id,
            state.status === 'blocked' || state.status === 'interrupted' ? 'warning' : 'info');
          return;
        }
        ctx.ui.notify(describe(state) + '\n/workflow result ' + run.id,
          state.status === 'blocked' || state.status === 'interrupted' ? 'warning' : 'info');
      }).catch(error => {
        if (session === generation) ctx.ui.notify('workflow ' + run.id + ': ' +
          (run.format === 'graph-v1' ? 'Graph execution interrupted' : clean(String(error))), 'error');
      });
    }

    pi.registerCommand('workflow', {
      description: usage,
      async handler(args, ctx) {
        const [op, id, ...rest] = args.trim().split(/\s+/);
        if (!op || op === 'help') return ctx.ui.notify(usage, 'info');
        try {
          if (op === 'definitions' && !id) {
            const definitions = config.workflows.map(flow => flow.name + ' v' + flow.version);
            return ctx.ui.notify(clean([...definitions, ...(discovery?.diagnostics ?? [])].join('\n')) || 'No definitions', 'info');
          }
          if (!id && (op === 'list' || op === 'runs')) {
            const ids = (await current(ctx)).list();
            return ctx.ui.notify(ids.join('\n') || 'No workflow runs', 'info');
          }
          if (!id) throw new Error(usage);
          if (op === 'start') return await start(id, args.trim().replace(/^start\s+\S+\s*/, ''), ctx);
          const engine = await current(ctx);
          const [key] = rest;
          if (op === 'events' && rest.length <= 1) {
            const seen = await publicObservation(engine, id, key === undefined ? undefined : Number(key));
            if (!seen) throw new Error('Not a graph workflow');
            return ctx.ui.notify(JSON.stringify(seen), 'info');
          }
          if (op === 'unwatch' && !rest.length) {
            unwatch(id);
            return ctx.ui.notify('Graph watch stopped', 'info');
          }
          if (op === 'watch' && !rest.length) {
            const first = await publicObservation(engine, id);
            if (!first) throw new Error('Not a graph workflow');
            unwatch(id);
            if (!graphWatchFinished(first)) {
              const stop = watchGraph(first, cursor => publicObservation(engine, id, cursor), seen => ctx.ui.notify(summary(seen), 'info'),
                () => { if (watches.get(id) === stop) watches.delete(id); });
              watches.set(id, stop);
            }
            return ctx.ui.notify(summary(first), 'info');
          }
          if (op === 'cancel-node' && rest.length === 4) {
            const [position, generation, node, revision] = rest;
            if (![position, generation, revision].every(value => /^\d+$/.test(value))) throw new Error(usage);
            await engine.cancelNode(id, { position: Number(position), generation: Number(generation), node, revision: Number(revision) });
            return ctx.ui.notify('Graph cancellation recorded', 'info');
          }
          if (key && (op === 'respond' || op === 'approve' || op === 'reject')) {
            const payload = args.trim().replace(/^\S+\s+\S+\s+\S+\s*/, '');
            if (op === 'approve' && payload) throw new Error(usage);
            const state = await engine.respond(id, key, op === 'respond' ? { type: 'answer', value: answer(payload) } :
              op === 'approve' ? { type: 'approve' } : { type: 'reject', reason: payload || undefined });
            return ctx.ui.notify('Response recorded; explicit resume required' +
              (state.format === 'graph-v1' ? '' : '\n' + describe(state)), 'info');
          }
          if (op === 'artifact' && rest.length === 1) {
            const item = (await engine.status(id)).artifacts?.find(item => item.id === key);
            if (!item) throw new Error('Unknown artifact: ' + key);
            return ctx.ui.notify(clean(item.id + ': ' + JSON.stringify(item.data, null, 2)), 'info');
          }
          if (rest.length) throw new Error(usage);
          if (op === 'resume') return follow(await engine.resume(id), ctx, false);
          if (op === 'pause') {
            const state = await engine.pause(id);
            return ctx.ui.notify(state.format === 'graph-v1' ? state.id + ' ' + state.status : describe(state), 'info');
          }
          if (op === 'status') {
            const seen = await publicObservation(engine, id);
            return ctx.ui.notify(seen ? summary(seen) : describe(await engine.status(id)), 'info');
          }
          if (op === 'result') return ctx.ui.notify(result(await engine.status(id)), 'info');
          throw new Error(usage);
        } catch (error) {
          ctx.ui.notify(clean(String(error)), 'error');
        }
      }
    });
    for (const name of discovery?.aliases ?? []) {
      pi.registerCommand(name, {
        description: 'Start workflow ' + name,
        async handler(args, ctx) {
          try { await start(name, args.trim(), ctx); }
          catch (error) { ctx.ui.notify(clean(String(error)), 'error'); }
        }
      });
    }
    pi.on('session_shutdown', async () => {
      generation++;
      followed = new WeakMap();
      for (const id of watches.keys()) unwatch(id);
      const previous = engine;
      engine = undefined;
      model = undefined;
      await (await previous)?.close();
    });
  };
}
