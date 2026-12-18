import { createHash } from 'node:crypto';
import { realpathSync } from 'node:fs';
import { join } from 'node:path';
import { stripVTControlCharacters } from 'node:util';
import type { Models } from '@earendil-works/pi-ai';
import type { ExtensionAPI, ExtensionCommandContext } from '@earendil-works/pi-coding-agent';
import type { Model, Options, Run, State } from './types.ts';
import { Workflows } from './workflow.ts';

type Configuration = Pick<Options, 'workflows' | 'readOnlyTools'> & { directory?: string };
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
  return join(getAgentDir(), 'workflows', scope);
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
  return clean(lines.join('\n'));
}

export function extension(config: Configuration) {
  return function register(pi: ExtensionAPI) {
    let engine: Workflows | undefined;
    let model: Model | undefined;
    let disposed = false;
    const names = config.workflows.map(w => w.name).join('|');
    const usage = '/workflow start <' + names + '> <目标>  ·  list  ·  status|result|pause|resume <id>';

    function follow(run: Run, ctx: Command) {
      ctx.ui.notify('workflow ' + run.id + ' running', 'info');
      void run.done.then(state => {
        if (disposed || state.status === 'paused') return;
        ctx.ui.notify(describe(state) + '\n/workflow result ' + run.id,
          state.status === 'blocked' ? 'warning' : 'info');
      }).catch(error => {
        if (!disposed) ctx.ui.notify('workflow ' + run.id + ': ' + clean(String(error)), 'error');
      });
    }

    pi.registerCommand('workflow', {
      description: usage,
      async handler(args, ctx) {
        const [op, id, ...rest] = args.trim().split(/\s+/);
        if (!op || op === 'help') return ctx.ui.notify(usage, 'info');
        try {
          if (ctx.model) model = { provider: ctx.model.provider, modelId: ctx.model.id };
          engine ??= new Workflows({
            ...config, directory: config.directory ?? await projectDirectory(ctx.cwd),
            models: bridge(ctx),
            get model() {
              if (!model) throw new Error('Choose a Pi model first');
              return model;
            }
          });
          if (op === 'list') {
            const ids = engine.list();
            return ctx.ui.notify(ids.join('\n') || 'No workflows', 'info');
          }
          if (!id) throw new Error(usage);
          if (op === 'start') {
            const goal = args.trim().replace(/^start\s+\S+\s*/, '');
            if (!goal || goal.length > 60000 || !ctx.model) throw new Error('Choose a model and specify a goal (1–60000 characters)');
            return follow(await engine.start(id, goal), ctx);
          }
          if (rest.length) throw new Error(usage);
          if (op === 'resume') return follow(await engine.resume(id), ctx);
          if (op === 'pause') return ctx.ui.notify(describe(await engine.pause(id)), 'info');
          if (op === 'status') return ctx.ui.notify(describe(await engine.status(id)), 'info');
          if (op === 'result') {
            const state = await engine.status(id);
            const outputs = state.steps.filter(s => s.status === 'verified').map(s => s.id + ': ' + s.text);
            return ctx.ui.notify(clean(outputs.join('\n\n')) || describe(state), 'info');
          }
          throw new Error(usage);
        } catch (error) {
          ctx.ui.notify(clean(String(error)), 'error');
        }
      }
    });
    pi.on('session_shutdown', async () => {
      disposed = true;
      await engine?.close();
    });
  };
}
