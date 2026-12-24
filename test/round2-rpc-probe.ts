import { appendFileSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import type { ExtensionAPI } from '@earendil-works/pi-coding-agent';
import { extension, initializeGraphCoordination, type Workflow } from '../src/index.ts';
import { coordinationAt, graphFlow, localAction, pass } from './graph-fixtures.ts';

export default function testProbe(pi: ExtensionAPI) {
  const home = dirname(process.env.TEST_OBSERVATION_PROBE!);
  const root = join(home, 'coordination');
  mkdirSync(root);
  const coordination = coordinationAt(root);
  initializeGraphCoordination(coordination);
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  const outer: Workflow = { name: 'outer-wait', version: 1, graphFormat: 1, async run(ctx) {
    await ctx.graph({ id: 'first', version: 1, generation: 1, nodes: [{ kind: 'reduce', id: 'done', reduce: () => 'OK', verify: pass }] });
    const given = await ctx.waitFor({ id: 'answer', kind: 'input', message: 'ROUND2_PRIVATE_PROMPT_\u001b[31m\u0007' });
    await ctx.conclude({ passed: given === 'ROUND2_PRIVATE_ANSWER', output: null });
  } };
  const live = graphFlow([{ id: 'active', kind: 'action', action: 'private:hold', input: 'ROUND2_PRIVATE_INPUT', verify: pass },
    { id: 'one', kind: 'wait', wait: 'input', message: 'first', verify: pass },
    { id: 'two', kind: 'wait', wait: 'input', message: 'second', verify: pass }
  ], {}, { hold: localAction(async () => {
    appendFileSync(join(home, 'calls.log'), 'entered\n');
    entered.resolve(); await release.promise; return 'OK';
  }) });
  extension({ directory: join(home, 'runs'), workflows: [outer, live], coordination })(pi);
  pi.registerCommand('probe-ready', { description: 'Local test barrier', async handler(_, ctx) {
    await entered.promise; ctx.ui.notify('entered barrier', 'info');
  } });
  pi.registerCommand('probe-release', { description: 'Local test barrier', async handler(_, ctx) {
    release.resolve(); ctx.ui.notify('released barrier', 'info');
  } });
}
