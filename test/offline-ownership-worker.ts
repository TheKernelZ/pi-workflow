import { once } from 'node:events';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { Workflows, type Workflow } from '../src/index.ts';
import { OfflineTarget, offlineOwnership } from '../examples/offline/support.ts';
import { scripted } from './support.ts';

export const routeCoordination = (directory: string) => ({ directory, domain: 'offline-routing', version: 1,
  resources: { dispatch: {} }, resolve: ({ key }: { key: string }) => key });
if (import.meta.main) {
  const [root, entry, caller] = process.argv.slice(2);
  const registry = new DatabaseSync(join(root, 'routes.sqlite'), { timeout: 500 });
  const routes = offlineOwnership(registry);
  const go = once(process, 'message');
  process.send?.({ type: 'ready' }); await go;
  const route = routes.assign('DX', caller);
  process.send?.({ type: 'assignment', ...route });
  if (routes.claimDispatch('DX', caller, 'graph-v1', route.run)) {
    if (route.engine !== 'graph-v1') throw new Error('Wrong entry for this fixture');
    const external = new OfflineTarget(join(root, 'dispatch.sqlite'));
    const f: Workflow = { name: 'routed', version: 1, graphFormat: 1, uses: { actions: ['private:dispatch'] },
      resources: { actions: { dispatch: external.action('dispatch', input => ({ caller: input, owner: route.run, entry })) } }, async run(ctx) {
        const graph = await ctx.graph({ id: 'route', version: 1, generation: 1, nodes: [{ id: 'dispatch', kind: 'action',
          input: caller, action: 'private:dispatch', verify: value => !!value && typeof value === 'object' && !Array.isArray(value) && value.owner === route.run }] });
        await ctx.conclude({ passed: graph.passed, output: graph.nodes[0].output ?? null });
      } };
    const w = new Workflows({ ...scripted(), directory: join(root, 'run-' + entry), workflows: [f], coordination: routeCoordination(root) });
    const run = await w.start(f.name, 'local dispatch'); routes.bindDispatch(route.run, run.id); const result = await run.done;
    if (result.status !== 'completed') throw new Error('Simulated dispatch did not finish');
    process.send?.({ type: 'completed', id: run.id, proof: result.graphs![0].nodes[0].evidence!.digest });
    external.close();
  }
  registry.close(); process.disconnect?.();
}
