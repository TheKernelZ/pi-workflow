import type { Action, GraphActionBinding, GraphActionContext, GraphActionReceipt, GraphCoordination, GraphDefinition, GraphNode, Json, Workflow } from '../src/index.ts';

export const pass = (value: Json) => value === 'OK';
export const coordinationAt = (directory: string): GraphCoordination => ({ directory, domain: 'local-test', version: 1,
  resources: { one: {}, two: {}, three: {}, four: {}, five: {}, pool: { capacity: 2 } }, resolve: claim => claim.key });

export function localAction(execute: (ctx: GraphActionContext) => Json | Promise<Json>, target = 'one',
  settings: { approval?: boolean; validate?: (input: Json) => boolean; timeout?: number;
    reconcile?: (ctx: GraphActionContext) => Promise<GraphActionReceipt | undefined>;
    milestone?: (value: Json) => boolean; claims?: NonNullable<Action['graph']>['claims'] } = {}): Action {
  const trusted = new Map<string, GraphActionReceipt>();
  return { version: 1, requiresApproval: settings.approval, validate: settings.validate, timeoutMs: settings.timeout,
    async execute() { throw new Error('legacy not allowed'); }, async reconcile() { return { status: 'unknown' }; },
    graph: { claims: settings.claims ?? (() => [{ key: target, mode: 'write' }]),
      async execute(ctx) {
        if (!ctx.authorized()) throw new Error('fence rejected');
        const receipt = bindReceipt(ctx, await execute(ctx));
        trusted.set(ctx.key, receipt);
        return receipt;
      },
      reconcile: settings.reconcile ?? (async ctx => trusted.get(ctx.key)),
      verifyReceipt: receipt => trusted.get(receipt.key) === undefined ? false :
        JSON.stringify(Object.entries(trusted.get(receipt.key)!).sort()) === JSON.stringify(Object.entries(receipt).sort()),
      verifyMilestone: settings.milestone
    } };
}
export function bindReceipt(binding: GraphActionBinding, output: Json): GraphActionReceipt {
  const { key, authorization, runId, position, generation, node, attempt, inputHash, targetHash } = binding;
  return { key, authorization, runId, position, generation, node, attempt, inputHash, targetHash, safe: true, output };
}
export function graphFlow(nodes: readonly GraphNode[], extra: Partial<GraphDefinition> = {},
  actions: Record<string, Action> = {}): Workflow {
  return { name: 'matrix-graph', version: 1, graphFormat: 1,
    resources: { actions }, uses: { actions: Object.keys(actions).map(id => `private:${id}` as const) },
    async run(ctx) {
      const result = await ctx.graph({ id: 'graph', generation: 1, version: 1, nodes, ...extra });
      await ctx.conclude({ passed: result.passed, output: null });
    } };
}

export function waitingPair() {
  return graphFlow([{ id: 'one', kind: 'wait', wait: 'input', message: 'first input', verify: value => value === 'first' },
    { id: 'two', kind: 'wait', wait: 'event', message: 'second input', verify: value => value === 'second' }]);
}
