import { appendFileSync, mkdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { Type } from '@earendil-works/pi-ai';
import type { ExtensionAPI } from '@earendil-works/pi-coding-agent';
import { defineTool } from '@earendil-works/pi-durable';
import { extension, initializeGraphCoordination, type Action, type GraphActionReceipt, type GraphNode, type Workflow } from '../src/index.ts';

/** Only loaded by explicit offline Pi RPC tests. Trace records observations, never the raw fixture payload. */
export default function graphProbe(pi: ExtensionAPI) {
  const probe = JSON.parse(readFileSync(process.env.TEST_OBSERVATION_PROBE!, 'utf8')) as {
    part: string; marker: string; trace: string; directory: string; forbiddenPath: string;
  };
  const note = (text: string) => appendFileSync(probe.trace, text + '\n');
  const agent = { name: 'probe', instructions: 'Read only fixture data.', tools: probe.part === 'tool-input' ? ['lookup'] : [] };
  const tool = defineTool({ name: 'lookup', description: 'Read fixture', parameters: Type.Object({ payload: Type.String() }), replay: 'safe',
    async execute(input) {
      if (input.payload !== probe.marker) throw new Error('Wrong fixture payload');
      note('tool payload seen');
      return { output: [{ type: 'text', text: 'fixture tool output' }] };
    } });
  let receipt: GraphActionReceipt | undefined;
  const write: Action = { version: 1, requiresApproval: true,
    async execute() { throw new Error('Probe only runs as a graph Action'); },
    async reconcile() { return { status: 'unknown' }; },
    graph: { claims: () => [{ key: 'probe', mode: 'write' }],
      async execute({ key, runId, position, generation, node, attempt, inputHash, authorization, targetHash, input, authorized }) {
        if (!authorized() || input !== probe.marker) throw new Error('Unapproved or incorrect probe input');
        note('approval seen');
        return receipt = { key, runId, position, generation, node, attempt, inputHash, authorization, targetHash,
          safe: true, output: 'fixture-ok' };
      },
      async reconcile(ctx) { return receipt?.key === ctx.key ? receipt : undefined; },
      verifyReceipt(value) { return !!receipt && Object.entries(receipt).every(([key, item]) => value[key as keyof GraphActionReceipt] === item); }
    }
  };
  const approval = probe.part === 'approval';
  const coordination = approval ? {
    directory: join(probe.directory, 'observer-coordination'), domain: 'offline-observation', version: 1,
    resources: { probe: {} }, resolve: ({ key }: { key: string }) => key
  } : undefined;
  if (coordination) { mkdirSync(coordination.directory, { recursive: true }); initializeGraphCoordination(coordination); }
  const workflow: Workflow = { name: 'observation-probe', version: 1, graphFormat: 1,
    ...(approval ? { uses: { actions: ['private:write'] }, resources: { actions: { write } } } : {}),
    async run(ctx) {
    const primary: GraphNode = { id: 'work', kind: 'agent', agent,
      prompt: probe.part === 'prompt' ? probe.marker : probe.part === 'cleanup' ? 'park-me' : 'fixture',
      verify: value => {
        if (probe.part !== 'output') return value === 'OFFLINE-OK';
        if (value === probe.marker) { note('output seen'); return true; }
        return false;
      }, allow: probe.part === 'tool-input' ? ['lookup'] : [] };
    const nodes: GraphNode[] = approval ? [{ id: 'approval', kind: 'action', action: 'private:write',
      approval: probe.marker, input: probe.marker, verify: value => value === 'fixture-ok' }] : [primary];
    const result = await ctx.graph({ id: 'probe', version: 1, generation: 1, nodes });
    if (probe.part === 'error') { note('error raised'); throw new Error(probe.marker); }
    if (probe.part === 'path') { note('path opened'); readFileSync(join(probe.directory, probe.forbiddenPath)); }
    await ctx.conclude({ passed: result.passed, output: null });
  } };
  extension({ directory: probe.directory, workflows: [workflow], readOnlyTools: [tool], coordination })(pi);
  if (probe.part === 'cleanup') {
    const begin = globalThis.setInterval, end = globalThis.clearInterval;
    const timers = new Map<NodeJS.Timeout, string>();
    globalThis.setInterval = ((callback: (...args: unknown[]) => void, delay?: number, ...args: unknown[]) => {
      const timer = begin(callback, delay, ...args);
      if (delay === 250 && ['pollGraphWatch', 'flush'].includes(callback.name)) {
        timers.set(timer, callback.name); note('allocated ' + callback.name);
      }
      return timer;
    }) as typeof setInterval;
    globalThis.clearInterval = ((timer?: NodeJS.Timeout) => {
      if (timer && timers.has(timer)) { note('cleared ' + timers.get(timer)); timers.delete(timer); }
      end(timer);
    }) as typeof clearInterval;
    pi.on('session_shutdown', async () => {
      note('leaked ' + timers.size);
      globalThis.setInterval = begin; globalThis.clearInterval = end;
    });
  }
}
