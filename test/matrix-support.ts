import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { writeFileSync, mkdirSync } from 'node:fs';
import { join } from 'node:path';
import test, { type TestContext } from 'node:test';
import { setTimeout } from 'node:timers/promises';
import type { State, Run, Workflows, Json } from '../src/index.ts';

export type Proof = { expected: Json; actual: Json; trace: Json };

/** One test invocation and one evidence file per independently asserted triple. */
export function matrix(caseId: string, variant: string, fn: (t: TestContext) => Proof | Promise<Proof>, round = 1) {
  test(`${caseId}/${variant}/${round}`, { timeout: 12_000 }, async t => {
    const evidence = await fn(t);
    assert.ok(evidence.trace !== undefined && evidence.expected !== undefined && evidence.actual !== undefined);
    const out = process.env.WORKFLOW_MATRIX_DIR;
    if (!out) return;
    const tree = process.env.WORKFLOW_MATRIX_TREE;
    assert.match(tree ?? '', /^[a-f0-9]{40}$/);
    assert.match(caseId, /^[A-Z]{2}[0-9]{2}$/);
    assert.match(variant, /^[A-Za-z0-9_.-]+$/);
    mkdirSync(out, { recursive: true });
    writeFileSync(join(out, `${caseId}--${variant}--${round}.json`), JSON.stringify({
      caseId, variant, round, tree, execution: randomUUID(), status: 'passed', ...evidence
    }) + '\n', { flag: 'wx', mode: 0o600 });
  });
}

export async function until<T>(read: () => T | Promise<T>, condition: (value: T) => unknown, label: string, ms = 6000) {
  const end = performance.now() + ms;
  for (;;) {
    const value = await read();
    if (condition(value)) return value;
    if (performance.now() >= end) throw new Error(`Timed out at barrier: ${label}`);
    await setTimeout(10);
  }
}

export function node(state: State, id: string) { return state.graphs?.at(-1)?.nodes.find(item => item.id === id); }
export function nodeWhen(engine: Workflows, run: Run, id: string, status: string) {
  return until(() => engine.status(run.id), state => node(state, id)?.status === status, `${id}=${status}`);
}
export function chronology(state: State) {
  return (state.graphEvents ?? []).map(e => [e.seq, e.type, e.node ?? '', e.reason ?? '']);
}
