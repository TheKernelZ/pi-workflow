import test from 'node:test';
import assert from 'node:assert/strict';
import { clearGraphIsolation, Coordinator, initializeGraphCoordination } from '../src/coordination.ts';
import { temp } from './support.ts';

test('a live coordinator retains the enrolled pool capacity and mode when host settings change', t => {
  const config = { directory: temp(t), domain: 'pool', version: 1,
    resources: { slot: { capacity: 1 } }, resolve: (claim: { key: string }) => claim.key };
  initializeGraphCoordination(config);
  const first = new Coordinator(config), second = new Coordinator(config);
  const slot = [{ key: 'slot', mode: 'pool' }] as const;
  const grant = first.acquire('holder', 'run1', slot);
  assert.equal(grant.status, 'granted');
  config.resources.slot.capacity = 2;
  assert.throws(() => new Coordinator(config), /domain mismatch/);
  assert.equal(second.acquire('other', 'run2', slot).status, 'queued');
  assert.throws(() => second.acquire('wrong-mode', 'run3', [{ key: 'slot', mode: 'read' }]), /mode conflicts/);
  first.finish('holder', 'run1', slot, grant.authorization!, true);
  assert.equal(second.acquire('other', 'run2', slot).status, 'granted');
});

test('LK03/LK04 grants whole sets, unrelated work can pass, and later readers cannot overtake an earlier writer', t => {
  const config = { directory: temp(t), domain: 'test', version: 1,
    resources: { A: {}, B: {}, C: {} }, resolve: (claim: { key: string }) => claim.key };
  initializeGraphCoordination(config);
  const a = new Coordinator(config), b = new Coordinator(config);
  const A = { key: 'A', mode: 'write' } as const, B = { key: 'B', mode: 'read' } as const;
  const C = { key: 'C', mode: 'write' } as const;
  const BW = { key: 'B', mode: 'write' } as const;
  const first = a.acquire('first', 'run1', [B]);
  assert.equal(first.status, 'granted');
  assert.equal(b.acquire('multi', 'run2', [A, BW]).status, 'queued');
  assert.equal(b.acquire('later_read', 'run3', [B]).status, 'queued');
  assert.equal(b.acquire('independent', 'run4', [C]).status, 'granted');
  assert.throws(() => a.finish('first', 'run1', [B], first.authorization! + 1, true), /Stale/);
  a.finish('first', 'run1', [B], first.authorization!, true);
  assert.equal(b.acquire('multi', 'run2', [A, BW]).status, 'granted');
  assert.equal(b.acquire('later_read', 'run3', [B]).status, 'queued');
});

test('an administrative clearance only unblocks the original isolated claims and cannot turn a blocked operation into success', t => {
  const A = [{ key: 'A', mode: 'write' }] as const;
  const B = [{ key: 'B', mode: 'write' }] as const;
  const external = new Map<string, string>();
  const config = { directory: temp(t), domain: 'clearance', version: 1, resources: { A: {}, B: {} },
    resolve: (claim: { key: string }) => claim.key,
    verifyCleared: (input: { key: string; proof: unknown }) => external.get(input.key) === input.proof && external.has(input.key) };
  initializeGraphCoordination(config);
  const ledger = new Coordinator(config);
  const grant = ledger.acquire('original-a', 'owner-a', A).authorization!;
  const other = ledger.acquire('original-b', 'owner-b', B).authorization!;
  ledger.finish('original-a', 'owner-a', A, grant, false);
  ledger.finish('original-b', 'owner-b', B, other, false);
  const proof = { key: 'original-a', owner: 'owner-a', authorization: grant, claims: A, proof: 'fixture-readback' };
  assert.equal(ledger.acquire('next-a', 'next', A).status, 'queued');
  assert.throws(() => clearGraphIsolation(config, proof), /trusted isolation clearance/);
  external.set(proof.key, proof.proof);
  assert.throws(() => clearGraphIsolation(config, { ...proof, claims: B }), /claim binding/);
  assert.throws(() => clearGraphIsolation(config, { ...proof, authorization: grant + 1 }), /Stale/);
  clearGraphIsolation(config, proof);
  clearGraphIsolation(config, proof);
  const renewal = ledger.acquire('next-a', 'next', A);
  assert.equal(renewal.status, 'granted'); assert.ok(renewal.authorization! > grant);
  assert.equal(ledger.acquire('next-b', 'next', B).status, 'queued');
  assert.throws(() => ledger.finish('next-a', 'next', A, grant, true), /Stale/);
  assert.equal(ledger.inspect('original-a', 'owner-a', A)?.status, 'quarantined');
  assert.equal(ledger.inspect('next-a', 'next', A)?.status, 'granted');
});
