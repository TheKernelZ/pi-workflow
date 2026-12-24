import { closeSync, constants, fstatSync, openSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { createHash } from 'node:crypto';

export const digest = (text: string) => createHash('sha256').update(text).digest('hex');
export type EvidenceContract = { tree: string; contract: string; command: string[]; expected: readonly string[]; now: number; maxAge: number };
export type EvidenceManifest = {
  tree: string; contract: string; command: string[]; finished: number; result: 'passed' | 'failed' | 'skipped' | 'timeout';
  receipts: { id: string; digest: string }[];
};
export type EvidenceReceipt = { id: string; tree: string; receipt: string; count: number; result: 'passed'; expected: string; actual: string };

/** Read-only gate for the detached, public, offline example evidence pack. It cannot grant rollout approval. */
export function inspectEvidence(directory: string, contract: EvidenceContract) {
  const text = (file: string) => {
    const fd = openSync(join(directory, file), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    let body: string;
    try {
      const info = fstatSync(fd);
      if (!info.isFile() || info.size > 128 * 1024) throw new Error('unexpected-file');
      body = readFileSync(fd, 'utf8');
    } finally { closeSync(fd); }
    if (/GT_PRIVATE_|[\u001b\u0007]|\\u00(?:1b|07)/i.test(body)) throw new Error('marker-leak');
    return body;
  };
  const manifest = JSON.parse(text('manifest.json')) as EvidenceManifest;
  if (manifest.tree !== contract.tree) throw new Error('mixed-tree');
  if (manifest.contract !== contract.contract || JSON.stringify(manifest.command) !== JSON.stringify(contract.command)) throw new Error('wrong-contract');
  if (manifest.result !== 'passed') throw new Error(manifest.result);
  if (!Number.isSafeInteger(manifest.finished) || contract.now < manifest.finished || contract.now - manifest.finished > contract.maxAge) throw new Error('expired-evidence');
  if (!manifest.receipts.length || !contract.expected.length) throw new Error('zero-selection');
  const declared = new Set<string>(), parsed = new Set<string>(), files = ['manifest.json'];
  for (const item of manifest.receipts) {
    if (declared.has(item.id)) throw new Error('duplicate-as-round');
    declared.add(item.id);
    if (!/^[A-Z0-9_.-]{1,80}$/.test(item.id) || !contract.expected.includes(item.id)) throw new Error('unexpected-receipt');
    const file = item.id + '.json'; files.push(file);
    if (!readdirSync(directory).includes(file)) throw new Error('deleted-receipt');
    const content = text(file);
    if (digest(content) !== item.digest) throw new Error('changed-digest');
    const value: unknown = JSON.parse(content);
    if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('unverified-receipt');
    const p = value as Record<string, unknown>;
    if (p.tree !== contract.tree) throw new Error('mixed-tree');
    const { receipt } = p;
    if (typeof receipt !== 'string' || !/^[a-f\d]{64}$/.test(receipt)) throw new Error('unverified-receipt');
    if (parsed.has(receipt) || p.id !== item.id) throw new Error('duplicate-as-round');
    if (p.result !== 'passed' || p.count !== 1 || typeof p.expected !== 'string' || p.expected !== p.actual) throw new Error('unverified-receipt');
    parsed.add(receipt);
  }
  if (declared.size !== contract.expected.length) throw new Error('deleted-receipt');
  if (JSON.stringify(files.sort()) !== JSON.stringify(readdirSync(directory).sort())) throw new Error('unexpected-file');
  return { evidenceAccepted: true, rolloutApproved: false, receipts: declared.size, tree: manifest.tree };
}
