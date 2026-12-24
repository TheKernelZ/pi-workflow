import { closeSync, openSync, realpathSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { json, signature, snapshotData } from './data.ts';
import type { GraphCoordination, GraphIsolationProof, ResourceClaim } from './graph-types.ts';
import { checked, stat } from './paths.ts';

const fileName = 'coordination-v1.sqlite';
const markerName = 'coordination-v1.enrolled';

type Admission = { status: 'queued' | 'granted' | 'released' | 'quarantined'; authorization: number | null };
type ClaimRow = { resource: string; mode: ResourceClaim['mode']; capacity: number };

function identity(config: GraphCoordination) {
  const root = resolve(config.directory);
  // The exact table hashed at enrollment must also govern every later admission and release.
  const resources = snapshotData(config.resources);
  checked(dirname(root), root, 'directory');
  if (realpathSync(root) !== root || !/^[\w-]{1,80}$/.test(config.domain) || typeof config.resolve !== 'function' ||
    !Number.isSafeInteger(config.version) || config.version <= 0 || !Object.keys(resources).length ||
    Object.entries(resources).some(([key, { capacity }]) => !key || key.length > 512 ||
      (capacity !== undefined && (!Number.isSafeInteger(capacity) || capacity < 1 || capacity > 1024)))) {
    throw new Error('Invalid trusted graph coordination enrollment');
  }
  return { root, resources, hash: signature({ domain: config.domain, version: config.version, root,
    enrollment: resources, resolver: config.resolve }) };
}

/** Explicit host enrollment. Never runs as part of start, acquire, re-open, or reconcile. */
export function initializeGraphCoordination(config: GraphCoordination) {
  const { root, hash } = identity(config);
  const file = join(root, fileName);
  if (checked(root, file, 'file', true)) throw new Error('Graph coordination database already exists');
  closeSync(openSync(join(root, markerName), 'wx', 0o600));
  closeSync(openSync(file, 'wx', 0o600));
  const db = new DatabaseSync(file, { timeout: 0 });
  try {
    db.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; BEGIN IMMEDIATE;
      CREATE TABLE domain (id TEXT PRIMARY KEY, sequence INTEGER NOT NULL) STRICT;
      CREATE TABLE operations (ticket INTEGER PRIMARY KEY AUTOINCREMENT, key TEXT UNIQUE NOT NULL, owner TEXT NOT NULL,
        target TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('queued','granted','released','quarantined')),
        authorization INTEGER UNIQUE) STRICT;
      CREATE TABLE claims (operation TEXT NOT NULL REFERENCES operations(key) ON DELETE CASCADE, resource TEXT NOT NULL,
        mode TEXT NOT NULL CHECK(mode IN ('read','write','pool')), PRIMARY KEY(operation,resource)) STRICT;
      CREATE INDEX claim_resources ON claims(resource);
      CREATE TABLE clearances (key TEXT PRIMARY KEY REFERENCES operations(key), authorization INTEGER NOT NULL,
        proof TEXT NOT NULL) STRICT;`);
    db.prepare('INSERT INTO domain VALUES (?,0)').run(hash);
    db.exec('COMMIT');
  } finally { db.close(); }
}

export function validateClaims(claims: readonly ResourceClaim[]) {
  if (!Array.isArray(claims) || claims.length > 32 || claims.some(claim =>
    !claim || typeof claim.key !== 'string' || !claim.key.trim() || claim.key.length > 512 ||
    !['read', 'write', 'pool'].includes(claim.mode))) throw new Error('Invalid graph resource claims');
}

export function canonicalClaims(config: GraphCoordination, required: readonly ResourceClaim[], extra: readonly ResourceClaim[] = []) {
  validateClaims(required);
  validateClaims(extra);
  if (!required.length) throw new Error('Graph Action requires an independently determined resource claim');
  const resolved = new Map<string, ResourceClaim>();
  const aliases = new Map<string, string>();
  function add(claims: readonly ResourceClaim[]) {
    for (const claim of claims) {
      const alias = signature([claim.key, claim.mode]);
      const id = aliases.get(alias) ?? config.resolve({ ...claim });
      if (!Object.hasOwn(config.resources, id)) throw new Error('Graph resource is outside the trusted coordination domain');
      if ((config.resources[id].capacity !== undefined) !== (claim.mode === 'pool')) {
        throw new Error('Graph resource mode conflicts with enrollment');
      }
      aliases.set(alias, id);
      const prior = resolved.get(id);
      resolved.set(id, { key: id, mode: prior?.mode === 'write' ? 'write' : claim.mode });
    }
    return [...resolved.values()].sort((a, b) => a.key < b.key ? -1 : a.key > b.key ? 1 : 0);
  }
  const requiredClaims = add(required);
  return { requiredClaims, claims: add(extra) };
}

export function coordinationBusy(error: unknown) {
  return !!error && typeof error === 'object' && 'errcode' in error && typeof error.errcode === 'number' &&
    [5, 6].includes(error.errcode & 0xff);
}

/** The ledger stores no raw target, claims, or approved request content. */
export class Coordinator {
  private readonly config: GraphCoordination;
  private readonly resources: GraphCoordination['resources'];
  private readonly id: string;
  private readonly root: string;

  constructor(config: GraphCoordination) {
    this.config = config;
    const { root, hash, resources } = identity(config);
    this.resources = resources;
    this.root = root;
    this.id = hash;
    this.use(() => undefined);
  }

  private use<T>(work: (db: DatabaseSync) => T): T {
    const file = join(this.root, fileName);
    checked(this.root, join(this.root, markerName), 'file');
    checked(this.root, file, 'file');
    for (const suffix of ['-wal', '-shm', '-journal']) checked(this.root, file + suffix, 'file', true);
    const db = new DatabaseSync(file, { timeout: 50 });
    // A short read/open allowance covers WAL recovery between processes. Transaction
    // contention still uses the scheduler's cancellable, bounded backoff below.
    try {
      db.exec('PRAGMA synchronous=FULL; PRAGMA foreign_keys=ON;');
      const domains = db.prepare('SELECT id FROM domain').all();
      if (domains.length !== 1 || domains[0].id !== this.id) throw new Error('Graph coordination domain mismatch');
      return work(db);
    } finally { db.close(); }
  }

  private transaction<T>(work: (db: DatabaseSync) => T, waitMs = 0): T {
    const mode = stat(join(this.root, fileName))?.mode;
    // Respect an administratively read-only ledger even when the service account can bypass mode bits.
    if (mode !== undefined && (mode & 0o222) === 0) throw new Error('Graph coordination ledger is read-only');
    return this.use(db => {
      db.exec(`PRAGMA busy_timeout=${waitMs}; BEGIN IMMEDIATE;`);
      try { const value = work(db); db.exec('COMMIT'); return value; }
      catch (error) { db.exec('ROLLBACK'); throw error; }
    });
  }

  private claims(claims: readonly ResourceClaim[]): ClaimRow[] {
    return claims.map(({ key, mode }) => {
      if (!Object.hasOwn(this.resources, key)) throw new Error('Graph resource no longer enrolled');
      const { capacity } = this.resources[key];
      if ((capacity !== undefined) !== (mode === 'pool')) throw new Error('Graph resource mode conflicts with enrollment');
      return { resource: signature([this.id, key]), mode, capacity: capacity ?? 1 };
    });
  }

  private bound(db: DatabaseSync, key: string, owner: string, rows: ClaimRow[]) {
    const row = db.prepare('SELECT * FROM operations WHERE key=?').get(key);
    if (row && (row.owner !== owner || row.target !== signature(rows))) throw new Error('Graph coordination claim binding mismatch');
    if (row) {
      const stored = db.prepare('SELECT resource,mode FROM claims WHERE operation=? ORDER BY resource').all(key);
      const expected = rows.map(({ resource, mode }) => ({ resource, mode })).sort((a, b) => a.resource < b.resource ? -1 : 1);
      if (signature(stored.map(({ resource, mode }) => ({ resource, mode }))) !== signature(expected)) {
        throw new Error('Graph coordination claims missing or changed');
      }
    }
    return row as (Admission & { ticket: number }) | undefined;
  }

  inspect(key: string, owner: string, claims: readonly ResourceClaim[]): Admission | undefined {
    return this.use(db => this.bound(db, key, owner, this.claims(claims)));
  }

  acquire(key: string, owner: string, claims: readonly ResourceClaim[]): Admission {
    const rows = this.claims(claims);
    if (!rows.length) throw new Error('Empty graph lock set');
    return this.transaction(db => {
      let entry = this.bound(db, key, owner, rows);
      if (!entry) {
        db.prepare("INSERT INTO operations(key,owner,target,status) VALUES (?,?,?,'queued')").run(key, owner, signature(rows));
        const insert = db.prepare('INSERT INTO claims VALUES (?,?,?)');
        for (const c of rows) insert.run(key, c.resource, c.mode);
        entry = this.bound(db, key, owner, rows)!;
      }
      if (entry.status !== 'queued') return entry;
      const competing = db.prepare(`SELECT o.status,o.ticket,c.mode FROM claims c JOIN operations o ON o.key=c.operation
        WHERE c.resource=? AND o.key<>? AND o.status IN ('granted','queued','quarantined')
        AND NOT EXISTS (SELECT 1 FROM clearances s WHERE s.key=o.key AND s.authorization=o.authorization)`);
      for (const claim of rows) {
        const contenders = competing.all(claim.resource, key);
        if (contenders.some(other => other.status === 'quarantined')) return entry;
        if (claim.mode === 'pool') {
          if (contenders.filter(other => other.status === 'granted' || Number(other.ticket) < entry.ticket).length >= claim.capacity) return entry;
          continue;
        }
        if (contenders.some(other => (claim.mode === 'write' || other.mode === 'write') &&
          (other.status === 'granted' || Number(other.ticket) < entry.ticket))) return entry;
      }
      const row = db.prepare('UPDATE domain SET sequence=sequence+1 RETURNING sequence').get()!;
      const authorization = Number(row.sequence);
      if (!Number.isSafeInteger(authorization) || authorization < 1) throw new Error('Graph authorization sequence exhausted');
      db.prepare("UPDATE operations SET status='granted',authorization=? WHERE key=?").run(authorization, key);
      return { status: 'granted', authorization };
    });
  }

  withdraw(key: string, owner: string, claims: readonly ResourceClaim[]) {
    return this.transaction(db => {
      const entry = this.bound(db, key, owner, this.claims(claims));
      if (entry?.status !== 'queued' || entry.authorization !== null) return false;
      db.prepare("DELETE FROM operations WHERE key=? AND status='queued' AND authorization IS NULL").run(key);
      return true;
    });
  }

  clear(input: GraphIsolationProof) {
    const proof = json(input.proof);
    if (this.config.verifyCleared?.({ ...input, claims: input.claims.map(claim => ({ ...claim })), proof: json(proof) }) !== true) {
      throw new Error('A trusted isolation clearance is required');
    }
    this.transaction(db => {
      const entry = this.bound(db, input.key, input.owner, this.claims(input.claims));
      if (!entry || entry.status !== 'quarantined' || entry.authorization !== input.authorization) throw new Error('Stale graph clearance');
      const hash = signature(proof);
      const prior = db.prepare('SELECT proof FROM clearances WHERE key=?').get(input.key);
      if (prior && prior.proof !== hash) throw new Error('Conflicting graph clearance');
      if (!prior) db.prepare('INSERT INTO clearances VALUES (?,?,?)').run(input.key, input.authorization, hash);
      // This host operation is synchronous. Allow brief contention, but leave quarantine in place on timeout.
    }, 250);
  }

  finish(key: string, owner: string, claims: readonly ResourceClaim[], sequence: number, safe: boolean) {
    this.transaction(db => {
      const entry = this.bound(db, key, owner, this.claims(claims));
      const target = safe ? 'released' : 'quarantined';
      if (!entry || entry.authorization !== sequence || (entry.status !== 'granted' && entry.status !== target)) {
        throw new Error('Stale graph coordination authorization');
      }
      db.prepare('UPDATE operations SET status=? WHERE key=?').run(target, key);
    });
  }
}

/** A separate trusted host control, never an execution path or a rewrite of the run outcome. */
export function clearGraphIsolation(config: GraphCoordination, proof: GraphIsolationProof) {
  new Coordinator(config).clear(proof);
}
