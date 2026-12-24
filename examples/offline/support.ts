import { randomUUID } from 'node:crypto';
import { DatabaseSync } from 'node:sqlite';
import type { Action, GraphActionBinding, GraphActionContext, GraphActionReceipt, GraphData, GraphReduceNode, Json } from '../../src/index.ts';
import { copy, signature } from '../../src/data.ts';

export function object(value: Json | undefined): Record<string, Json> {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('Expected an offline fixture record');
  return value;
}

export function reduce(id: string, needs: string[], run: (data: GraphData) => Json,
  verify: GraphReduceNode['verify'] = () => true): GraphReduceNode {
  return { id, kind: 'reduce', needs, view: { results: Object.fromEntries(needs.map(need => [need, true])) }, reduce: run, verify };
}

/** Fake external system; a separate SQLite transaction commits both the effect and its read-back receipt. */
export class OfflineTarget {
  private readonly db: DatabaseSync;
  constructor(file: string) {
    this.db = new DatabaseSync(file);
    this.db.exec(`PRAGMA journal_mode=WAL;
      CREATE TABLE IF NOT EXISTS receipts (key TEXT PRIMARY KEY, target TEXT NOT NULL, body TEXT NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS refs (name TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS diff_pages (tree TEXT NOT NULL, page INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY(tree,page)) STRICT;
      CREATE TABLE IF NOT EXISTS diff_reads (seq INTEGER PRIMARY KEY, tree TEXT NOT NULL, page INTEGER NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS diff_review_reads (seq INTEGER PRIMARY KEY REFERENCES diff_reads(seq), review TEXT NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS activity (seq INTEGER PRIMARY KEY, phase TEXT NOT NULL, key TEXT NOT NULL, target TEXT NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS interrupted_pairs (key TEXT PRIMARY KEY, candidate TEXT NOT NULL, binding TEXT NOT NULL, phase TEXT NOT NULL) STRICT;
      CREATE TABLE IF NOT EXISTS diagnosis_readback (request TEXT NOT NULL, rev INTEGER NOT NULL, line TEXT NOT NULL, PRIMARY KEY(request,rev,line)) STRICT;
      CREATE TABLE IF NOT EXISTS diagnosis_probes (request TEXT NOT NULL, side TEXT NOT NULL, attempt TEXT NOT NULL, ordinal INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY(request,side,attempt,ordinal)) STRICT;
      CREATE TABLE IF NOT EXISTS diagnosis_cases (request TEXT NOT NULL, rev INTEGER NOT NULL, proof TEXT NOT NULL, PRIMARY KEY(request,rev)) STRICT;
      CREATE TABLE IF NOT EXISTS diagnosis_knowledge (request TEXT PRIMARY KEY, rev INTEGER NOT NULL, proof TEXT NOT NULL) STRICT;`);
  }
  close() { this.db.close(); }
  seed(name: string, value: string) { this.db.prepare('INSERT INTO refs VALUES (?,?)').run(name, value); }
  ref(name: string) { return this.db.prepare('SELECT value FROM refs WHERE name=?').get(name)?.value; }
  update(name: string, expected: string, next: string) {
    return this.db.prepare('UPDATE refs SET value=? WHERE name=? AND value=?').run(next, name, expected).changes === 1;
  }
  counts() { return this.db.prepare('SELECT target,COUNT(*) AS calls FROM receipts GROUP BY target ORDER BY target').all(); }
  seedDiff(tree: string, lines: readonly string[]) {
    const put = this.db.prepare('INSERT INTO diff_pages VALUES (?,?,?)');
    lines.forEach((line, index) => put.run(tree, index, line));
  }
  readDiff(tree: string, page: number, review?: string) {
    if (!Number.isSafeInteger(page) || page < 0) return undefined;
    const read = this.db.prepare('INSERT INTO diff_reads (tree,page) VALUES (?,?)').run(tree, page);
    if (review !== undefined) this.db.prepare('INSERT INTO diff_review_reads VALUES (?,?)').run(read.lastInsertRowid, review);
    const body = this.db.prepare('SELECT body FROM diff_pages WHERE tree=? AND page=?').get(tree, page)?.body;
    return typeof body === 'string' ? body : undefined;
  }
  hasDiffDomain(tree: string, pages: number) {
    const actual = this.db.prepare('SELECT COUNT(*) AS pages, MIN(page) AS first, MAX(page) AS last FROM diff_pages WHERE tree=?').get(tree);
    return pages > 0 && actual?.pages === pages && actual.first === 0 && actual.last === pages - 1;
  }
  diffReads(tree: string, review?: string) {
    const rows = review === undefined ? this.db.prepare('SELECT page FROM diff_reads WHERE tree=? ORDER BY seq').all(tree) :
      this.db.prepare('SELECT d.page FROM diff_reads d JOIN diff_review_reads r USING(seq) WHERE d.tree=? AND r.review=? ORDER BY d.seq').all(tree, review);
    return rows.map(row => Number(row.page));
  }
  activity() {
    return this.db.prepare('SELECT phase,key,target FROM activity ORDER BY seq').all().map(row =>
      ({ phase: String(row.phase), key: String(row.key), target: String(row.target) }));
  }
  seedDiagnosisProbe(request: string, side: string, attempt: string, ordinal: number, lines: readonly string[]) {
    this.db.prepare('INSERT INTO diagnosis_probes VALUES (?,?,?,?,?)').run(request, side, attempt, ordinal, JSON.stringify(lines));
  }
  readDiagnosisProbe(request: string, side: string, attempt: string, ordinal: number): string[] {
    const row = this.db.prepare('SELECT body FROM diagnosis_probes WHERE request=? AND side=? AND attempt=? AND ordinal=?').get(request, side, attempt, ordinal);
    if (!row) return [];
    const value: unknown = JSON.parse(String(row.body));
    if (!Array.isArray(value) || value.some(line => typeof line !== 'string' || !line)) throw new Error('Invalid scoped diagnosis probe');
    return [...new Set<string>(value)].sort();
  }
  diagnosisProbeHasOtherOwner(request: string, side: string, attempt: string, line: string) {
    return !!this.db.prepare(`SELECT 1 FROM diagnosis_probes p, json_each(p.body) r
      WHERE p.request=? AND (p.side<>? OR p.attempt<>?) AND r.type='text' AND r.value=? LIMIT 1`).get(request, side, attempt, line);
  }
  seedDiagnosisReadback(request: string, rev: number, lines: readonly string[]) {
    const insert = this.db.prepare('INSERT INTO diagnosis_readback VALUES (?,?,?)');
    for (const line of lines) insert.run(request, rev, line);
  }
  diagnosisLinePresent(request: string, rev: number, line: string) {
    return !!this.db.prepare('SELECT 1 FROM diagnosis_readback WHERE request=? AND rev=? AND line=?').get(request, rev, line);
  }
  readDiagnosisProof(request: string, rev: number, lines: readonly string[]) {
    const read = this.db.prepare('SELECT 1 FROM diagnosis_readback WHERE request=? AND rev=? AND line=?');
    return [...new Set(lines)].filter(line => read.get(request, rev, line)).length;
  }
  diagnosisCases(request: string) {
    return this.db.prepare('SELECT rev,proof FROM diagnosis_cases WHERE request=? ORDER BY rev').all(request)
      .map(row => ({ rev: Number(row.rev), proof: String(row.proof) }));
  }
  diagnosisKnowledge(request: string) {
    const row = this.db.prepare('SELECT rev,proof FROM diagnosis_knowledge WHERE request=?').get(request);
    return row && { rev: Number(row.rev), proof: String(row.proof) };
  }
  /** Called only inside the authorized receipt transaction. Never overwrites a same/newer snapshot. */
  archiveDiagnosis(request: string, rev: number, proof: string, qualify: boolean) {
    const latest = this.db.prepare('SELECT MAX(rev) AS rev FROM diagnosis_cases WHERE request=?').get(request)?.rev;
    const stale = typeof latest === 'number' && latest > rev;
    const added = !stale && this.db.prepare('INSERT OR IGNORE INTO diagnosis_cases VALUES (?,?,?)').run(request, rev, proof).changes === 1;
    const knowledge = added && qualify && this.db.prepare(`INSERT INTO diagnosis_knowledge VALUES (?,?,?)
      ON CONFLICT (request) DO UPDATE SET rev=excluded.rev,proof=excluded.proof WHERE excluded.rev>diagnosis_knowledge.rev`).run(request, rev, proof).changes === 1;
    return { saved: true, added, knowledge, stale };
  }
  stage(target: string, ctx: GraphActionContext, phase: string) {
    if (!ctx.authorized()) throw new Error('Simulated stage without an active grant');
    this.db.prepare('INSERT INTO activity (phase,key,target) VALUES (?,?,?)').run(phase, ctx.key, target);
  }
  beginRecoverablePair(ctx: GraphActionContext, candidate: string) {
    if (!ctx.authorized()) throw new Error('Simulated pair without an active grant');
    const { key, runId, position, generation, node, attempt, inputHash, authorization, targetHash } = ctx;
    this.db.exec('BEGIN IMMEDIATE');
    try {
      this.db.prepare("INSERT INTO interrupted_pairs VALUES (?,?,?,'A')").run(key, candidate,
        JSON.stringify({ key, runId, position, generation, node, attempt, inputHash, authorization, targetHash }));
      this.db.prepare("INSERT INTO activity (phase,key,target) VALUES ('A',?,'physical-slot')").run(key);
      this.db.exec('COMMIT');
    } catch (e) { this.db.exec('ROLLBACK'); throw e; }
  }
  pairStatus(key: string) { return this.db.prepare('SELECT phase FROM interrupted_pairs WHERE key=?').get(key)?.phase; }
  finishRecoverablePair(key: string, restored: boolean) {
    if (this.db.prepare("UPDATE interrupted_pairs SET phase=? WHERE key=? AND phase='A'")
      .run(restored ? 'complete' : 'unknown', key).changes !== 1) throw new Error('Unrecognized simulated pair');
  }
  /** Offline external witness: records proven physical restoration; it cannot release the graph grant. */
  restoreInterruptedPair(binding: GraphActionBinding, candidate: string) {
    this.db.exec('BEGIN IMMEDIATE');
    try {
      const row = this.db.prepare("SELECT binding FROM interrupted_pairs WHERE key=? AND candidate=? AND phase='A'")
        .get(binding.key, candidate);
      if (typeof row?.binding !== 'string' || signature(JSON.parse(row.binding)) !== signature(binding) ||
        this.db.prepare('SELECT 1 FROM receipts WHERE key=?').get(binding.key)) {
        this.db.exec('ROLLBACK'); return false;
      }
      const receipt: GraphActionReceipt = { ...binding, safe: true, output: { A: true, B: false, restored: true, verdict: 'interrupted' } };
      this.db.prepare("UPDATE interrupted_pairs SET phase='restored' WHERE key=?").run(binding.key);
      this.db.prepare("INSERT INTO receipts VALUES (?,'physical-slot',?)").run(binding.key, JSON.stringify(receipt));
      this.db.prepare("INSERT INTO activity (phase,key,target) VALUES ('witness-restored',?,'physical-slot')").run(binding.key);
      this.db.exec('COMMIT'); return true;
    } catch (e) { this.db.exec('ROLLBACK'); throw e; }
  }
  action(target: string, effect: (input: Json, ctx: GraphActionContext) => Json, options: { approval?: boolean; loseResponse?: boolean; safe?: (output: Json) => boolean;
    beforeEffect?: (ctx: GraphActionContext) => Promise<void>; afterEffect?: (ctx: GraphActionContext) => Promise<void>;
    resource?: string; resourceMode?: 'read' | 'write'; verifyReadBack?: (output: Json) => boolean } = {}): Action {
    const read = (key: string) => this.db.prepare('SELECT body FROM receipts WHERE key=? AND target=?').get(key, target)?.body;
    const receipt = (ctx: GraphActionBinding, output: Json): GraphActionReceipt => {
      const { runId, position, generation, node, attempt, inputHash, key, authorization, targetHash } = ctx;
      return { runId, position, generation, node, attempt, inputHash, key, authorization, targetHash, safe: options.safe?.(output) ?? true, output };
    };
    return { version: 1, requiresApproval: options.approval ?? false,
      async execute() { throw new Error('Offline effect requires graph authorization'); },
      async reconcile() { return { status: 'unknown' }; },
      graph: {
        claims: () => [{ key: options.resource ?? target, mode: options.resourceMode ?? 'write' }],
        execute: async ctx => {
          if (!ctx.authorized()) throw new Error('Stale graph authorization');
          this.db.prepare("INSERT INTO activity (phase,key,target) VALUES ('execute',?,?)").run(ctx.key, target);
          if (options.beforeEffect) {
            await options.beforeEffect(ctx);
            if (!ctx.authorized()) throw new Error('Lost graph authorization before simulated effect');
          }
          this.db.exec('BEGIN IMMEDIATE');
          let outcome: GraphActionReceipt;
          try {
            if (read(ctx.key)) throw new Error('Unexpected duplicate execution');
            outcome = receipt(ctx, effect(copy(ctx.input), ctx));
            this.db.prepare('INSERT INTO receipts VALUES (?,?,?)').run(ctx.key, target, JSON.stringify(outcome));
            this.db.exec('COMMIT');
          } catch (error) { this.db.exec('ROLLBACK'); throw error; }
          if (options.afterEffect) await options.afterEffect(ctx);
          if (options.loseResponse) throw new Error('Simulated lost reply');
          return outcome;
        },
        reconcile: async ctx => {
          this.db.prepare("INSERT INTO activity (phase,key,target) VALUES ('reconcile',?,?)").run(ctx.key, target);
          const raw = read(ctx.key);
          if (typeof raw !== 'string') return;
          const known = JSON.parse(raw) as GraphActionReceipt;
          if (!options.verifyReadBack || options.verifyReadBack(known.output)) return known;
        },
        verifyReceipt(value) {
          const raw = read(value.key);
          return typeof raw === 'string' && signature(JSON.parse(raw)) === signature(value);
        }
      } };
  }
}

type RouteEngine = 'legacy' | 'graph-v1';
type RouteDomain = 'DX' | 'FX' | 'PX';
/** A registration is recoverable before dispatch intent, never auto-replaced after intent. */
export function offlineOwnership(db: DatabaseSync) {
  db.exec(`CREATE TABLE IF NOT EXISTS ownership (domain TEXT, caller TEXT, engine TEXT NOT NULL, run TEXT NOT NULL,
    PRIMARY KEY(domain,caller)) STRICT; CREATE TABLE IF NOT EXISTS rollback (domain TEXT PRIMARY KEY) STRICT;
    CREATE TABLE IF NOT EXISTS route_dispatch (run TEXT PRIMARY KEY, workflow TEXT) STRICT;`);
  return {
    inspect(domain: RouteDomain, caller: string) {
      const row = db.prepare(`SELECT o.engine,o.run,d.run AS intent,d.workflow FROM ownership o
        LEFT JOIN route_dispatch d ON o.run=d.run WHERE o.domain=? AND o.caller=?`).get(domain, caller);
      return row && { engine: String(row.engine), run: String(row.run), intent: row.intent !== null,
        workflow: typeof row.workflow === 'string' ? row.workflow : null };
    },
    claimDispatch(domain: RouteDomain, caller: string, engine: RouteEngine, run: string) {
      return db.prepare(`INSERT OR IGNORE INTO route_dispatch(run) SELECT run FROM ownership
        WHERE domain=? AND caller=? AND engine=? AND run=?`).run(domain, caller, engine, run).changes === 1;
    },
    bindDispatch(run: string, workflow: string) {
      if (db.prepare('UPDATE route_dispatch SET workflow=? WHERE run=? AND workflow IS NULL').run(workflow, run).changes !== 1) {
        throw new Error('Missing or already bound dispatch intent');
      }
    },
    disable(domain: string) { db.prepare('INSERT OR IGNORE INTO rollback VALUES (?)').run(domain); },
    assign(domain: RouteDomain, caller: string) {
      if (!/^[A-Za-z0-9_-]{1,120}$/.test(caller)) throw new Error('Missing trusted caller key');
      db.exec('BEGIN IMMEDIATE');
      try {
        const engine = db.prepare('SELECT 1 FROM rollback WHERE domain=?').get(domain) ? 'legacy' : 'graph-v1';
        const inserted = db.prepare('INSERT OR IGNORE INTO ownership VALUES (?,?,?,?)').run(domain, caller, engine, randomUUID());
        const row = db.prepare('SELECT engine,run FROM ownership WHERE domain=? AND caller=?').get(domain, caller)!;
        db.exec('COMMIT');
        return { engine: String(row.engine), run: String(row.run), first: inserted.changes === 1 };
      } catch (error) { db.exec('ROLLBACK'); throw error; }
    }
  };
}
