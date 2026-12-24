import { BACKGROUND_CONTEXT as bg } from '@earendil-works/chord/context';
import type { Harness, Tx } from '@earendil-works/pi-durable';
import { copy } from './data.ts';
import { journal } from './runtime.ts';
import type { Json, Operation, State } from './types.ts';

type Kind = Operation['kind'];
type Change<T> = (run: State, tx: Tx) => T | Promise<T>;
export const parked = Symbol('workflow parked');

/** Old journals already have the exact group sequence and digests. No task IDs or submissions change. */
export function legacyOperations(run: State): Operation[] {
  return run.groups.map((inputHash, index) => ({ kind: 'group', key: String(index), inputHash }));
}

export class Replay {
  private position = 0;
  private busy = false;
  private failure?: { error: unknown };

  private readonly harness: Harness;
  readonly initial: State;
  readonly signal: AbortSignal;

  constructor(harness: Harness, initial: State, signal: AbortSignal) {
    this.harness = harness;
    this.initial = initial;
    this.signal = signal;
  }

  async change<T>(change: Change<T>): Promise<T> {
    return this.harness.commit(async tx => {
      this.signal.throwIfAborted();
      const run = (await tx.doc(journal)).run!;
      if (run.status !== 'running') throw parked;
      return change(run, tx);
    }, bg);
  }

  private async next<T>(work: (position: number) => Promise<T>) {
    if (this.failure) throw this.failure.error;
    if (this.busy) {
      const error = new Error('Await each operation; use ctx.parallel for concurrent Agent turns');
      this.failure = { error };
      throw error;
    }
    this.signal.throwIfAborted();
    if (this.position >= 256) throw new Error('Workflow operation limit (256)');
    this.busy = true;
    try { return await work(this.position++); }
    catch (error) {
      this.failure ??= { error };
      throw error;
    } finally { this.busy = false; }
  }

  private entry(run: State, position: number, kind: Kind, key: string, inputHash: string): Operation {
    const operations = run.operations!;
    if (position === operations.length) {
      if (run.format === 'graph-v1' && run.conclusion) throw new Error('Business conclusion must be the final operation');
      operations.push({ kind, key, inputHash });
    } else {
      const old = operations[position];
      if (!old || old.kind !== kind || old.key !== key || old.inputHash !== inputHash) {
        throw new Error('Workflow definition changed; refusing replay at operation ' + position + ' (' + kind + ' ' + key + ')');
      }
    }
    return operations[position];
  }

  atomic<T extends Json | undefined>(kind: Kind, key: string, inputHash: string, change: Change<T>) {
    return this.next(position => this.change(async (run, tx) => {
      const record = this.entry(run, position, kind, key, inputHash);
      if (record.done) return copy(record.result) as T;
      if (run.graphs?.some(graph => !graph.complete && position < graph.position)) {
        throw new Error('Incomplete operation before active graph');
      }
      const result = await change(run, tx);
      if (result !== undefined) record.result = result;
      record.done = true;
      return copy(result);
    }));
  }

  effect<T>(kind: Kind, key: string, inputHash: string, work: (position: number) => Promise<T>) {
    return this.next(async position => {
      await this.change(run => {
        this.entry(run, position, kind, key, inputHash);
        if (kind === 'group' && run.groups.length === Number(key)) run.groups.push(inputHash);
      });
      return work(position);
    });
  }

  complete() {
    if (this.failure) throw this.failure.error;
    if (this.busy || this.position < (this.initial.operations?.length ?? this.initial.groups.length)) {
      throw new Error('Incomplete workflow replay');
    }
  }
}
