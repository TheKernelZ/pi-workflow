import { createHash } from 'node:crypto';
import type { Json } from './types.ts';

export const textHash = (value: string) => createHash('sha256').update(value).digest('hex');

export function signature(value: unknown) {
  return textHash(JSON.stringify(value, (_key, item) => {
    if (typeof item === 'function') return String(item);
    if (item && Object.getPrototypeOf(item) === Object.prototype) {
      return Object.fromEntries(Object.keys(item).sort().map(key => [key, item[key]]));
    }
    return item;
  }));
}

export function json(input: unknown, limit = 16 * 1024): Json {
  let remaining = limit;
  function charge(bytes: number) {
    remaining -= bytes;
    if (remaining < 0) throw new Error('Workflow JSON value too large');
  }
  function string(value: string) {
    if (value.length > remaining) throw new Error('Workflow JSON value too large');
    charge(Buffer.byteLength(JSON.stringify(value)));
    return value;
  }
  function visit(value: unknown, depth: number): Json {
    if (depth > 24) throw new Error('Workflow JSON depth limit');
    if (typeof value === 'string') return string(value);
    if (value === null || typeof value === 'boolean' || (typeof value === 'number' && Number.isFinite(value))) {
      charge(JSON.stringify(value).length);
      return Object.is(value, -0) ? 0 : value as Json;
    }
    if (Array.isArray(value)) {
      charge(2 + Math.max(0, value.length - 1));
      return Array.from(value, item => visit(item, depth + 1));
    }
    if (value && typeof value === 'object' && [Object.prototype, null].includes(Object.getPrototypeOf(value))) {
      const keys = Object.keys(value).sort();
      charge(2 + Math.max(0, keys.length - 1) + keys.length);
      return Object.fromEntries(keys.map(key => {
        if (key === '__proto__' || key === 'constructor' || key === 'prototype') throw new Error('Unsafe JSON key: ' + key);
        return [string(key), visit((value as Record<string, unknown>)[key], depth + 1)];
      }));
    }
    throw new Error('Expected a finite JSON value');
  }
  return visit(input, 0);
}

/** Draft documents belong to the transaction line; never return a mutable draft to a workflow. */
export function copy<T>(value: T): T {
  return value === undefined ? value : JSON.parse(JSON.stringify(value)) as T;
}

/** Detach plan/registration data without serializing selected functions or losing schema symbols. */
export function snapshotData<T>(value: T): T {
  if (Array.isArray(value)) return value.map(item => snapshotData(item)) as T;
  if (!value || typeof value !== 'object') return value;
  const source = value as Record<PropertyKey, unknown>;
  const data = Object.fromEntries(Reflect.ownKeys(source).filter(name => Object.prototype.propertyIsEnumerable.call(source, name))
    .map(name => [name, snapshotData(source[name])]));
  return (Object.getPrototypeOf(value) === null ? Object.setPrototypeOf(data, null) : data) as T;
}

export function key(id: string) {
  if (typeof id !== 'string' || !/^[A-Za-z0-9_-]{1,80}$/.test(id) || ['__proto__', 'constructor', 'prototype'].includes(id)) {
    throw new Error('Invalid workflow operation key: ' + id);
  }
  return id;
}

export function boundedText(value: string, limit: number, name: string) {
  if (typeof value !== 'string' || !value.trim() || value.length > limit) throw new Error('Invalid ' + name);
  return value;
}

export function timeout(value: number) {
  if (!Number.isInteger(value) || value < 1 || value > 86_400_000) throw new Error('Invalid timeout');
  return value;
}
