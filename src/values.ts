import { commandItem } from './command-encoding.js';
import type {
  RespArray,
  RespAttribute,
  RespBigNumber,
  RespBoolean,
  RespBulkError,
  RespBulkString,
  RespCommandArgument,
  RespCommandResponse,
  RespDouble,
  RespInteger,
  RespMap,
  RespMapEntry,
  RespNull,
  RespNullArray,
  RespNullBulkString,
  RespPush,
  RespSet,
  RespSimpleError,
  RespSimpleString,
  RespStreamedBulkString,
  RespVerbatimString,
  RespValue,
} from './types.js';

function toBuffer(value: string | Uint8Array): Buffer {
  return Buffer.isBuffer(value) ? value : Buffer.from(value);
}

export function simpleString(value: string | Uint8Array): RespSimpleString {
  return { kind: 'simple-string', value: toBuffer(value) };
}

export function simpleError(value: string | Uint8Array): RespSimpleError {
  return { kind: 'simple-error', value: toBuffer(value) };
}

export function integer(value: bigint | number): RespInteger {
  if (typeof value === 'number' && !Number.isSafeInteger(value)) {
    throw new RangeError('RESP integers passed as numbers must be safe integers');
  }
  return { kind: 'integer', value: BigInt(value) };
}

export function bulkString(value: string | Uint8Array): RespBulkString {
  return { kind: 'bulk-string', value: toBuffer(value) };
}

export function nullBulkString(): RespNullBulkString {
  return { kind: 'null-bulk-string' };
}

export function array<TValue extends RespValue>(items: readonly TValue[], streamed = false): RespArray<TValue> {
  return streamed ? { kind: 'array', items, streamed: true } : { kind: 'array', items };
}

export function nullArray(): RespNullArray {
  return { kind: 'null-array' };
}

export function nullValue(): RespNull {
  return { kind: 'null' };
}

export function boolean(value: boolean): RespBoolean {
  return { kind: 'boolean', value };
}

export function double(value: number): RespDouble {
  return { kind: 'double', value };
}

export function bigNumber(value: string | bigint): RespBigNumber {
  return { kind: 'big-number', value: String(value) };
}

export function bulkError(value: string | Uint8Array): RespBulkError {
  return { kind: 'bulk-error', value: toBuffer(value) };
}

export function verbatimString(format: string, value: string | Uint8Array): RespVerbatimString {
  return { kind: 'verbatim-string', format, value: toBuffer(value) };
}

export function map<TKey extends RespValue, TValue extends RespValue>(
  entries: readonly RespMapEntry<TKey, TValue>[],
  streamed = false,
): RespMap<TKey, TValue> {
  return streamed ? { kind: 'map', entries, streamed: true } : { kind: 'map', entries };
}

export function attribute<TValue extends RespValue, TKey extends RespValue, TEntryValue extends RespValue>(
  entries: readonly RespMapEntry<TKey, TEntryValue>[],
  value: TValue,
): RespAttribute<TValue, TKey, TEntryValue> {
  return { kind: 'attribute', entries, value };
}

export function set<TValue extends RespValue>(items: readonly TValue[], streamed = false): RespSet<TValue> {
  return streamed ? { kind: 'set', items, streamed: true } : { kind: 'set', items };
}

export function push(items: RespPush['items']): RespPush {
  return { kind: 'push', items };
}

export function streamedBulkString(chunks: readonly Uint8Array[]): RespStreamedBulkString {
  return {
    kind: 'streamed-bulk-string',
    chunks: chunks.map((chunk) => Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)),
  };
}

export function command<const Items extends readonly RespCommandArgument[]>(
  items: Items,
): Omit<RespArray<RespBulkString>, 'items'> & {
  readonly items: { readonly [Index in keyof Items]: RespBulkString };
};
export function command(items: readonly RespCommandArgument[]): RespArray<RespBulkString> {
  if (items.length === 0) {
    throw new TypeError('A Redis command must contain at least its command name');
  }
  return { kind: 'array', items: items.map((item) => bulkString(commandItem(item))) };
}
