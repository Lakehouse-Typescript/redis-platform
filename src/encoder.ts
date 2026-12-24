import { RespProtocolError } from './errors.js';
import type {
  RespCommandArgument,
  RespEncoderOptions,
  RespMapEntry,
  RespProtocolVersion,
  RespValue,
} from './types.js';

const defaultMaxDepth = 128;
const defaultMaxAggregateElements = 1_000_000;
const defaultMaxOutputBytes = 512 * 1024 * 1024 + 1024 * 1024;
const int64Min = -(1n << 63n);
const int64Max = (1n << 63n) - 1n;

class BufferCollector {
  private readonly chunks: Buffer[] = [];
  private length = 0;

  constructor(private readonly maxBytes: number) {}

  append(chunk: Buffer | string): void {
    const buffer = typeof chunk === 'string' ? Buffer.from(chunk, 'ascii') : chunk;
    if (buffer.length > this.maxBytes - this.length) {
      throw new RespProtocolError(`Encoded RESP value exceeds the ${this.maxBytes}-byte output limit`);
    }
    this.chunks.push(buffer);
    this.length += buffer.length;
  }

  toBuffer(): Buffer {
    return Buffer.concat(this.chunks, this.length);
  }
}

export function encodeRespValue(value: RespValue, options: RespEncoderOptions = {}): Buffer {
  const maxDepth = options.maxDepth ?? defaultMaxDepth;
  const maxAggregateElements = options.maxAggregateElements ?? defaultMaxAggregateElements;
  const maxOutputBytes = options.maxOutputBytes ?? defaultMaxOutputBytes;
  const protocolVersion = options.protocolVersion ?? 3;
  validateLimit(maxDepth, 'maxDepth', 1);
  validateLimit(maxAggregateElements, 'maxAggregateElements', 0);
  validateLimit(maxOutputBytes, 'maxOutputBytes', 1);
  validateProtocolVersion(protocolVersion);

  const output = new BufferCollector(maxOutputBytes);
  writeValue(value, output, protocolVersion, maxDepth, maxAggregateElements, 0, true);
  return output.toBuffer();
}

export function encodeCommand(args: readonly RespCommandArgument[], options: RespEncoderOptions = {}): Buffer {
  if (args.length === 0) {
    throw new TypeError('A Redis command must contain at least its command name');
  }
  const maxAggregateElements = options.maxAggregateElements ?? defaultMaxAggregateElements;
  validateLimit(maxAggregateElements, 'maxAggregateElements', 0);
  validateAggregateCount(args.length, maxAggregateElements);
  const maxOutputBytes = options.maxOutputBytes ?? defaultMaxOutputBytes;
  validateLimit(maxOutputBytes, 'maxOutputBytes', 1);

  const items: (string | Uint8Array)[] = [];
  const headers: string[] = [];
  const prefix = `*${args.length}\r\n`;
  let length = prefix.length;
  assertCommandFits(length, maxOutputBytes);
  for (const argument of args) {
    const item = commandItem(argument);
    const payloadBytes = typeof item === 'string' ? Buffer.byteLength(item, 'utf8') : item.byteLength;
    const header = `$${payloadBytes}\r\n`;
    length += header.length + payloadBytes + 2;
    assertCommandFits(length, maxOutputBytes);
    items.push(item);
    headers.push(header);
  }

  const output = Buffer.allocUnsafe(length);
  let offset = output.write(prefix, 0, 'latin1');
  for (const [index, item] of items.entries()) {
    offset += output.write(headers[index]!, offset, 'latin1');
    if (typeof item === 'string') {
      offset += output.write(item, offset, 'utf8');
    } else {
      output.set(item, offset);
      offset += item.byteLength;
    }
    output[offset] = 0x0d;
    output[offset + 1] = 0x0a;
    offset += 2;
  }
  return output;
}

function commandItem(argument: RespCommandArgument): string | Uint8Array {
  if (typeof argument === 'string' || argument instanceof Uint8Array) {
    return argument;
  }
  if (typeof argument === 'number') {
    if (!Number.isFinite(argument)) {
      throw new TypeError('Redis command number arguments must be finite');
    }
    return String(argument);
  }
  if (typeof argument === 'bigint') {
    return String(argument);
  }
  throw new TypeError('Redis command arguments must be strings, numbers, bigints, or byte arrays');
}

function assertCommandFits(length: number, maximumBytes: number): void {
  if (length > maximumBytes) {
    throw new RespProtocolError(`Encoded RESP command exceeds the ${maximumBytes}-byte output limit`);
  }
}

function writeValue(
  value: RespValue,
  output: BufferCollector,
  protocolVersion: RespProtocolVersion,
  maxDepth: number,
  maxAggregateElements: number,
  depth: number,
  topLevelValue: boolean,
): void {
  if (depth > maxDepth) {
    throw new RespProtocolError(`RESP value exceeds the maximum nesting depth of ${maxDepth}`);
  }
  switch (value.kind) {
    case 'simple-string':
      writeLine(output, '+', value.value);
      return;
    case 'simple-error':
      writeLine(output, '-', value.value);
      return;
    case 'integer':
      if (value.value < int64Min || value.value > int64Max) {
        throw new RangeError('RESP integers must fit in a signed 64-bit integer');
      }
      output.append(`:${value.value}\r\n`);
      return;
    case 'bulk-string':
      writeBulk(output, '$', value.value);
      return;
    case 'null-bulk-string':
      output.append('$-1\r\n');
      return;
    case 'array':
      writeAggregate(output, '*', value.items, value.streamed === true, protocolVersion, maxDepth, maxAggregateElements, depth);
      return;
    case 'null-array':
      output.append('*-1\r\n');
      return;
    case 'null':
      requireResp3(protocolVersion, value.kind);
      output.append('_\r\n');
      return;
    case 'boolean':
      requireResp3(protocolVersion, value.kind);
      output.append(value.value ? '#t\r\n' : '#f\r\n');
      return;
    case 'double':
      requireResp3(protocolVersion, value.kind);
      output.append(`,${formatDouble(value.value)}\r\n`);
      return;
    case 'big-number':
      requireResp3(protocolVersion, value.kind);
      if (!/^[+-]?[0-9]+$/.test(value.value)) {
        throw new TypeError('RESP big numbers must be signed decimal integers');
      }
      output.append(`(${value.value}\r\n`);
      return;
    case 'bulk-error':
      requireResp3(protocolVersion, value.kind);
      writeBulk(output, '!', value.value);
      return;
    case 'verbatim-string': {
      requireResp3(protocolVersion, value.kind);
      validateVerbatimFormat(value.format);
      const length = value.value.length + 4;
      output.append(`=${length}\r\n${value.format}:`);
      output.append(value.value);
      output.append('\r\n');
      return;
    }
    case 'map':
      requireResp3(protocolVersion, value.kind);
      writeMap(output, value.entries, value.streamed === true, protocolVersion, maxDepth, maxAggregateElements, depth);
      return;
    case 'attribute':
      requireResp3(protocolVersion, value.kind);
      validateAggregateCount(value.entries.length, maxAggregateElements);
      output.append(`|${value.entries.length}\r\n`);
      writeEntries(value.entries, output, protocolVersion, maxDepth, maxAggregateElements, depth + 1);
      writeValue(value.value, output, protocolVersion, maxDepth, maxAggregateElements, depth + 1, topLevelValue);
      return;
    case 'set':
      requireResp3(protocolVersion, value.kind);
      writeAggregate(output, '~', value.items, value.streamed === true, protocolVersion, maxDepth, maxAggregateElements, depth);
      return;
    case 'push': {
      requireResp3(protocolVersion, value.kind);
      if (!topLevelValue) {
        throw new RespProtocolError('RESP push values must be top-level values');
      }
      const pushType = value.items[0];
      if (pushType === undefined || (pushType.kind !== 'simple-string' && pushType.kind !== 'bulk-string')) {
        throw new RespProtocolError('RESP push values must begin with a string item');
      }
      writeAggregate(output, '>', value.items, false, protocolVersion, maxDepth, maxAggregateElements, depth);
      return;
    }
    case 'streamed-bulk-string':
      requireResp3(protocolVersion, value.kind);
      output.append('$?\r\n');
      for (const chunk of value.chunks) {
        if (chunk.length === 0) {
          continue;
        }
        output.append(`;${chunk.length}\r\n`);
        output.append(chunk);
        output.append('\r\n');
      }
      output.append(';0\r\n');
      return;
    default:
      assertNever(value);
  }
}

function writeAggregate(
  output: BufferCollector,
  prefix: '*' | '~' | '>',
  items: readonly RespValue[],
  streamed: boolean,
  protocolVersion: RespProtocolVersion,
  maxDepth: number,
  maxAggregateElements: number,
  depth: number,
): void {
  validateAggregateCount(items.length, maxAggregateElements);
  if (streamed) {
    requireResp3(protocolVersion, 'streamed aggregate');
    output.append(`${prefix}?\r\n`);
  } else {
    output.append(`${prefix}${items.length}\r\n`);
  }
  for (const item of items) {
    writeValue(item, output, protocolVersion, maxDepth, maxAggregateElements, depth + 1, false);
  }
  if (streamed) {
    output.append('.\r\n');
  }
}

function writeMap(
  output: BufferCollector,
  entries: readonly RespMapEntry[],
  streamed: boolean,
  protocolVersion: RespProtocolVersion,
  maxDepth: number,
  maxAggregateElements: number,
  depth: number,
): void {
  validateAggregateCount(entries.length, maxAggregateElements);
  if (streamed) {
    output.append('%?\r\n');
  } else {
    output.append(`%${entries.length}\r\n`);
  }
  writeEntries(entries, output, protocolVersion, maxDepth, maxAggregateElements, depth + 1);
  if (streamed) {
    output.append('.\r\n');
  }
}

function writeEntries(
  entries: readonly RespMapEntry[],
  output: BufferCollector,
  protocolVersion: RespProtocolVersion,
  maxDepth: number,
  maxAggregateElements: number,
  depth: number,
): void {
  for (const [key, value] of entries) {
    writeValue(key, output, protocolVersion, maxDepth, maxAggregateElements, depth, false);
    writeValue(value, output, protocolVersion, maxDepth, maxAggregateElements, depth, false);
  }
}

function writeBulk(output: BufferCollector, prefix: '$' | '!', value: Buffer): void {
  output.append(`${prefix}${value.length}\r\n`);
  output.append(value);
  output.append('\r\n');
}

function writeLine(output: BufferCollector, prefix: '+' | '-', value: Buffer): void {
  if (value.includes(0x0d) || value.includes(0x0a)) {
    throw new TypeError('RESP simple strings and errors cannot contain CR or LF bytes');
  }
  output.append(prefix);
  output.append(value);
  output.append('\r\n');
}

function formatDouble(value: number): string {
  if (Number.isNaN(value)) {
    return 'nan';
  }
  if (value === Number.POSITIVE_INFINITY) {
    return 'inf';
  }
  if (value === Number.NEGATIVE_INFINITY) {
    return '-inf';
  }
  return Object.is(value, -0) ? '-0' : String(value);
}

function validateVerbatimFormat(format: string): void {
  if (!/^[\x21-\x7e]{3}$/.test(format)) {
    throw new TypeError('RESP verbatim string formats must be exactly three printable ASCII characters');
  }
}

function validateAggregateCount(count: number, maximum: number): void {
  if (!Number.isSafeInteger(count) || count < 0 || count > maximum) {
    throw new RespProtocolError(`RESP aggregate has an invalid element count: ${count}`);
  }
}

function requireResp3(protocolVersion: RespProtocolVersion, kind: string): void {
  if (protocolVersion !== 3) {
    throw new RespProtocolError(`${kind} values require RESP3`);
  }
}

function validateProtocolVersion(version: RespProtocolVersion): void {
  if (version !== 2 && version !== 3) {
    throw new TypeError('RESP protocolVersion must be 2 or 3');
  }
}

function validateLimit(value: number, name: string, minimum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be a safe integer of at least ${minimum}`);
  }
}

function assertNever(value: never): never {
  throw new RespProtocolError(`Unsupported RESP value kind: ${String((value as { kind?: unknown }).kind)}`);
}
