import { hasLineBreak, writeAscii, writeBytes } from './bytes.js';
import { CommandBatch, defaultMaxAggregateElements, encodeSingleCommand, headerBytes, validateAggregateCount, writeHeader } from './command-encoding.js';
import { RespProtocolError } from './errors.js';
import type {
  RespCommandArgument,
  RespEncoderOptions,
  RespMapEntry,
  RespProtocolVersion,
  RespValue,
} from './types.js';

const defaultMaxDepth = 128;
const defaultMaxOutputBytes = 512 * 1024 * 1024 + 1024 * 1024;
const int64Min = -(1n << 63n);
const int64Max = (1n << 63n) - 1n;

/** Runs of protocol text are joined up to this length before they are stored. */
const maxTextRun = 4096;

class OutputCollector {
  private readonly parts: (Buffer | string)[] = [];
  private text = '';
  private length = 0;

  constructor(private readonly maxBytes: number) {}

  /** Adds payload bytes, or protocol text made only of ASCII characters. */
  append(chunk: Buffer | string): void {
    if (chunk.length > this.maxBytes - this.length) {
      throw new RespProtocolError(`Encoded RESP value exceeds the ${this.maxBytes}-byte output limit`);
    }
    this.length += chunk.length;
    if (typeof chunk === 'string') {
      this.text += chunk;
      if (this.text.length >= maxTextRun) this.storeText();
      return;
    }
    this.storeText();
    this.parts.push(chunk);
  }

  toBuffer(): Buffer {
    this.storeText();
    const output = Buffer.allocUnsafe(this.length);
    let offset = 0;
    for (const part of this.parts) {
      offset = typeof part === 'string' ? writeAscii(output, offset, part) : writeBytes(output, offset, part);
    }
    return output;
  }

  private storeText(): void {
    if (this.text !== '') {
      this.parts.push(this.text);
      this.text = '';
    }
  }
}

export function encodeRespValue(value: RespValue, options: RespEncoderOptions = {}): Buffer {
  const maxDepth = options.maxDepth ?? defaultMaxDepth;
  const protocolVersion = options.protocolVersion ?? 3;
  validateLimit(maxDepth, 'maxDepth', 1);
  const maxAggregateElements = aggregateLimit(options);
  const maxOutputBytes = outputLimit(options);
  validateProtocolVersion(protocolVersion);

  // Common standalone replies have an exact size and need no intermediate parts.
  switch (value.kind) {
    case 'simple-string':
    case 'simple-error': {
      const bytes = value.value;
      validateLine(bytes);
      const output = allocateReply(bytes.length + 3, maxOutputBytes);
      output[0] = value.kind === 'simple-string' ? 0x2b : 0x2d;
      return finishPayload(output, 1, bytes);
    }
    case 'bulk-string': {
      const bytes = value.value;
      const output = allocateReply(headerBytes(bytes.length) + bytes.length + 2, maxOutputBytes);
      return finishPayload(output, writeHeader(output, 0, 0x24, bytes.length), bytes);
    }
    case 'integer': {
      const line = integerLine(value.value);
      const output = allocateReply(line.length, maxOutputBytes);
      writeAscii(output, 0, line);
      return output;
    }
  }

  const output = new OutputCollector(maxOutputBytes);
  writeValue(value, output, protocolVersion, maxDepth, maxAggregateElements, 0, true);
  return output.toBuffer();
}

export function encodeCommand(args: readonly RespCommandArgument[], options: RespEncoderOptions = {}): Buffer {
  if (args.length === 0) {
    throw new TypeError('A Redis command must contain at least its command name');
  }
  const maxAggregateElements = aggregateLimit(options);
  return encodeSingleCommand(args, outputLimit(options), maxAggregateElements);
}

/** Encode a pipeline in one buffer. The byte limit covers all commands together. */
export function encodePipeline(commands: readonly (readonly RespCommandArgument[])[], options: RespEncoderOptions = {}): Buffer {
  const maxAggregateElements = aggregateLimit(options);
  const maxOutputBytes = outputLimit(options);

  const batch = new CommandBatch();
  for (const args of commands) {
    if (args.length === 0) throw new TypeError('A Redis command must contain at least its command name');
    batch.append(args, maxOutputBytes - batch.length, maxAggregateElements);
  }
  return batch.encode();
}

function writeValue(
  value: RespValue,
  output: OutputCollector,
  protocolVersion: RespProtocolVersion,
  maxDepth: number,
  maxAggregateElements: number,
  depth: number,
  topLevelValue: boolean,
): void {
  // Count a collection when it opens, even when it has no children.
  if (depth >= maxDepth && (value.kind === 'array' || value.kind === 'set'
    || value.kind === 'map' || value.kind === 'attribute' || value.kind === 'push')) {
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
      output.append(integerLine(value.value));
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
  output: OutputCollector,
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
  output: OutputCollector,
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
  output: OutputCollector,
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

function writeBulk(output: OutputCollector, prefix: '$' | '!', value: Buffer): void {
  output.append(`${prefix}${value.length}\r\n`);
  output.append(value);
  output.append('\r\n');
}

function allocateReply(length: number, maxBytes: number): Buffer {
  if (length > maxBytes) {
    throw new RespProtocolError(`Encoded RESP value exceeds the ${maxBytes}-byte output limit`);
  }
  return Buffer.allocUnsafe(length);
}

function finishPayload(output: Buffer, offset: number, bytes: Buffer): Buffer {
  const end = writeBytes(output, offset, bytes);
  output[end] = 0x0d;
  output[end + 1] = 0x0a;
  return output;
}

function integerLine(value: bigint): string {
  if (value < int64Min || value > int64Max) {
    throw new RangeError('RESP integers must fit in a signed 64-bit integer');
  }
  return `:${value}\r\n`;
}

function validateLine(value: Buffer): void {
  if (hasLineBreak(value)) {
    throw new TypeError('RESP simple strings and errors cannot contain CR or LF bytes');
  }
}

function writeLine(output: OutputCollector, prefix: '+' | '-', value: Buffer): void {
  validateLine(value);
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

function aggregateLimit(options: RespEncoderOptions): number {
  return validateLimit(options.maxAggregateElements ?? defaultMaxAggregateElements, 'maxAggregateElements', 0);
}

function outputLimit(options: RespEncoderOptions): number {
  return validateLimit(options.maxOutputBytes ?? defaultMaxOutputBytes, 'maxOutputBytes', 1);
}

function validateLimit(value: number, name: string, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be a safe integer of at least ${minimum}`);
  }
  return value;
}

function assertNever(value: never): never {
  throw new RespProtocolError(`Unsupported RESP value kind: ${String((value as { kind?: unknown }).kind)}`);
}
