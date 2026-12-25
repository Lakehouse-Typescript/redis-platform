import { utf8Length, writeAscii, writeBytes } from './bytes.js';
import { RespProtocolError } from './errors.js';
import type { RespCommandArgument } from './types.js';

export const defaultMaxAggregateElements = 1_000_000;

/** A validated command with its encoded size, ready to write into a buffer. */
export interface MeasuredCommand {
  readonly items: readonly (string | Uint8Array)[];
  readonly itemBytes: readonly number[];
  readonly length: number;
}

export function measureCommand(
  args: readonly RespCommandArgument[],
  maxOutputBytes: number,
  maxAggregateElements = defaultMaxAggregateElements,
): MeasuredCommand {
  validateAggregateCount(args.length, maxAggregateElements);
  const items: (string | Uint8Array)[] = [];
  const itemBytes: number[] = [];
  let length = headerBytes(args.length);
  assertCommandFits(length, maxOutputBytes);
  for (const argument of args) {
    const item = commandItem(argument);
    const payloadBytes = typeof item === 'string' ? utf8Length(item) : item.byteLength;
    length += headerBytes(payloadBytes) + payloadBytes + 2;
    assertCommandFits(length, maxOutputBytes);
    items.push(item);
    itemBytes.push(payloadBytes);
  }
  return { items, itemBytes, length };
}

/** Writes a command and returns the offset after it. */
export function writeCommand(command: MeasuredCommand, output: Buffer, start: number): number {
  const { items, itemBytes } = command;
  let offset = writeHeader(output, start, 0x2a, items.length);
  for (let index = 0; index < items.length; index += 1) {
    const item = items[index]!;
    const payloadBytes = itemBytes[index]!;
    offset = writeHeader(output, offset, 0x24, payloadBytes);
    if (typeof item !== 'string') {
      offset = writeBytes(output, offset, item);
    } else if (item.length === payloadBytes) {
      // Every character takes one UTF-8 byte only when the text is ASCII.
      offset = writeAscii(output, offset, item);
    } else {
      offset += output.write(item, offset, 'utf8');
    }
    output[offset] = 0x0d;
    output[offset + 1] = 0x0a;
    offset += 2;
  }
  return offset;
}

export function validateAggregateCount(count: number, maximum: number): void {
  if (!Number.isSafeInteger(count) || count < 0 || count > maximum) {
    throw new RespProtocolError(`RESP aggregate has an invalid element count: ${count}`);
  }
}

function headerBytes(count: number): number {
  return (count < 10 ? 1 : count < 100 ? 2 : String(count).length) + 3;
}

function writeHeader(output: Buffer, start: number, prefix: number, count: number): number {
  let offset = start;
  output[offset++] = prefix;
  if (count < 10) {
    output[offset++] = 0x30 + count;
  } else {
    offset = writeAscii(output, offset, String(count));
  }
  output[offset++] = 0x0d;
  output[offset++] = 0x0a;
  return offset;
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
