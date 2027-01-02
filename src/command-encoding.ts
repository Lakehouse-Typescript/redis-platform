import { utf8Length, writeAscii, writeBytes } from './bytes.js';
import { RespProtocolError } from './errors.js';
import type { RespCommandArgument } from './types.js';

export const defaultMaxAggregateElements = 1_000_000;

type CommandItem = string | Uint8Array;

/** Keep measured arguments flat so a pipeline needs no per-command scratch arrays. */
export class CommandBatch {
  private readonly items: CommandItem[] = [];
  private readonly itemBytes: number[] = [];
  private readonly ends: number[] = [];
  length = 0;

  append(args: readonly RespCommandArgument[], maxOutputBytes: number, maxAggregateElements = defaultMaxAggregateElements): void {
    validateAggregateCount(args.length, maxAggregateElements);
    this.length += measureCommand(args, maxOutputBytes, this.items, this.itemBytes);
    this.ends.push(this.items.length);
  }

  encode(): Buffer {
    const output = Buffer.allocUnsafe(this.length);
    let offset = 0;
    let start = 0;
    for (const end of this.ends) {
      offset = writeCommand(output, offset, this.items, this.itemBytes, start, end);
      start = end;
    }
    return output;
  }
}

/** A single command does not need batch metadata. */
export function encodeSingleCommand(
  args: readonly RespCommandArgument[],
  maxOutputBytes: number,
  maxAggregateElements = defaultMaxAggregateElements,
): Buffer {
  validateAggregateCount(args.length, maxAggregateElements);
  // Bound upfront allocation since a large command may hit the byte limit early.
  const capacity = Math.min(args.length, 64);
  const items = new Array<CommandItem>(capacity);
  const itemBytes = new Array<number>(capacity);
  const length = measureCommand(args, maxOutputBytes, items, itemBytes, 0);
  const output = Buffer.allocUnsafe(length);
  writeCommand(output, 0, items, itemBytes, 0, items.length);
  return output;
}

function measureCommand(
  args: readonly RespCommandArgument[],
  maxOutputBytes: number,
  items: CommandItem[],
  itemBytes: number[],
  index = items.length,
): number {
  const count = args.length;
  const expectedEnd = index + count;
  let length = headerBytes(count);
  assertCommandFits(length, maxOutputBytes);
  for (const argument of args) {
    const item = commandItem(argument);
    const payloadBytes = typeof item === 'string' ? utf8Length(item) : item.byteLength;
    length += headerBytes(payloadBytes) + payloadBytes + 2;
    assertCommandFits(length, maxOutputBytes);
    items[index] = item;
    itemBytes[index++] = payloadBytes;
  }
  if (index !== expectedEnd) {
    throw new TypeError('Redis command argument count changed during encoding');
  }
  return length;
}

function writeCommand(
  output: Buffer,
  offset: number,
  items: readonly CommandItem[],
  itemBytes: readonly number[],
  start: number,
  end: number,
): number {
  offset = writeHeader(output, offset, 0x2a, end - start);
  for (let index = start; index < end; index += 1) {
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
    output[offset++] = 0x0d;
    output[offset++] = 0x0a;
  }
  return offset;
}

export function validateAggregateCount(count: number, maximum: number): void {
  if (!Number.isSafeInteger(count) || count < 0 || count > maximum) {
    throw new RespProtocolError(`RESP aggregate has an invalid element count: ${count}`);
  }
}

export function headerBytes(count: number): number {
  return (count < 10 ? 1 : count < 100 ? 2 : count < 1000 ? 3 : String(count).length) + 3;
}

export function writeHeader(output: Buffer, start: number, prefix: number, count: number): number {
  let offset = start;
  output[offset++] = prefix;
  if (count < 10) {
    output[offset++] = 0x30 + count;
  } else if (count < 1000) {
    if (count >= 100) {
      output[offset++] = 0x30 + Math.trunc(count / 100);
    }
    output[offset++] = 0x30 + Math.trunc(count / 10) % 10;
    output[offset++] = 0x30 + count % 10;
  } else {
    offset = writeAscii(output, offset, String(count));
  }
  output[offset++] = 0x0d;
  output[offset++] = 0x0a;
  return offset;
}

export function commandItem(argument: RespCommandArgument): CommandItem {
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
