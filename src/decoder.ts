import { copyRange, isAscii } from './bytes.js';
import { RespProtocolError, RespUnexpectedEofError } from './errors.js';
import type {
  RespDecoderOptions,
  RespMapEntry,
  RespProtocolVersion,
  RespPush,
  RespValue,
} from './types.js';

const defaultMaxBulkStringBytes = 512 * 1024 * 1024;
const defaultMaxLineBytes = 64 * 1024;
const defaultMaxAggregateElements = 1_000_000;
const defaultMaxTotalAggregateElements = 1_000_000;
const defaultMaxStreamedChunks = 65_536;
const defaultMaxDepth = 128;
const defaultMaxFrameBytes = 512 * 1024 * 1024 + 1024 * 1024;
const defaultMaxBufferedBytes = 64 * 1024;
/** Decimal integers of up to this many digits are always safe integers. */
const maxSafeDigits = 15;
const maxSignedInt64 = (1n << 63n) - 1n;
const minSignedInt64 = -(1n << 63n);

const NEED_MORE = Symbol('need-more');
const NO_VALUE = Symbol('no-value');

type TryValueResult = RespValue | typeof NEED_MORE | typeof NO_VALUE;

interface DecoderLimits {
  readonly protocolVersion: RespProtocolVersion;
  readonly allowEmptyLines: boolean;
  readonly maxBulkStringBytes: number;
  readonly maxLineBytes: number;
  readonly maxAggregateElements: number;
  readonly maxTotalAggregateElements: number;
  readonly maxStreamedChunks: number;
  readonly maxDepth: number;
  readonly maxFrameBytes: number;
  readonly maxBufferedBytes: number;
}

class BufferAccumulator {
  private buffer: Buffer | undefined;
  private used = 0;

  constructor(private readonly maximum: number) {}

  get length(): number {
    return this.used;
  }

  appendByte(value: number): void {
    this.reserve(1);
    this.buffer![this.used] = value;
    this.used += 1;
  }

  append(value: Buffer, start = 0, end = value.length): void {
    const length = end - start;
    if (length === 0) {
      return;
    }
    this.reserve(length);
    value.copy(this.buffer!, this.used, start, end);
    this.used += length;
  }

  finish(): Buffer {
    return this.buffer === undefined ? Buffer.alloc(0) : this.buffer.subarray(0, this.used);
  }

  private reserve(additionalBytes: number): void {
    if (additionalBytes > this.maximum - this.used) {
      throw new RespProtocolError(`RESP payload exceeds the ${this.maximum}-byte limit`);
    }
    const required = this.used + additionalBytes;
    if (this.buffer !== undefined && this.buffer.length >= required) {
      return;
    }
    let capacity = this.buffer?.length ?? 0;
    capacity = Math.min(this.maximum, Math.max(64, capacity));
    while (capacity < required) {
      capacity = Math.min(this.maximum, Math.max(required, capacity * 2));
    }
    const grown = Buffer.allocUnsafe(capacity);
    this.buffer?.copy(grown, 0, 0, this.used);
    this.buffer = grown;
  }
}

class ByteQueue {
  private readonly chunks: (Buffer | undefined)[] = [];
  private chunkIndex = 0;
  private firstChunkOffset = 0;
  private size = 0;
  private activeLine: BufferAccumulator | undefined;
  private lineSawCarriageReturn = false;
  totalConsumed = 0;

  constructor(private readonly maxBufferedBytes: number, private readonly maxLineBytes: number) {}

  get bufferedBytes(): number {
    return this.size;
  }

  get hasPartialLine(): boolean {
    return this.activeLine !== undefined;
  }

  append(value: Uint8Array): void {
    if (value.length === 0) {
      return;
    }
    if (value.length > this.maxBufferedBytes - this.size) {
      throw new RespProtocolError(`Buffered RESP input exceeds the ${this.maxBufferedBytes}-byte limit`);
    }
    this.chunks.push(Buffer.isBuffer(value) ? value : Buffer.from(value));
    this.size += value.length;
  }

  readByte(): number | undefined {
    const chunk = this.chunks[this.chunkIndex];
    if (chunk === undefined) {
      return undefined;
    }
    const value = chunk[this.firstChunkOffset];
    this.advance(chunk, 1);
    return value;
  }

  /**
   * Reads a short decimal line that is complete in the current chunk. Returns
   * `undefined` without consuming input for every other line, valid or not, so
   * that `readLine()` can handle it.
   */
  readDecimal(allowNegative: boolean): number | undefined {
    const chunk = this.chunks[this.chunkIndex];
    if (chunk === undefined) {
      return undefined;
    }
    const start = this.firstChunkOffset;
    const negative = allowNegative && chunk[start] === 0x2d;
    const firstDigit = negative ? start + 1 : start;
    const end = Math.min(chunk.length, firstDigit + maxSafeDigits);
    let index = firstDigit;
    let value = 0;
    while (index < end) {
      const digit = chunk[index]! - 0x30;
      if (digit < 0 || digit > 9) {
        break;
      }
      value = value * 10 + digit;
      index += 1;
    }
    if (index === firstDigit || index - start > this.maxLineBytes || index + 1 >= chunk.length
      || chunk[index] !== 0x0d || chunk[index + 1] !== 0x0a) {
      return undefined;
    }
    this.advance(chunk, index + 2 - start);
    return negative ? -value : value;
  }

  /** Copies a bulk payload when it and its CRLF are complete in the current chunk. */
  readCompletePayload(length: number): Buffer | undefined {
    const chunk = this.chunks[this.chunkIndex];
    if (chunk === undefined) {
      return undefined;
    }
    const start = this.firstChunkOffset;
    const end = start + length;
    if (end + 2 > chunk.length || chunk[end] !== 0x0d || chunk[end + 1] !== 0x0a) {
      return undefined;
    }
    const payload = copyRange(chunk, start, end);
    this.advance(chunk, length + 2);
    return payload;
  }

  /** Copies a line when it and its CRLF are complete in the current chunk. */
  readCompleteLine(): Buffer | undefined {
    const chunk = this.chunks[this.chunkIndex];
    if (chunk === undefined) {
      return undefined;
    }
    const start = this.firstChunkOffset;
    const delimiter = findLineDelimiter(chunk, start);
    if (delimiter < 0) {
      return undefined;
    }
    if (delimiter - start > this.maxLineBytes) {
      throw new RespProtocolError(`RESP payload exceeds the ${this.maxLineBytes}-byte limit`);
    }
    if (chunk[delimiter] === 0x0a) {
      throw new RespProtocolError('RESP lines must end with CRLF, not LF');
    }
    if (delimiter + 1 === chunk.length) {
      return undefined;
    }
    if (chunk[delimiter + 1] !== 0x0a) {
      throw new RespProtocolError('RESP lines must end with CRLF');
    }
    const line = copyRange(chunk, start, delimiter);
    this.advance(chunk, delimiter + 2 - start);
    return line;
  }

  readAvailable(maximumBytes: number): Buffer | undefined {
    if (!Number.isSafeInteger(maximumBytes) || maximumBytes < 0) {
      throw new RespProtocolError('Invalid RESP byte count');
    }
    if (this.size === 0 || maximumBytes === 0) {
      return undefined;
    }
    return this.readBytes(Math.min(maximumBytes, this.size));
  }

  readBytes(length: number): Buffer | undefined {
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new RespProtocolError('Invalid RESP byte count');
    }
    if (this.size < length) {
      return undefined;
    }
    if (length === 0) {
      return Buffer.alloc(0);
    }
    const first = this.chunks[this.chunkIndex];
    if (first === undefined) {
      throw new Error('RESP byte queue accounting error');
    }
    const firstAvailable = first.length - this.firstChunkOffset;
    if (firstAvailable >= length) {
      const result = first.subarray(this.firstChunkOffset, this.firstChunkOffset + length);
      this.consume(length);
      return result;
    }

    const result = Buffer.allocUnsafe(length);
    let written = 0;
    while (written < length) {
      const chunk = this.chunks[this.chunkIndex];
      if (chunk === undefined) {
        throw new Error('RESP byte queue accounting error');
      }
      const available = chunk.length - this.firstChunkOffset;
      const count = Math.min(available, length - written);
      chunk.copy(result, written, this.firstChunkOffset, this.firstChunkOffset + count);
      written += count;
      this.consume(count);
    }
    return result;
  }

  readLine(): Buffer | undefined {
    if (!this.lineSawCarriageReturn && (this.activeLine?.length ?? 0) === 0) {
      const line = this.readCompleteLine();
      if (line !== undefined) {
        this.activeLine = undefined;
        return line;
      }
    }
    this.activeLine ??= new BufferAccumulator(this.maxLineBytes);
    while (true) {
      // Copy long spans at once. Leave delimiters to the byte path so CRLF
      // split across chunks follows the same checks as a contiguous pair.
      const chunk = this.chunks[this.chunkIndex];
      const start = this.firstChunkOffset;
      if (!this.lineSawCarriageReturn && chunk !== undefined && chunk.length - start > 32) {
        const delimiter = findLineDelimiter(chunk, start);
        const end = delimiter < 0 ? chunk.length : delimiter;
        this.activeLine.append(chunk, start, end);
        this.advance(chunk, end - start);
        if (delimiter < 0) {
          continue;
        }
      }
      const byte = this.readByte();
      if (byte === undefined) {
        return undefined;
      }
      if (this.lineSawCarriageReturn) {
        if (byte !== 0x0a) {
          throw new RespProtocolError('RESP lines must end with CRLF');
        }
        const line = this.activeLine.finish();
        this.activeLine = undefined;
        this.lineSawCarriageReturn = false;
        return line;
      }
      if (byte === 0x0a) {
        throw new RespProtocolError('RESP lines must end with CRLF, not LF');
      }
      if (byte === 0x0d) {
        this.lineSawCarriageReturn = true;
      } else {
        this.activeLine.appendByte(byte);
      }
    }
  }

  private consume(length: number): void {
    if (length < 0 || length > this.size) {
      throw new Error('RESP byte queue accounting error');
    }
    let remaining = length;
    while (remaining > 0) {
      const chunk = this.chunks[this.chunkIndex];
      if (chunk === undefined) {
        throw new Error('RESP byte queue accounting error');
      }
      const available = chunk.length - this.firstChunkOffset;
      const count = Math.min(available, remaining);
      this.advance(chunk, count);
      remaining -= count;
    }
  }

  /** Consumes bytes that are known to be in the current chunk. */
  private advance(chunk: Buffer, count: number): void {
    this.firstChunkOffset += count;
    this.size -= count;
    this.totalConsumed += count;
    if (this.firstChunkOffset !== chunk.length) {
      return;
    }
    this.chunks[this.chunkIndex++] = undefined;
    this.firstChunkOffset = 0;
    if (this.chunkIndex === this.chunks.length) {
      this.chunks.length = 0;
      this.chunkIndex = 0;
    } else if (this.chunkIndex >= 1024 && this.chunkIndex * 2 >= this.chunks.length) {
      this.chunks.splice(0, this.chunkIndex);
      this.chunkIndex = 0;
    }
  }
}

interface AggregateFrame {
  readonly kind: 'array' | 'map' | 'set' | 'push' | 'attribute';
  readonly streamed: boolean;
  remaining: number | null;
  readonly values: RespValue[];
}

interface LinePending {
  readonly kind: 'line';
  readonly prefix: '+' | '-' | ':' | '_' | '#' | ',' | '(';
}

interface BulkPending {
  readonly kind: 'bulk';
  readonly prefix: '$' | '!' | '=';
  phase: 'length' | 'payload' | 'terminator';
  length: number | undefined;
  received: number;
  payload: BufferAccumulator | undefined;
}

interface StreamedBulkPending {
  readonly kind: 'streamed-bulk';
  phase: 'marker' | 'length' | 'payload' | 'terminator';
  length: number | undefined;
  received: number;
  payload: BufferAccumulator | undefined;
  totalBytes: number;
  readonly chunks: Buffer[];
}

interface AggregatePending {
  readonly kind: 'aggregate';
  readonly prefix: '*' | '%' | '|' | '~' | '>';
}

interface StreamTerminatorPending {
  readonly kind: 'stream-terminator';
}

type PendingValue = LinePending | BulkPending | StreamedBulkPending | AggregatePending | StreamTerminatorPending;

export class RespDecoder {
  private readonly queue: ByteQueue;
  private readonly limits: DecoderLimits;
  private readonly stack: AggregateFrame[] = [];
  private pending: PendingValue | undefined;
  private pendingEmptyLine = false;
  private frameStart = 0;
  private totalAggregateElements = 0;
  private finished = false;
  private failed = false;

  constructor(options: RespDecoderOptions = {}) {
    this.limits = resolveLimits(options);
    this.queue = new ByteQueue(this.limits.maxBufferedBytes, this.limits.maxLineBytes);
  }

  protected get protocolVersion(): RespProtocolVersion {
    return this.limits.protocolVersion;
  }

  /** A client can dispatch a complete frame before decoding the next one. */
  protected emitValue(value: RespValue, output: RespValue[]): void {
    output.push(value);
  }

  get bufferedBytes(): number {
    return this.queue.bufferedBytes;
  }

  /**
   * Decodes a chunk and appends every completed value to `output`. Values that
   * precede a protocol error stay in `output` when this method throws.
   */
  push(chunk: Uint8Array, output: RespValue[] = []): RespValue[] {
    if (this.finished) {
      throw new Error('Cannot add data after the RESP decoder has been finished');
    }
    if (this.failed) {
      throw new Error('Cannot add data after the RESP decoder has failed');
    }
    try {
      const input = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
      let offset = 0;
      do {
        if (offset < input.length) {
          const availableCapacity = this.limits.maxBufferedBytes - this.queue.bufferedBytes;
          if (availableCapacity <= 0) {
            throw new RespProtocolError(`Buffered RESP input exceeds the ${this.limits.maxBufferedBytes}-byte limit`);
          }
          const end = offset + Math.min(availableCapacity, input.length - offset);
          this.queue.append(offset === 0 && end === input.length ? input : input.subarray(offset, end));
          offset = end;
        }
        this.parseAvailable(output);
      } while (offset < input.length);
      return output;
    } catch (cause) {
      this.failed = true;
      throw cause;
    }
  }

  finish(): void {
    if (this.failed) {
      throw new Error('Cannot finish a failed RESP decoder');
    }
    if (this.finished) {
      return;
    }
    this.finished = true;
    if (this.queue.bufferedBytes !== 0 || this.queue.hasPartialLine || this.pendingEmptyLine || this.pending !== undefined || this.stack.length !== 0) {
      this.failed = true;
      throw new RespUnexpectedEofError();
    }
  }

  private parseAvailable(output: RespValue[]): void {
    while (true) {
      if (this.pendingEmptyLine) {
        const newline = this.queue.readByte();
        if (newline === undefined) return;
        if (newline !== 0x0a) throw new RespProtocolError('Empty RESP lines must end with CRLF');
        this.pendingEmptyLine = false;
        this.frameStart = this.queue.totalConsumed;
      }
      if (this.pending === undefined) {
        const prefix = this.queue.readByte();
        if (prefix === undefined) {
          return;
        }
        if (this.limits.allowEmptyLines && this.stack.length === 0) {
          if (prefix === 0x0d) {
            this.pendingEmptyLine = true;
            continue;
          }
          if (prefix === 0x0a) {
            this.frameStart = this.queue.totalConsumed;
            continue;
          }
        }
        if (this.readComplete(prefix, output)) {
          this.assertFrameLimit();
          continue;
        }
        this.pending ??= createPending(prefix, this.stack, this.protocolVersion);
      }

      const result = this.readPending(output);
      this.assertFrameLimit();
      if (result === NEED_MORE) {
        return;
      }
    }
  }

  /**
   * Decodes the common value types directly when the current chunk holds the
   * whole header line. Returns `false` for anything else, which then goes
   * through the resumable `pending` states.
   */
  private readComplete(prefix: number, output: RespValue[]): boolean {
    switch (prefix) {
      case 0x24: {
        const length = this.queue.readDecimal(false);
        if (length === undefined) {
          return false;
        }
        this.assertBulkLength(length);
        const value = this.queue.readCompletePayload(length);
        if (value === undefined) {
          this.pending = {
            kind: 'bulk',
            prefix: '$',
            phase: 'payload',
            length,
            received: 0,
            payload: new BufferAccumulator(length),
          };
          return false;
        }
        this.emit({ kind: 'bulk-string', value }, output);
        return true;
      }
      case 0x2a: {
        const count = this.queue.readDecimal(false);
        if (count === undefined) {
          return false;
        }
        this.beginAggregate('array', count, output);
        return true;
      }
      case 0x25:
      case 0x7e: {
        const count = this.protocolVersion === 3 ? this.queue.readDecimal(false) : undefined;
        if (count === undefined) {
          return false;
        }
        this.beginAggregate(prefix === 0x25 ? 'map' : 'set', count, output);
        return true;
      }
      case 0x3a: {
        const value = this.queue.readDecimal(true);
        if (value === undefined) {
          return false;
        }
        this.emit({ kind: 'integer', value: BigInt(value) }, output);
        return true;
      }
      case 0x2b:
      case 0x2d: {
        const value = this.queue.readCompleteLine();
        if (value === undefined) {
          return false;
        }
        this.emit({ kind: prefix === 0x2b ? 'simple-string' : 'simple-error', value }, output);
        return true;
      }
      default:
        return false;
    }
  }

  private readPending(output: RespValue[]): TryValueResult {
    const pending = this.pending;
    if (pending === undefined) {
      return NO_VALUE;
    }
    if (pending.kind === 'line') {
      const line = this.queue.readLine();
      if (line === undefined) {
        return NEED_MORE;
      }
      this.pending = undefined;
      this.emit(parseLineValue(pending.prefix, line), output);
      return NO_VALUE;
    }
    if (pending.kind === 'bulk') {
      return this.readBulk(pending, output);
    }
    if (pending.kind === 'streamed-bulk') {
      return this.readStreamedBulk(pending, output);
    }
    if (pending.kind === 'aggregate') {
      const line = this.queue.readLine();
      if (line === undefined) {
        return NEED_MORE;
      }
      this.pending = undefined;
      this.openAggregate(pending.prefix, line, output);
      return NO_VALUE;
    }
    const line = this.queue.readLine();
    if (line === undefined) {
      return NEED_MORE;
    }
    this.pending = undefined;
    if (line.length !== 0) {
      throw new RespProtocolError('RESP streamed aggregate terminators must be a single period');
    }
    const frame = this.stack.pop();
    if (frame === undefined || !frame.streamed || frame.kind === 'attribute') {
      throw new RespProtocolError('Unexpected RESP streamed aggregate terminator');
    }
    this.emit(finalizeAggregate(frame), output);
    return NO_VALUE;
  }

  private readBulk(pending: BulkPending, output: RespValue[]): TryValueResult {
    if (pending.phase === 'length') {
      const line = this.queue.readLine();
      if (line === undefined) {
        return NEED_MORE;
      }
      const lengthText = readAscii(line, 'bulk string length');
      if (pending.prefix === '$' && lengthText === '?') {
        if (this.protocolVersion !== 3) {
          throw new RespProtocolError('Streamed bulk strings require RESP3');
        }
        this.pending = {
          kind: 'streamed-bulk',
          phase: 'marker',
          length: undefined,
          received: 0,
          payload: undefined,
          totalBytes: 0,
          chunks: [],
        };
        return NO_VALUE;
      }
      const length = parseLength(lengthText, pending.prefix === '$');
      if (length === -1) {
        if (pending.prefix !== '$') {
          throw new RespProtocolError('Only bulk strings may use the RESP2 null length');
        }
        this.pending = undefined;
        this.emit({ kind: 'null-bulk-string' }, output);
        return NO_VALUE;
      }
      this.assertBulkLength(length);
      pending.phase = 'payload';
      pending.length = length;
      pending.received = 0;
      pending.payload = new BufferAccumulator(length);
    }

    const length = pending.length;
    const payload = pending.payload;
    if (length === undefined || payload === undefined) {
      throw new Error('RESP bulk parser state error');
    }
    if (pending.phase === 'payload') {
      const remaining = length - pending.received;
      const bytes = this.queue.readAvailable(remaining);
      if (bytes !== undefined) {
        payload.append(bytes);
        pending.received += bytes.length;
      }
      if (pending.received < length) {
        return NEED_MORE;
      }
      pending.phase = 'terminator';
    }

    const terminator = this.queue.readBytes(2);
    if (terminator === undefined) {
      return NEED_MORE;
    }
    assertTerminator(terminator);
    const value = payload.finish();
    this.pending = undefined;
    if (pending.prefix === '$') {
      this.emit({ kind: 'bulk-string', value }, output);
    } else if (pending.prefix === '!') {
      this.emit({ kind: 'bulk-error', value }, output);
    } else {
      if (length < 4 || value[3] !== 0x3a) {
        throw new RespProtocolError('RESP verbatim strings must contain a three-byte format and colon prefix');
      }
      const formatBytes = value.subarray(0, 3);
      if (formatBytes.some((byte) => byte > 0x7f)) {
        throw new RespProtocolError('RESP verbatim string format must be ASCII');
      }
      const format = formatBytes.toString('ascii');
      if (!/^[\x21-\x7e]{3}$/.test(format)) {
        throw new RespProtocolError('RESP verbatim string format must be three printable ASCII characters');
      }
      this.emit({ kind: 'verbatim-string', format, value: value.subarray(4) }, output);
    }
    return NO_VALUE;
  }

  private readStreamedBulk(pending: StreamedBulkPending, output: RespValue[]): TryValueResult {
    if (pending.phase === 'marker') {
      const marker = this.queue.readByte();
      if (marker === undefined) {
        return NEED_MORE;
      }
      if (marker !== 0x3b) {
        throw new RespProtocolError('RESP streamed bulk strings must use semicolon-prefixed chunks');
      }
      pending.phase = 'length';
    }

    if (pending.phase === 'length') {
      const line = this.queue.readLine();
      if (line === undefined) {
        return NEED_MORE;
      }
      const length = parseLength(readAscii(line, 'streamed bulk string length'), false);
      if (length === 0) {
        this.pending = undefined;
        this.emit({ kind: 'streamed-bulk-string', chunks: pending.chunks }, output);
        return NO_VALUE;
      }
      if (pending.chunks.length >= this.limits.maxStreamedChunks) {
        throw new RespProtocolError(`RESP streamed bulk string exceeds the ${this.limits.maxStreamedChunks}-chunk limit`);
      }
      if (length > this.limits.maxBulkStringBytes - pending.totalBytes) {
        throw new RespProtocolError(`RESP streamed bulk string exceeds the ${this.limits.maxBulkStringBytes}-byte limit`);
      }
      this.ensureFrameCanContain(length + 2);
      pending.length = length;
      pending.received = 0;
      pending.payload = new BufferAccumulator(length);
      pending.phase = 'payload';
    }

    const length = pending.length;
    const payload = pending.payload;
    if (length === undefined || payload === undefined) {
      throw new Error('RESP streamed bulk parser state error');
    }
    if (pending.phase === 'payload') {
      const remaining = length - pending.received;
      const bytes = this.queue.readAvailable(remaining);
      if (bytes !== undefined) {
        payload.append(bytes);
        pending.received += bytes.length;
      }
      if (pending.received < length) {
        return NEED_MORE;
      }
      pending.phase = 'terminator';
    }

    const terminator = this.queue.readBytes(2);
    if (terminator === undefined) {
      return NEED_MORE;
    }
    assertTerminator(terminator);
    pending.chunks.push(payload.finish());
    pending.totalBytes += length;
    pending.length = undefined;
    pending.received = 0;
    pending.payload = undefined;
    pending.phase = 'marker';
    return NO_VALUE;
  }

  private openAggregate(prefix: '*' | '%' | '|' | '~' | '>', line: Buffer, output: RespValue[]): void {
    const lengthText = readAscii(line, 'aggregate length');
    const kind = aggregateKind(prefix);
    if (lengthText === '?') {
      if (this.protocolVersion !== 3 || (prefix !== '*' && prefix !== '%' && prefix !== '~')) {
        throw new RespProtocolError('This RESP aggregate type does not support streamed encoding');
      }
      this.pushAggregateFrame({ kind, streamed: true, remaining: null, values: [] });
      return;
    }
    const count = parseLength(lengthText, prefix === '*' || prefix === '%');
    if (count === -1) {
      if (prefix !== '*') {
        throw new RespProtocolError('Only RESP arrays may use the RESP2 null length');
      }
      this.emit({ kind: 'null-array' }, output);
      return;
    }
    this.beginAggregate(kind, count, output);
  }

  private beginAggregate(kind: AggregateFrame['kind'], count: number, output: RespValue[]): void {
    if (count > this.limits.maxAggregateElements) {
      throw new RespProtocolError(`RESP aggregate exceeds the ${this.limits.maxAggregateElements}-element limit`);
    }
    const valueCount = kind === 'map' || kind === 'attribute' ? count * 2 : count;
    if (!Number.isSafeInteger(valueCount)) {
      throw new RespProtocolError('RESP aggregate element count is too large');
    }
    const frame: AggregateFrame = { kind, streamed: false, remaining: valueCount, values: [] };
    this.pushAggregateFrame(frame);
    if (valueCount === 0 && kind !== 'attribute') {
      this.stack.pop();
      this.emit(finalizeAggregate(frame), output);
    }
  }

  private pushAggregateFrame(frame: AggregateFrame): void {
    if (this.stack.length >= this.limits.maxDepth) {
      throw new RespProtocolError(`RESP value exceeds the maximum nesting depth of ${this.limits.maxDepth}`);
    }
    this.stack.push(frame);
  }

  private emit(value: RespValue, output: RespValue[]): void {
    while (true) {
      const parent = this.stack[this.stack.length - 1];
      if (parent === undefined) {
        this.assertFrameLimit();
        this.totalAggregateElements = 0;
        this.frameStart = this.queue.totalConsumed;
        this.emitValue(value, output);
        return;
      }

      if (parent.kind === 'attribute' && parent.remaining === 0) {
        this.stack.pop();
        value = { kind: 'attribute', entries: valuesToEntries(parent.values), value };
        continue;
      }

      const elementsSoFar = parent.kind === 'map' || parent.kind === 'attribute'
        ? Math.floor(parent.values.length / 2)
        : parent.values.length;
      if (elementsSoFar >= this.limits.maxAggregateElements) {
        throw new RespProtocolError(`RESP aggregate exceeds the ${this.limits.maxAggregateElements}-element limit`);
      }
      this.totalAggregateElements += 1;
      if (this.totalAggregateElements > this.limits.maxTotalAggregateElements) {
        throw new RespProtocolError(`RESP frame exceeds the ${this.limits.maxTotalAggregateElements}-element total limit`);
      }
      parent.values.push(value);
      if (parent.streamed) {
        return;
      }
      if (parent.remaining === null || parent.remaining <= 0) {
        throw new RespProtocolError('RESP aggregate contains more elements than declared');
      }
      parent.remaining -= 1;
      if (parent.remaining > 0 || parent.kind === 'attribute') {
        return;
      }
      this.stack.pop();
      value = finalizeAggregate(parent);
    }
  }

  private assertBulkLength(length: number): void {
    if (length > this.limits.maxBulkStringBytes) {
      throw new RespProtocolError(`RESP bulk string exceeds the ${this.limits.maxBulkStringBytes}-byte limit`);
    }
    this.ensureFrameCanContain(length + 2);
  }

  private assertFrameLimit(): void {
    if (this.queue.totalConsumed - this.frameStart > this.limits.maxFrameBytes) {
      throw new RespProtocolError(`RESP frame exceeds the ${this.limits.maxFrameBytes}-byte limit`);
    }
  }

  private ensureFrameCanContain(additionalBytes: number): void {
    if (additionalBytes > this.limits.maxFrameBytes - (this.queue.totalConsumed - this.frameStart)) {
      throw new RespProtocolError(`RESP frame exceeds the ${this.limits.maxFrameBytes}-byte limit`);
    }
  }
}

export function decodeRespValues(buffer: Uint8Array, options: RespDecoderOptions = {}): RespValue[] {
  const decoder = new RespDecoder(options);
  const values = decoder.push(buffer);
  decoder.finish();
  return values;
}

export function decodeRespValue(buffer: Uint8Array, options: RespDecoderOptions = {}): RespValue {
  const values = decodeRespValues(buffer, options);
  if (values.length !== 1) {
    throw new RespProtocolError(`Expected exactly one RESP value, received ${values.length}`);
  }
  const value = values[0];
  if (value === undefined) {
    throw new RespUnexpectedEofError();
  }
  return value;
}

/** Returns the index of the first CR or LF, or -1 when the chunk has neither. */
function findLineDelimiter(chunk: Buffer, start: number): number {
  // Most lines are a few bytes long, so look nearby before calling into native code.
  const nearby = Math.min(chunk.length, start + 32);
  for (let index = start; index < nearby; index += 1) {
    const byte = chunk[index];
    if (byte === 0x0d || byte === 0x0a) {
      return index;
    }
  }
  const carriageReturn = chunk.indexOf(0x0d, nearby);
  const newline = chunk.indexOf(0x0a, nearby);
  if (carriageReturn < 0 || newline < 0) {
    return Math.max(carriageReturn, newline);
  }
  return Math.min(carriageReturn, newline);
}

function createPending(prefix: number, stack: readonly AggregateFrame[], protocolVersion: RespProtocolVersion): PendingValue {
  if (prefix === 0x2b || prefix === 0x2d || prefix === 0x3a || prefix === 0x5f || prefix === 0x23 || prefix === 0x2c || prefix === 0x28) {
    if ((prefix === 0x5f || prefix === 0x23 || prefix === 0x2c || prefix === 0x28) && protocolVersion !== 3) {
      throw new RespProtocolError('RESP3 data type received while decoding RESP2');
    }
    return { kind: 'line', prefix: String.fromCharCode(prefix) as LinePending['prefix'] };
  }
  if (prefix === 0x24 || prefix === 0x21 || prefix === 0x3d) {
    if ((prefix === 0x21 || prefix === 0x3d) && protocolVersion !== 3) {
      throw new RespProtocolError('RESP3 bulk data type received while decoding RESP2');
    }
    return {
      kind: 'bulk',
      prefix: String.fromCharCode(prefix) as BulkPending['prefix'],
      phase: 'length',
      length: undefined,
      received: 0,
      payload: undefined,
    };
  }
  if (prefix === 0x2a || prefix === 0x25 || prefix === 0x7c || prefix === 0x7e || prefix === 0x3e) {
    if ((prefix === 0x25 || prefix === 0x7c || prefix === 0x7e || prefix === 0x3e) && protocolVersion !== 3) {
      throw new RespProtocolError('RESP3 aggregate type received while decoding RESP2');
    }
    if (prefix === 0x3e && stack.some((frame) => frame.kind !== 'attribute' || frame.remaining !== 0)) {
      throw new RespProtocolError('RESP push values must be top-level values');
    }
    return { kind: 'aggregate', prefix: String.fromCharCode(prefix) as AggregatePending['prefix'] };
  }
  if (prefix === 0x2e) {
    if (stack[stack.length - 1]?.streamed !== true) {
      throw new RespProtocolError('Unexpected RESP streamed aggregate terminator');
    }
    return { kind: 'stream-terminator' };
  }
  throw new RespProtocolError(`Unknown RESP type prefix 0x${prefix.toString(16).padStart(2, '0')}`);
}

function parseLineValue(prefix: LinePending['prefix'], line: Buffer): RespValue {
  switch (prefix) {
    case '+':
      return { kind: 'simple-string', value: line };
    case '-':
      return { kind: 'simple-error', value: line };
    case ':': {
      const value = parseInteger(readAscii(line, 'integer'));
      if (value < minSignedInt64 || value > maxSignedInt64) {
        throw new RespProtocolError('RESP integer is outside the signed 64-bit range');
      }
      return { kind: 'integer', value };
    }
    case '_':
      if (line.length !== 0) {
        throw new RespProtocolError('RESP null values must be encoded as an empty line');
      }
      return { kind: 'null' };
    case '#': {
      if (line.length !== 1 || (line[0] !== 0x74 && line[0] !== 0x66)) {
        throw new RespProtocolError('RESP boolean values must be t or f');
      }
      return { kind: 'boolean', value: line[0] === 0x74 };
    }
    case ',':
      return { kind: 'double', value: parseDouble(readAscii(line, 'double')) };
    case '(':
      return { kind: 'big-number', value: validateBigNumber(readAscii(line, 'big number')) };
    default:
      return assertNever(prefix);
  }
}

function parseInteger(value: string): bigint {
  if (!/^[+-]?[0-9]+$/.test(value)) {
    throw new RespProtocolError(`Invalid RESP integer: ${value}`);
  }
  try {
    return BigInt(value);
  } catch (cause) {
    throw new RespProtocolError('Invalid RESP integer', { cause });
  }
}

function parseLength(value: string, allowNull: boolean): number {
  if (allowNull && value === '-1') {
    return -1;
  }
  if (!/^[0-9]+$/.test(value)) {
    throw new RespProtocolError(`Invalid RESP length: ${value}`);
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) {
    throw new RespProtocolError('RESP length is outside the safe integer range');
  }
  return parsed;
}

function parseDouble(value: string): number {
  const normalized = value.toLowerCase();
  if (normalized === 'inf' || normalized === '+inf') {
    return Number.POSITIVE_INFINITY;
  }
  if (normalized === '-inf') {
    return Number.NEGATIVE_INFINITY;
  }
  if (/^[+-]?nan(?:\([^\r\n)]*\))?$/i.test(value)) {
    return Number.NaN;
  }
  if (!/^[+-]?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$/.test(value)) {
    throw new RespProtocolError(`Invalid RESP double: ${value}`);
  }
  const parsed = Number(value);
  if (!Number.isFinite(parsed)) {
    throw new RespProtocolError('RESP double is outside the finite numeric range');
  }
  return parsed;
}

function validateBigNumber(value: string): string {
  if (!/^[+-]?[0-9]+$/.test(value)) {
    throw new RespProtocolError(`Invalid RESP big number: ${value}`);
  }
  return value;
}

function readAscii(value: Buffer, name: string): string {
  if (!isAscii(value)) {
    throw new RespProtocolError(`RESP ${name} must contain ASCII bytes only`);
  }
  return value.toString('ascii');
}

function aggregateKind(prefix: AggregatePending['prefix']): AggregateFrame['kind'] {
  switch (prefix) {
    case '*':
      return 'array';
    case '%':
      return 'map';
    case '|':
      return 'attribute';
    case '~':
      return 'set';
    case '>':
      return 'push';
    default:
      return assertNever(prefix);
  }
}

function finalizeAggregate(frame: AggregateFrame): RespValue {
  if (frame.kind === 'array') {
    return frame.streamed ? { kind: 'array', items: frame.values, streamed: true } : { kind: 'array', items: frame.values };
  }
  if (frame.kind === 'map') {
    const entries = valuesToEntries(frame.values);
    return frame.streamed ? { kind: 'map', entries, streamed: true } : { kind: 'map', entries };
  }
  if (frame.kind === 'set') {
    return frame.streamed ? { kind: 'set', items: frame.values, streamed: true } : { kind: 'set', items: frame.values };
  }
  if (frame.kind === 'push') {
    const pushType = frame.values[0];
    if (pushType === undefined || (pushType.kind !== 'simple-string' && pushType.kind !== 'bulk-string')) {
      throw new RespProtocolError('RESP push values must begin with a string item');
    }
    return { kind: 'push', items: frame.values as unknown as RespPush['items'] };
  }
  throw new RespProtocolError('RESP attributes cannot be finalized without their associated value');
}

function valuesToEntries(values: readonly RespValue[]): RespMapEntry[] {
  if (values.length % 2 !== 0) {
    throw new RespProtocolError('RESP maps and attributes must contain an even number of values');
  }
  const entries: RespMapEntry[] = [];
  for (let index = 0; index < values.length; index += 2) {
    const key = values[index];
    const value = values[index + 1];
    if (key === undefined || value === undefined) {
      throw new Error('RESP map accounting error');
    }
    entries.push([key, value]);
  }
  return entries;
}

function assertTerminator(frame: Buffer): void {
  if (frame[0] !== 0x0d || frame[1] !== 0x0a) {
    throw new RespProtocolError('RESP bulk payload is not followed by CRLF');
  }
}

function resolveLimits(options: RespDecoderOptions): DecoderLimits {
  const limits: DecoderLimits = {
    protocolVersion: options.protocolVersion ?? 3,
    allowEmptyLines: options.allowEmptyLines ?? false,
    maxBulkStringBytes: options.maxBulkStringBytes ?? defaultMaxBulkStringBytes,
    maxLineBytes: options.maxLineBytes ?? defaultMaxLineBytes,
    maxAggregateElements: options.maxAggregateElements ?? defaultMaxAggregateElements,
    maxTotalAggregateElements: options.maxTotalAggregateElements ?? defaultMaxTotalAggregateElements,
    maxStreamedChunks: options.maxStreamedChunks ?? defaultMaxStreamedChunks,
    maxDepth: options.maxDepth ?? defaultMaxDepth,
    maxFrameBytes: options.maxFrameBytes ?? defaultMaxFrameBytes,
    maxBufferedBytes: options.maxBufferedBytes ?? defaultMaxBufferedBytes,
  };
  if (limits.protocolVersion !== 2 && limits.protocolVersion !== 3) {
    throw new TypeError('RESP protocolVersion must be 2 or 3');
  }
  validateLimit(limits.maxBulkStringBytes, 'maxBulkStringBytes', 0);
  validateLimit(limits.maxLineBytes, 'maxLineBytes', 1);
  validateLimit(limits.maxAggregateElements, 'maxAggregateElements', 0);
  validateLimit(limits.maxTotalAggregateElements, 'maxTotalAggregateElements', 0);
  validateLimit(limits.maxStreamedChunks, 'maxStreamedChunks', 0);
  validateLimit(limits.maxDepth, 'maxDepth', 1);
  validateLimit(limits.maxFrameBytes, 'maxFrameBytes', 1);
  validateLimit(limits.maxBufferedBytes, 'maxBufferedBytes', 2);
  return limits;
}

function validateLimit(value: number, name: string, minimum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be a safe integer of at least ${minimum}`);
  }
}

function assertNever(value: never): never {
  throw new RespProtocolError(`Unexpected RESP parser state: ${String(value)}`);
}
