import { once } from 'node:events';
import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, type TLSSocket } from 'node:tls';
import { RedisCommandTimeoutError, RedisServerError, RespProtocolError } from './errors.js';
import { RespDecoder } from './decoder.js';
import { CommandBatch, encodeSingleCommand } from './command-encoding.js';
import { array } from './values.js';
import type {
  RedisCommandOptions,
  RedisProtocolClientOptions,
  RespBulkError,
  RespCommandArgument,
  RespDecoderOptions,
  RespProtocolPreference,
  RespProtocolVersion,
  RespSimpleError,
  RespValue,
} from './types.js';

const defaultConnectTimeoutMs = 10_000;
const defaultCloseTimeoutMs = 5_000;
const defaultMaxPendingCommands = 10_000;
const defaultMaxCommandBytes = 512 * 1024 * 1024 + 1024 * 1024;
const defaultMaxQueuedBytes = 512 * 1024 * 1024 + 1024 * 1024;
const defaultMaxPipelineBytes = 64 * 1024 * 1024;
const maxTimeoutMs = 2_147_483_647;
/** Waiting commands are joined into writes of up to this size; larger ones are written alone. */
const maxJoinedWriteBytes = 64 * 1024;

type RedisSocket = Socket | TLSSocket;

/** Each requested command, key or field contributes one reply in the same position. */
type Replies<Items extends readonly unknown[], Value> = { -readonly [Index in keyof Items]: Value };

type SubscriptionScope = 'channel' | 'pattern' | 'shard';

const subscriptionAcks = {
  subscribe: { scope: 'channel', adds: true },
  psubscribe: { scope: 'pattern', adds: true },
  ssubscribe: { scope: 'shard', adds: true },
  unsubscribe: { scope: 'channel', adds: false },
  punsubscribe: { scope: 'pattern', adds: false },
  sunsubscribe: { scope: 'shard', adds: false },
} as const satisfies Record<string, { readonly scope: SubscriptionScope; readonly adds: boolean }>;

type SubscriptionAck = keyof typeof subscriptionAcks;

interface SubscriptionProgress {
  readonly acknowledgement: SubscriptionAck;
  /** Acknowledgements still expected, or `null` until every name in the scope is removed. */
  remaining: number | null;
  readonly responses: RespValue[];
}

interface PendingCommand {
  readonly resolve: (value: RespValue) => void;
  readonly reject: (error: Error) => void;
  readonly onServerError: (error: RedisServerError) => void;
  readonly signal: AbortSignal | undefined;
  abortHandler: (() => void) | undefined;
  readonly subscription: SubscriptionProgress | undefined;
  readonly names: string | readonly string[];
  remaining: number;
  timer: ReturnType<typeof setTimeout> | undefined;
}

/** Dispatch each frame in wire order, even if a later frame in the same read is malformed. */
class ReplyDecoder extends RespDecoder {
  constructor(
    options: RespDecoderOptions,
    private readonly versionForReply: () => RespProtocolVersion,
    private readonly dispatch: (value: RespValue) => void,
  ) {
    super(options);
  }

  protected override get protocolVersion(): RespProtocolVersion {
    return this.versionForReply();
  }

  protected override emitValue(value: RespValue): void {
    this.dispatch(value);
  }
}

export class RedisProtocolClient {
  private readonly decoder: RespDecoder;
  private readonly pending: (PendingCommand | undefined)[] = [];
  private pendingIndex = 0;
  // A pipeline occupies one queue entry but consumes one slot per unanswered command.
  private pendingCount = 0;
  private readonly pushListeners = new Set<(value: RespValue) => void>();
  private readonly maxPendingCommands: number;
  private readonly maxQueuedBytes: number;
  private readonly maxCommandBytes: number;
  private readonly maxPipelineBytes: number;
  private readonly commandTimeoutMs: number;
  private waitingWrites: Buffer[] = [];
  /** Settles once every waiting write has been handed to the socket. */
  private writing: Promise<void> | undefined;
  /** Rejects the write in progress when the socket fails before calling back. */
  private abandonWrite: ((error: Error) => void) | undefined;
  private connected = true;
  private closing = false;
  private closeRequested = false;
  private queuedWriteBytes = 0;
  private terminalError: Error | undefined;
  private currentProtocolVersion: RespProtocolVersion = 2;
  private readonly subscriptions: Record<SubscriptionScope, Set<string>> = {
    channel: new Set(),
    pattern: new Set(),
    shard: new Set(),
  };
  private onPendingDrained: (() => void) | undefined;
  private helloResponse: RespValue | undefined;
  private closePromise: Promise<void> | undefined;

  private constructor(
    private readonly socket: RedisSocket,
    private readonly options: RedisProtocolClientOptions,
  ) {
    this.decoder = new ReplyDecoder(
      { ...options.decoderOptions, protocolVersion: 3 },
      // HELLO 3 itself replies with a map, even on a connection that started in RESP2.
      () => (this.currentProtocolVersion === 3 || this.pendingName() === 'HELLO') ? 3 : 2,
      (value) => this.handleValue(value),
    );
    this.maxPendingCommands = options.maxPendingCommands ?? defaultMaxPendingCommands;
    this.maxQueuedBytes = options.maxQueuedBytes ?? defaultMaxQueuedBytes;
    this.maxCommandBytes = options.maxCommandBytes ?? defaultMaxCommandBytes;
    this.maxPipelineBytes = options.maxPipelineBytes ?? defaultMaxPipelineBytes;
    this.commandTimeoutMs = options.commandTimeoutMs ?? 0;
    if (options.onPush !== undefined) {
      this.pushListeners.add(options.onPush);
    }
    socket.on('data', this.onData);
    socket.on('error', this.onSocketError);
    socket.once('end', this.onSocketEnd);
    socket.once('close', this.onSocketClose);
  }

  static async connect(options: RedisProtocolClientOptions = {}): Promise<RedisProtocolClient> {
    validateOptions(options);
    const socket = createRedisSocket(options);
    socket.setNoDelay(true);
    const connectTimeoutMs = options.connectionTimeoutMs ?? defaultConnectTimeoutMs;
    if (connectTimeoutMs > 0) {
      socket.setTimeout(connectTimeoutMs, () => {
        socket.destroy(new Error(`Redis connection timed out after ${connectTimeoutMs} ms`));
      });
    }
    try {
      await once(socket, options.tls === undefined || options.tls === false ? 'connect' : 'secureConnect');
      socket.setTimeout(0);
    } catch (cause) {
      socket.destroy();
      throw toError(cause);
    }

    const client = new RedisProtocolClient(socket, options);
    try {
      await client.initialize();
      return client;
    } catch (cause) {
      client.destroy(toError(cause));
      throw toError(cause);
    }
  }

  get isConnected(): boolean {
    return this.connected && !this.closing && !this.closeRequested && !this.socket.destroyed;
  }

  get isSecure(): boolean {
    return this.options.tls !== undefined && this.options.tls !== false;
  }

  get protocolVersion(): RespProtocolVersion {
    return this.currentProtocolVersion;
  }

  get serverInfo(): RespValue | undefined {
    return this.helloResponse;
  }

  get pendingCommandCount(): number {
    return this.pendingCount;
  }

  private takePending(): PendingCommand | undefined {
    const pending = this.pending[this.pendingIndex];
    if (pending === undefined) return undefined;
    this.pendingCount -= pending.remaining;
    this.pending[this.pendingIndex++] = undefined;
    if (this.pendingIndex === this.pending.length) {
      this.pending.length = 0;
      this.pendingIndex = 0;
      this.onPendingDrained?.();
    } else if (this.pendingIndex >= 1024 && this.pendingIndex * 2 >= this.pending.length) {
      this.pending.splice(0, this.pendingIndex);
      this.pendingIndex = 0;
    }
    return pending;
  }

  onPush(listener: (value: RespValue) => void): () => void {
    this.pushListeners.add(listener);
    return () => this.pushListeners.delete(listener);
  }

  sendCommand(args: readonly RespCommandArgument[], options: RedisCommandOptions = {}): Promise<RespValue> {
    if (args.length === 0) {
      return Promise.reject(new TypeError('A Redis command must contain at least its command name'));
    }
    if (!this.isConnected) {
      return Promise.reject(this.terminalError ?? new Error('Redis client is not connected'));
    }
    if (options.signal?.aborted === true) {
      return Promise.reject(abortError(options.signal));
    }
    try {
      validateTimeout(options.timeoutMs ?? this.commandTimeoutMs, 'timeoutMs');
    } catch (cause) {
      return Promise.reject(cause);
    }
    if (this.pendingCommandCount >= this.maxPendingCommands) {
      return Promise.reject(new RangeError(`Redis client cannot queue more than ${this.maxPendingCommands} commands`));
    }
    const availableQueuedBytes = this.maxQueuedBytes - this.queuedWriteBytes;
    if (availableQueuedBytes <= 0) {
      return Promise.reject(new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`));
    }
    const outputLimit = Math.min(this.maxCommandBytes, availableQueuedBytes);
    let bytes: Buffer;
    try {
      bytes = encodeSingleCommand(args, outputLimit);
    } catch (cause) {
      if (availableQueuedBytes <= this.maxCommandBytes && isOutputLimitError(cause)) {
        return Promise.reject(new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`, { cause }));
      }
      return Promise.reject(cause);
    }
    const name = getCommandName(args);
    return new Promise<RespValue>((resolve, reject) => {
      this.enqueuePending(name, subscriptionProgress(name, args.length), resolve, reject, options);
      this.queueWrite(bytes);
    });
  }

  pipeline<const Commands extends readonly (readonly RespCommandArgument[])[]>(
    commands: Commands,
    options?: RedisCommandOptions,
  ): Promise<Replies<Commands, RespValue | RedisServerError>>;
  pipeline(
    commands: readonly (readonly RespCommandArgument[])[],
    options: RedisCommandOptions = {},
  ): Promise<(RespValue | RedisServerError)[]> {
    if (commands.length === 0) {
      return Promise.resolve([]);
    }
    const names: string[] = [];
    for (const args of commands) {
      if (args.length === 0) {
        throw new TypeError('A Redis command must contain at least its command name');
      }
      const name = getCommandName(args);
      if (subscriptionProgress(name, args.length) !== undefined) {
        throw new TypeError('Subscription commands must be sent individually');
      }
      names.push(name);
    }
    if (!this.isConnected) {
      return Promise.reject(this.terminalError ?? new Error('Redis client is not connected'));
    }
    if (options.signal?.aborted === true) {
      return Promise.reject(abortError(options.signal));
    }
    validateTimeout(options.timeoutMs ?? this.commandTimeoutMs, 'timeoutMs');
    if (commands.length > this.maxPendingCommands - this.pendingCommandCount) {
      return Promise.reject(new RangeError(`Redis client cannot queue more than ${this.maxPendingCommands} commands`));
    }

    const batch = new CommandBatch();
    for (const args of commands) {
      const remainingPipelineBytes = this.maxPipelineBytes - batch.length;
      const remainingQueuedBytes = this.maxQueuedBytes - this.queuedWriteBytes - batch.length;
      const outputLimit = Math.min(this.maxCommandBytes, remainingPipelineBytes, remainingQueuedBytes);
      if (outputLimit <= 0) {
        if (remainingPipelineBytes <= remainingQueuedBytes) {
          throw new RangeError(`Redis pipeline exceeds the ${this.maxPipelineBytes}-byte output limit`);
        }
        throw new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`);
      }
      try {
        batch.append(args, outputLimit);
      } catch (cause) {
        if (isOutputLimitError(cause)) {
          if (remainingPipelineBytes <= remainingQueuedBytes && remainingPipelineBytes <= this.maxCommandBytes) {
            throw new RangeError(`Redis pipeline exceeds the ${this.maxPipelineBytes}-byte output limit`, { cause });
          }
          if (remainingQueuedBytes <= this.maxCommandBytes) {
            throw new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`, { cause });
          }
        }
        throw cause;
      }
    }
    const bytes = batch.encode();

    return new Promise((resolve, reject) => {
      // Replies arrive in command order, so every command can share these callbacks.
      const replies: (RespValue | RedisServerError)[] = [];
      const collect = (reply: RespValue | RedisServerError): void => {
        replies.push(reply);
        if (replies.length === names.length) resolve(replies);
      };
      // Only errors received as replies belong in the results. A connection
      // failure must reject the whole batch, regardless of its error class.
      this.enqueuePending(names, undefined, collect, reject, options, collect);
      this.queueWrite(bytes);
    });
  }

  /** One MGET, preserving key order and duplicates. Missing values are null. */
  mGetBuffers<const Keys extends readonly RespCommandArgument[]>(
    keys: Keys,
    options?: RedisCommandOptions,
  ): Promise<Replies<Keys, Buffer | null>>;
  async mGetBuffers(keys: readonly RespCommandArgument[], options: RedisCommandOptions = {}): Promise<(Buffer | null)[]> {
    const count = keys.length;
    if (count === 0) { return []; }
    return readBuffers('MGET', count, await this.sendCommand(['MGET', ...keys], options));
  }

  /** One HMGET, preserving field order and duplicates. Missing values are null. */
  hmGetBuffers<const Fields extends readonly RespCommandArgument[]>(
    key: RespCommandArgument,
    fields: Fields,
    options?: RedisCommandOptions,
  ): Promise<Replies<Fields, Buffer | null>>;
  async hmGetBuffers(
    key: RespCommandArgument,
    fields: readonly RespCommandArgument[],
    options: RedisCommandOptions = {},
  ): Promise<(Buffer | null)[]> {
    const count = fields.length;
    if (count === 0) { return []; }
    return readBuffers('HMGET', count, await this.sendCommand(['HMGET', key, ...fields], options));
  }

  ping(payload?: RespCommandArgument, options: RedisCommandOptions = {}): Promise<RespValue> {
    return payload === undefined
      ? this.sendCommand(['PING'], options)
      : this.sendCommand(['PING', payload], options);
  }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closeRequested = true;
    this.closePromise = this.closeGracefully();
    return this.closePromise;
  }

  destroy(reason?: Error): void {
    this.failConnection(reason ?? new Error('Redis connection was destroyed'));
  }

  private async initialize(): Promise<void> {
    const preference: RespProtocolPreference = this.options.protocolVersion ?? 'auto';
    const versions: RespProtocolVersion[] = preference === 'auto' ? [3, 2] : [preference];
    let needsLegacyAuthentication = false;

    for (const version of versions) {
      this.currentProtocolVersion = version;
      try {
        const response = await this.sendCommand(this.buildHelloCommand(version), {
          timeoutMs: this.options.connectionTimeoutMs ?? defaultConnectTimeoutMs,
        });
        const negotiatedVersion = readHelloProtocolVersion(response);
        if (negotiatedVersion !== version) {
          throw new RespProtocolError(`Redis HELLO negotiated RESP${negotiatedVersion} after RESP${version} was requested`);
        }
        await this.selectDatabase();
        return;
      } catch (cause) {
        if (isUnknownHello(cause)) {
          if (preference === 3) {
            throw cause;
          }
          needsLegacyAuthentication = true;
          break;
        }
        if (isNoProtocol(cause) && preference === 'auto' && version === 3) {
          continue;
        }
        throw cause;
      }
    }

    if (!needsLegacyAuthentication) {
      throw new RespProtocolError('Unable to negotiate a supported Redis serialization protocol');
    }
    this.currentProtocolVersion = 2;
    await this.authenticateLegacy();
    await this.setLegacyClientName();
    await this.selectDatabase();
  }

  private async closeGracefully(): Promise<void> {
    const closed = waitForSocketClose(this.socket);
    const timeoutMs = this.options.closeTimeoutMs ?? defaultCloseTimeoutMs;
    const timer = timeoutMs === 0 ? undefined : setTimeout(() => {
      this.failConnection(new Error(`Redis connection did not close within ${timeoutMs} ms`));
    }, timeoutMs);
    try {
      await this.writing;
      // Redis drops unsent replies once it reads the end of the stream, so
      // collect them before closing this side of the connection.
      await this.waitForPendingReplies();
      if (!this.socket.destroyed) {
        this.closing = true;
        this.socket.end();
      }
      await closed;
    } finally {
      clearTimeout(timer);
    }
  }

  private waitForPendingReplies(): Promise<void> {
    if (this.pendingCommandCount === 0) {
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.onPendingDrained = resolve;
    });
  }

  private buildHelloCommand(version: RespProtocolVersion): RespCommandArgument[] {
    const args: RespCommandArgument[] = ['HELLO', version];
    if (this.options.password !== undefined) {
      args.push('AUTH', this.options.username ?? 'default', this.options.password);
    }
    if (this.options.clientName !== undefined) {
      args.push('SETNAME', this.options.clientName);
    }
    return args;
  }

  private async authenticateLegacy(): Promise<void> {
    if (this.options.password === undefined) {
      return;
    }
    const command = this.options.username === undefined
      ? ['AUTH', this.options.password]
      : ['AUTH', this.options.username, this.options.password];
    await this.sendCommand(command, { timeoutMs: this.options.connectionTimeoutMs ?? defaultConnectTimeoutMs });
  }

  private async setLegacyClientName(): Promise<void> {
    if (this.options.clientName !== undefined) {
      await this.sendCommand(['CLIENT', 'SETNAME', this.options.clientName], {
        timeoutMs: this.options.connectionTimeoutMs ?? defaultConnectTimeoutMs,
      });
    }
  }

  private async selectDatabase(): Promise<void> {
    const database = this.options.database ?? 0;
    if (database !== 0) {
      await this.sendCommand(['SELECT', database], { timeoutMs: this.options.connectionTimeoutMs ?? defaultConnectTimeoutMs });
    }
  }

  private enqueuePending(
    names: string | readonly string[],
    subscription: SubscriptionProgress | undefined,
    resolve: (value: RespValue) => void,
    reject: (error: Error) => void,
    options: RedisCommandOptions,
    onServerError: (error: RedisServerError) => void = reject,
  ): void {
    const pending: PendingCommand = {
      resolve,
      reject,
      onServerError,
      signal: options.signal,
      abortHandler: undefined,
      subscription,
      names,
      remaining: typeof names === 'string' ? 1 : names.length,
      timer: undefined,
    };
    if (options.signal !== undefined) {
      const abortHandler = (): void => this.failConnection(abortError(options.signal));
      options.signal.addEventListener('abort', abortHandler, { once: true });
      pending.abortHandler = abortHandler;
    }
    const timeoutMs = options.timeoutMs ?? this.commandTimeoutMs;
    if (timeoutMs > 0) {
      pending.timer = setTimeout(() => this.failConnection(new RedisCommandTimeoutError(timeoutMs)), timeoutMs);
      pending.timer.unref?.();
    }
    this.pending.push(pending);
    this.pendingCount += pending.remaining;
  }

  private queueWrite(bytes: Buffer): void {
    this.queuedWriteBytes += bytes.length;
    this.waitingWrites.push(bytes);
    this.writing ??= this.flushWrites();
  }

  private async flushWrites(): Promise<void> {
    // Commands sent in the same tick, or while a write is in progress, share the next write.
    await Promise.resolve();
    while (this.waitingWrites.length > 0) {
      const batches = joinWrites(this.waitingWrites);
      this.waitingWrites = [];
      let bytes: Buffer | undefined;
      while ((bytes = batches.pop()) !== undefined) {
        try {
          await this.writeBuffer(bytes);
        } catch (cause) {
          this.failConnection(toError(cause));
        } finally {
          this.queuedWriteBytes -= bytes.length;
        }
      }
    }
    this.writing = undefined;
  }

  private writeBuffer(bytes: Buffer): Promise<void> {
    if (!this.connected || this.closing || this.socket.destroyed) {
      return Promise.reject(this.terminalError ?? new Error('Redis connection is closed'));
    }
    return new Promise<void>((resolve, reject) => {
      this.abandonWrite = reject;
      // One write is in progress at a time, so its callback also means that the socket has drained.
      this.socket.write(bytes, (error?: Error | null) => {
        this.abandonWrite = undefined;
        if (error === undefined || error === null) resolve();
        else reject(error);
      });
    });
  }

  private readonly onData = (chunk: Buffer): void => {
    try {
      this.decoder.push(chunk);
    } catch (cause) {
      this.failConnection(toError(cause));
    }
  };

  private readonly onSocketError = (error: Error): void => {
    this.failConnection(error);
    this.abandonWrite?.(error);
  };

  private readonly onSocketEnd = (): void => {
    try {
      this.decoder.finish();
    } catch (cause) {
      this.failConnection(toError(cause));
      return;
    }
    if (this.closing) {
      this.connected = false;
      this.rejectPending(new Error('Redis connection closed before all command replies arrived'));
      return;
    }
    this.failConnection(new Error('Redis server closed the connection'));
  };

  private readonly onSocketClose = (): void => {
    this.abandonWrite?.(new Error('Redis connection closed before the write completed'));
    if (this.terminalError === undefined && this.closing) {
      this.connected = false;
      this.rejectPending(new Error('Redis connection closed before all command replies arrived'));
      return;
    }
    this.failConnection(this.terminalError ?? new Error('Redis connection closed'));
  };

  private pendingName(): string | undefined {
    const head = this.pending[this.pendingIndex];
    if (head === undefined) return undefined;
    return typeof head.names === 'string' ? head.names : head.names[head.names.length - head.remaining];
  }

  private handleValue(value: RespValue): void {
    const core = unwrapAttributes(value);
    if (core.kind === 'push') {
      if (this.currentProtocolVersion !== 3) {
        throw new RespProtocolError('Received a RESP3 push while using RESP2');
      }
      this.handlePush(value, core);
      return;
    }

    const head = this.pending[this.pendingIndex];
    const name = this.pendingName();
    const subscribed = this.currentProtocolVersion === 2 && this.isSubscribed();
    if (subscribed || head?.subscription !== undefined) {
      const acknowledgement = getPubSubKind(core);
      if (acknowledgement !== undefined && (subscribed || head?.subscription?.acknowledgement === acknowledgement)) {
        if (name === 'HELLO') assertValueForProtocol(value, this.currentProtocolVersion);
        this.handlePush(value, core);
        return;
      }
    }

    if (head === undefined) {
      throw new RespProtocolError('Received a Redis reply with no matching command');
    }
    const replyVersion = name === 'HELLO' && !isErrorReply(core)
      ? readHelloProtocolVersion(core)
      : this.currentProtocolVersion;
    if (name === 'HELLO') assertValueForProtocol(value, replyVersion);
    if (head.remaining > 1) {
      head.remaining -= 1;
      this.pendingCount -= 1;
    } else {
      this.takePending();
      this.clearPending(head);
    }
    if (isErrorReply(core)) {
      head.onServerError(createServerError(core.value));
      return;
    }
    if (name === 'HELLO') {
      this.currentProtocolVersion = replyVersion;
      this.helloResponse = value;
    } else if (name === 'RESET') {
      // RESET returns the connection to RESP2 and drops its subscriptions.
      this.currentProtocolVersion = 2;
      this.helloResponse = undefined;
      for (const names of Object.values(this.subscriptions)) names.clear();
    }
    head.resolve(value);
  }

  private handlePush(original: RespValue, core: RespValue): void {
    const kind = getPubSubKind(core);
    if (kind !== undefined && isSubscriptionAck(kind)) {
      this.trackSubscription(kind, core);
    }
    const pending = this.pending[this.pendingIndex];
    if (kind !== undefined && pending?.subscription?.acknowledgement === kind) {
      const subscription = pending.subscription;
      subscription.responses.push(original);
      let complete = false;
      if (subscription.remaining === null) {
        complete = this.subscriptions[subscriptionAcks[subscription.acknowledgement].scope].size === 0;
      } else {
        subscription.remaining -= 1;
        complete = subscription.remaining <= 0;
      }
      if (complete) {
        this.takePending();
        this.clearPending(pending);
        pending.resolve(array(subscription.responses));
      }
    }
    this.notifyPush(original);
  }

  private isSubscribed(): boolean {
    const { channel, pattern, shard } = this.subscriptions;
    return channel.size > 0 || pattern.size > 0 || shard.size > 0;
  }

  private trackSubscription(acknowledgement: SubscriptionAck, core: RespValue): void {
    const { scope, adds } = subscriptionAcks[acknowledgement];
    const names = this.subscriptions[scope];
    const name = readSubscriptionName(core);
    if (adds) {
      if (name !== undefined) names.add(name);
      return;
    }
    if (name === undefined) {
      names.clear();
    } else {
      names.delete(name);
    }
    if (readSubscriptionCount(core) === 0) {
      // Redis counts channels and patterns together, and shard channels apart.
      names.clear();
      if (scope !== 'shard') {
        this.subscriptions.channel.clear();
        this.subscriptions.pattern.clear();
      }
    }
  }

  private notifyPush(value: RespValue): void {
    for (const listener of this.pushListeners) {
      try {
        listener(value);
      } catch (cause) {
        this.notifyError(toError(cause));
      }
    }
  }

  private notifyError(error: Error): void {
    try {
      this.options.onError?.(error);
    } catch {
      return;
    }
  }

  private clearPending(pending: PendingCommand): void {
    if (pending.timer !== undefined) {
      clearTimeout(pending.timer);
      pending.timer = undefined;
    }
    if (pending.signal !== undefined && pending.abortHandler !== undefined) {
      pending.signal.removeEventListener('abort', pending.abortHandler);
    }
  }

  private failConnection(error: Error): void {
    if (this.terminalError !== undefined) {
      return;
    }
    this.terminalError = error;
    this.connected = false;
    this.closing = true;
    this.notifyError(error);
    this.rejectPending(error);
    if (!this.socket.destroyed) {
      this.socket.destroy(error);
    }
  }

  private rejectPending(error: Error): void {
    let pending: PendingCommand | undefined;
    while ((pending = this.takePending()) !== undefined) {
      this.clearPending(pending);
      pending.reject(error);
    }
  }
}

function createRedisSocket(options: RedisProtocolClientOptions): RedisSocket {
  const address = options.socketPath === undefined
    ? { host: options.host ?? '127.0.0.1', port: options.port ?? 6379 }
    : { path: options.socketPath };
  if (options.tls === undefined || options.tls === false) {
    return createConnection(address);
  }
  const tlsOptions = typeof options.tls === 'boolean' ? {} : options.tls;
  // Node.js sends no SNI unless a server name is given, and SNI cannot carry an IP address.
  const servername = 'host' in address && isIP(address.host) === 0 ? { servername: address.host } : {};
  return connectTls({ ...servername, ...tlsOptions, ...address });
}

function validateOptions(options: RedisProtocolClientOptions): void {
  if (options.socketPath !== undefined && typeof options.socketPath !== 'string') {
    throw new TypeError('socketPath must be a string');
  }
  if (options.host !== undefined && typeof options.host !== 'string') {
    throw new TypeError('host must be a string');
  }
  if (options.username !== undefined && typeof options.username !== 'string') {
    throw new TypeError('username must be a string');
  }
  if (options.password !== undefined && typeof options.password !== 'string' && !(options.password instanceof Uint8Array)) {
    throw new TypeError('password must be a string or Uint8Array');
  }
  if (options.clientName !== undefined && typeof options.clientName !== 'string') {
    throw new TypeError('clientName must be a string');
  }
  if (options.tls !== undefined && typeof options.tls !== 'boolean' && (typeof options.tls !== 'object' || options.tls === null || Array.isArray(options.tls))) {
    throw new TypeError('tls must be a boolean or TLS connection options object');
  }
  if (options.onPush !== undefined && typeof options.onPush !== 'function') {
    throw new TypeError('onPush must be a function');
  }
  if (options.onError !== undefined && typeof options.onError !== 'function') {
    throw new TypeError('onError must be a function');
  }
  if (options.socketPath !== undefined && (options.host !== undefined || options.port !== undefined)) {
    throw new TypeError('socketPath cannot be combined with host or port');
  }
  if (options.socketPath !== undefined && (options.socketPath.length === 0 || options.socketPath.includes('\0'))) {
    throw new TypeError('socketPath must be non-empty and contain no zero byte');
  }
  if (options.host !== undefined && (options.host.length === 0 || options.host.includes('\0'))) {
    throw new TypeError('host must be non-empty and contain no zero byte');
  }
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 1 || options.port > 65535)) {
    throw new RangeError('port must be between 1 and 65535');
  }
  if (options.username !== undefined && options.password === undefined) {
    throw new TypeError('username requires a password');
  }
  if (options.database !== undefined && (!Number.isSafeInteger(options.database) || options.database < 0 || options.database > 0x7fff_ffff)) {
    throw new RangeError('database must be a non-negative signed 32-bit integer');
  }
  validateTimeout(options.connectionTimeoutMs ?? defaultConnectTimeoutMs, 'connectionTimeoutMs');
  validateTimeout(options.commandTimeoutMs ?? 0, 'commandTimeoutMs');
  validateTimeout(options.closeTimeoutMs ?? defaultCloseTimeoutMs, 'closeTimeoutMs');
  validateLimit(options.maxPendingCommands ?? defaultMaxPendingCommands, 'maxPendingCommands', 1);
  validateLimit(options.maxQueuedBytes ?? defaultMaxQueuedBytes, 'maxQueuedBytes', 1);
  validateLimit(options.maxCommandBytes ?? defaultMaxCommandBytes, 'maxCommandBytes', 1);
  validateLimit(options.maxPipelineBytes ?? defaultMaxPipelineBytes, 'maxPipelineBytes', 1);
  const protocolVersion = options.protocolVersion;
  if (protocolVersion !== undefined && protocolVersion !== 'auto' && protocolVersion !== 2 && protocolVersion !== 3) {
    throw new TypeError('protocolVersion must be "auto", 2, or 3');
  }
  new RespDecoder({
    ...options.decoderOptions,
    protocolVersion: 3,
  });
}

function validateTimeout(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > maxTimeoutMs) {
    throw new RangeError(`${name} must be between 0 and ${maxTimeoutMs}`);
  }
}

function validateLimit(value: number, name: string, minimum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be a safe integer of at least ${minimum}`);
  }
}

function isOutputLimitError(cause: unknown): cause is RespProtocolError {
  return cause instanceof RespProtocolError && cause.message.includes('output limit');
}

function getCommandName(args: readonly RespCommandArgument[]): string {
  const first = args[0];
  if (first === undefined) {
    return '';
  }
  if (typeof first === 'string') {
    if (first.length > 64) {
      return '';
    }
    for (let index = 0; index < first.length; index += 1) {
      if (first.charCodeAt(index) > 0x7f) {
        return '';
      }
    }
    return first.toUpperCase();
  }
  if (typeof first === 'number' || typeof first === 'bigint') {
    const value = String(first);
    return value.length <= 64 ? value.toUpperCase() : '';
  }
  if (first.byteLength > 64) {
    return '';
  }
  let value = '';
  for (const byte of first) {
    if (byte > 0x7f) {
      return '';
    }
    value += String.fromCharCode(byte);
  }
  return value.toUpperCase();
}

function subscriptionProgress(name: string, argumentCount: number): SubscriptionProgress | undefined {
  switch (name) {
    case 'SUBSCRIBE':
      return argumentCount > 1 ? { acknowledgement: 'subscribe', remaining: argumentCount - 1, responses: [] } : undefined;
    case 'PSUBSCRIBE':
      return argumentCount > 1 ? { acknowledgement: 'psubscribe', remaining: argumentCount - 1, responses: [] } : undefined;
    case 'SSUBSCRIBE':
      return argumentCount > 1 ? { acknowledgement: 'ssubscribe', remaining: argumentCount - 1, responses: [] } : undefined;
    case 'UNSUBSCRIBE':
      return { acknowledgement: 'unsubscribe', remaining: argumentCount > 1 ? argumentCount - 1 : null, responses: [] };
    case 'PUNSUBSCRIBE':
      return { acknowledgement: 'punsubscribe', remaining: argumentCount > 1 ? argumentCount - 1 : null, responses: [] };
    case 'SUNSUBSCRIBE':
      return { acknowledgement: 'sunsubscribe', remaining: argumentCount > 1 ? argumentCount - 1 : null, responses: [] };
    default:
      return undefined;
  }
}

/** The length of `punsubscribe`, the longest Pub/Sub message kind. */
const maxPubSubKindBytes = 12;

function getPubSubKind(value: RespValue): string | undefined {
  if (value.kind !== 'push' && value.kind !== 'array') {
    return undefined;
  }
  const first = value.items[0];
  if (first === undefined || ('value' in first && Buffer.isBuffer(first.value) && first.value.length > maxPubSubKindBytes)) {
    return undefined;
  }
  const token = valueAsText(first)?.toLowerCase();
  switch (token) {
    case 'subscribe':
    case 'psubscribe':
    case 'ssubscribe':
    case 'unsubscribe':
    case 'punsubscribe':
    case 'sunsubscribe':
    case 'message':
    case 'pmessage':
    case 'smessage':
      return token;
    default:
      return undefined;
  }
}

function isSubscriptionAck(kind: string): kind is SubscriptionAck {
  return Object.hasOwn(subscriptionAcks, kind);
}

function isErrorReply(value: RespValue): value is RespSimpleError | RespBulkError {
  return value.kind === 'simple-error' || value.kind === 'bulk-error';
}

function readSubscriptionName(value: RespValue): string | undefined {
  if (value.kind !== 'push' && value.kind !== 'array') {
    return undefined;
  }
  const name = value.items[1];
  // Channel names are arbitrary bytes; latin1 keeps distinct names distinct.
  return name?.kind === 'bulk-string' || name?.kind === 'simple-string' ? name.value.toString('latin1') : undefined;
}

function readSubscriptionCount(value: RespValue): number | undefined {
  if (value.kind !== 'push' && value.kind !== 'array') {
    return undefined;
  }
  const last = value.items[value.items.length - 1];
  if (last?.kind === 'integer' && last.value >= 0n && last.value <= BigInt(Number.MAX_SAFE_INTEGER)) {
    return Number(last.value);
  }
  const text = last === undefined ? undefined : valueAsText(last);
  if (text !== undefined && /^[0-9]+$/.test(text)) {
    const count = Number(text);
    return Number.isSafeInteger(count) ? count : undefined;
  }
  return undefined;
}

function valueAsText(value: RespValue): string | undefined {
  if (value.kind === 'simple-string' || value.kind === 'bulk-string' || value.kind === 'bulk-error' || value.kind === 'simple-error') {
    return value.value.toString('utf8');
  }
  return undefined;
}

function unwrapAttributes(value: RespValue): RespValue {
  let current = value;
  while (current.kind === 'attribute') {
    current = current.value;
  }
  return current;
}

function readBuffers(command: string, count: number, reply: RespValue): (Buffer | null)[] {
  const core = unwrapAttributes(reply);
  if (core.kind !== 'array' || core.items.length !== count) {
    throw new RespProtocolError(`Expected ${command} to return an array of ${count} values`);
  }
  return core.items.map((item, i) => {
    const value = unwrapAttributes(item);
    switch (value.kind) {
      case 'bulk-string': return value.value;
      case 'streamed-bulk-string': return Buffer.concat(value.chunks);
      case 'null':
      case 'null-bulk-string': return null;
      default: throw new RespProtocolError(`Expected a bulk string or null at ${command} index ${i}, got ${value.kind}`);
    }
  });
}

function createServerError(response: Buffer): RedisServerError {
  const message = response.toString('utf8');
  const code = /^([A-Z][A-Z0-9_-]*)/.exec(message)?.[1];
  return new RedisServerError(message, code, response);
}

function assertValueForProtocol(value: RespValue, protocolVersion: RespProtocolVersion): void {
  if (protocolVersion === 3) {
    return;
  }
  if (value.kind === 'bulk-string' || value.kind === 'simple-string' || value.kind === 'integer') {
    return;
  }
  const values: RespValue[] = [value];
  while (values.length > 0) {
    const current = values.pop();
    if (current === undefined) {
      continue;
    }
    switch (current.kind) {
      case 'simple-string':
      case 'simple-error':
      case 'integer':
      case 'bulk-string':
      case 'null-bulk-string':
      case 'null-array':
        break;
      case 'array':
        if (current.streamed === true) {
          throw new RespProtocolError('Received a streamed RESP array while using RESP2');
        }
        for (const item of current.items) {
          values.push(item);
        }
        break;
      default:
        throw new RespProtocolError(`Received RESP3 ${current.kind} while using RESP2`);
    }
  }
}

/** Joins neighbouring small writes. The result is reversed so that callers can `pop()` it in order. */
function joinWrites(writes: readonly Buffer[]): Buffer[] {
  const batches: Buffer[] = [];
  let start = 0;
  while (start < writes.length) {
    let end = start + 1;
    let length = writes[start]!.length;
    while (end < writes.length && length + writes[end]!.length <= maxJoinedWriteBytes) {
      length += writes[end]!.length;
      end += 1;
    }
    batches.push(end === start + 1 ? writes[start]! : Buffer.concat(writes.slice(start, end), length));
    start = end;
  }
  return batches.reverse();
}

function waitForSocketClose(socket: Socket): Promise<void> {
  if (socket.closed) {
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    socket.once('close', () => resolve());
  });
}

function readHelloProtocolVersion(value: RespValue): RespProtocolVersion {
  const core = unwrapAttributes(value);
  let protocolValue: RespValue | undefined;
  if (core.kind === 'map') {
    protocolValue = core.entries.find(([key]) => valueAsText(key)?.toLowerCase() === 'proto')?.[1];
  } else if (core.kind === 'array') {
    for (let index = 0; index + 1 < core.items.length; index += 2) {
      if (valueAsText(core.items[index]!)?.toLowerCase() === 'proto') {
        protocolValue = core.items[index + 1];
        break;
      }
    }
  }
  let protocolText: string | undefined;
  if (protocolValue?.kind === 'integer') {
    protocolText = String(protocolValue.value);
  } else if (protocolValue !== undefined) {
    protocolText = valueAsText(protocolValue);
  }
  if (protocolText === '2') {
    return 2;
  }
  if (protocolText === '3') {
    return 3;
  }
  throw new RespProtocolError('Redis HELLO reply did not include a supported protocol version');
}

function isUnknownHello(cause: unknown): boolean {
  if (!(cause instanceof RedisServerError)) {
    return false;
  }
  const message = cause.message.toLowerCase();
  return message.includes('unknown command') && message.includes('hello');
}

function isNoProtocol(cause: unknown): boolean {
  return cause instanceof RedisServerError && cause.code === 'NOPROTO';
}

function abortError(signal: AbortSignal | undefined): Error {
  if (signal?.reason instanceof Error) {
    return signal.reason;
  }
  const error = new Error('Redis command was aborted');
  error.name = 'AbortError';
  return error;
}

function toError(cause: unknown): Error {
  return cause instanceof Error ? cause : new Error(String(cause));
}
