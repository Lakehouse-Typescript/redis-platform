import { once } from 'node:events';
import { createConnection, isIP, type Socket } from 'node:net';
import { connect as connectTls, type TLSSocket } from 'node:tls';
import { RedisCommandTimeoutError, RedisServerError, RespProtocolError } from './errors.js';
import { RespDecoder } from './decoder.js';
import { encodeCommand } from './encoder.js';
import { array } from './values.js';
import type {
  RedisCommandOptions,
  RedisProtocolClientOptions,
  RespBulkError,
  RespCommandArgument,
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

type RedisSocket = Socket | TLSSocket;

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
  readonly signal: AbortSignal | undefined;
  abortHandler: (() => void) | undefined;
  readonly subscription: SubscriptionProgress | undefined;
  readonly name: string;
  timer: ReturnType<typeof setTimeout> | undefined;
  settled: boolean;
}

interface EncodedCommand {
  readonly args: readonly RespCommandArgument[];
  readonly bytes: Buffer;
}

export class RedisProtocolClient {
  private readonly decoder: RespDecoder;
  private readonly pending: (PendingCommand | undefined)[] = [];
  private pendingIndex = 0;
  private readonly pushListeners = new Set<(value: RespValue) => void>();
  private readonly maxPendingCommands: number;
  private readonly maxQueuedBytes: number;
  private readonly maxCommandBytes: number;
  private readonly maxPipelineBytes: number;
  private readonly commandTimeoutMs: number;
  private writeQueue: Promise<void> = Promise.resolve();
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
    const requestedVersion = options.protocolVersion ?? 'auto';
    this.decoder = new RespDecoder({
      ...options.decoderOptions,
      protocolVersion: requestedVersion === 2 ? 2 : 3,
    });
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
    return this.pending.length - this.pendingIndex;
  }

  private takePending(): PendingCommand | undefined {
    const pending = this.pending[this.pendingIndex];
    if (pending === undefined) return undefined;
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
      bytes = this.encode(args, outputLimit);
    } catch (cause) {
      if (availableQueuedBytes <= this.maxCommandBytes && isOutputLimitError(cause)) {
        return Promise.reject(new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`, { cause }));
      }
      return Promise.reject(cause);
    }
    return this.enqueueCommands([{ args, bytes }], options)[0]!;
  }

  pipeline(
    commands: readonly (readonly RespCommandArgument[])[],
    options: RedisCommandOptions = {},
  ): Promise<(RespValue | RedisServerError)[]> {
    if (commands.length === 0) {
      return Promise.resolve([]);
    }
    for (const args of commands) {
      if (args.length === 0) {
        throw new TypeError('A Redis command must contain at least its command name');
      }
      if (subscriptionProgress(args) !== undefined) {
        throw new TypeError('Subscription commands must be sent individually');
      }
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

    const encoded: EncodedCommand[] = [];
    let byteLength = 0;
    for (const args of commands) {
      const remainingPipelineBytes = this.maxPipelineBytes - byteLength;
      const remainingQueuedBytes = this.maxQueuedBytes - this.queuedWriteBytes - byteLength;
      const outputLimit = Math.min(this.maxCommandBytes, remainingPipelineBytes, remainingQueuedBytes);
      if (outputLimit <= 0) {
        if (remainingPipelineBytes <= remainingQueuedBytes) {
          throw new RangeError(`Redis pipeline exceeds the ${this.maxPipelineBytes}-byte output limit`);
        }
        throw new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`);
      }
      let bytes: Buffer;
      try {
        bytes = this.encode(args, outputLimit);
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
      encoded.push({ args, bytes });
      byteLength += bytes.length;
    }
    return Promise.all(this.enqueueCommands(encoded, options).map((reply) =>
      reply.catch((error: unknown) => {
        if (error instanceof RedisServerError) return error;
        throw error;
      }),
    ));
  }

  ping(payload?: RespCommandArgument, options: RedisCommandOptions = {}): Promise<RespValue> {
    return payload === undefined
      ? this.sendCommand(['PING'], options)
      : this.sendCommand(['PING', payload], options);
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
        this.helloResponse = response;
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
      await this.writeQueue;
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

  private encode(args: readonly RespCommandArgument[], maxOutputBytes = this.maxCommandBytes): Buffer {
    return encodeCommand(args, { maxOutputBytes });
  }

  private enqueueCommands(commands: readonly EncodedCommand[], options: RedisCommandOptions): Promise<RespValue>[] {
    if (!this.isConnected) {
      const error = this.terminalError ?? new Error('Redis client is not connected');
      return commands.map(() => Promise.reject(error));
    }
    if (options.signal?.aborted === true) {
      return commands.map(() => Promise.reject(abortError(options.signal)));
    }
    validateTimeout(options.timeoutMs ?? this.commandTimeoutMs, 'timeoutMs');
    if (commands.length > this.maxPendingCommands - this.pendingCommandCount) {
      const error = new RangeError(`Redis client cannot queue more than ${this.maxPendingCommands} commands`);
      return commands.map(() => Promise.reject(error));
    }
    const byteLength = commands.reduce((total, command) => total + command.bytes.length, 0);
    if (byteLength > this.maxQueuedBytes - this.queuedWriteBytes) {
      const error = new RangeError(`Redis client cannot queue more than ${this.maxQueuedBytes} command bytes`);
      return commands.map(() => Promise.reject(error));
    }

    const bytes = commands.length === 1
      ? commands[0]!.bytes
      : Buffer.concat(commands.map((command) => command.bytes), byteLength);

    const pendingEntries: PendingCommand[] = [];
    const promises: Promise<RespValue>[] = [];
    for (const command of commands) {
      const entry = this.createPending(command.args, options);
      pendingEntries.push(entry.pending);
      promises.push(entry.promise);
    }
    for (const pending of pendingEntries) this.pending.push(pending);
    this.queuedWriteBytes += byteLength;
    void this.queueWrite(bytes);
    return promises;
  }

  private createPending(
    args: readonly RespCommandArgument[],
    options: RedisCommandOptions,
  ): { readonly pending: PendingCommand; readonly promise: Promise<RespValue> } {
    const timeoutMs = options.timeoutMs ?? this.commandTimeoutMs;
    validateTimeout(timeoutMs, 'timeoutMs');
    let resolvePromise: (value: RespValue) => void = () => undefined;
    let rejectPromise: (error: Error) => void = () => undefined;
    const promise = new Promise<RespValue>((resolve, reject) => {
      resolvePromise = resolve;
      rejectPromise = reject;
    });
    const pending: PendingCommand = {
      resolve: resolvePromise,
      reject: rejectPromise,
      signal: options.signal,
      abortHandler: undefined,
      subscription: subscriptionProgress(args),
      name: getCommandName(args),
      timer: undefined,
      settled: false,
    };
    if (timeoutMs > 0) {
      pending.timer = setTimeout(() => this.failConnection(new RedisCommandTimeoutError(timeoutMs)), timeoutMs);
      pending.timer.unref?.();
    }
    if (options.signal !== undefined) {
      const abortHandler = (): void => this.failConnection(abortError(options.signal));
      pending.signal?.addEventListener('abort', abortHandler, { once: true });
      pending.abortHandler = abortHandler;
    }
    return { pending, promise };
  }

  private queueWrite(bytes: Buffer): Promise<void> {
    const operation = this.writeQueue.then(() => this.writeBuffer(bytes));
    this.writeQueue = operation.catch((cause: unknown) => {
      this.failConnection(toError(cause));
    }).finally(() => {
      this.queuedWriteBytes -= bytes.length;
    });
    return this.writeQueue;
  }

  private writeBuffer(bytes: Buffer): Promise<void> {
    if (!this.connected || this.closing || this.socket.destroyed) {
      return Promise.reject(this.terminalError ?? new Error('Redis connection is closed'));
    }
    return new Promise<void>((resolve, reject) => {
      let callbackComplete = false;
      let drainComplete = true;
      let settled = false;
      const cleanup = (): void => {
        this.socket.off('drain', onDrain);
        this.socket.off('close', onClose);
        this.socket.off('error', onError);
      };
      const fail = (error: Error): void => {
        if (settled) {
          return;
        }
        settled = true;
        cleanup();
        reject(error);
      };
      const finish = (): void => {
        if (!settled && callbackComplete && drainComplete) {
          settled = true;
          cleanup();
          resolve();
        }
      };
      const onDrain = (): void => {
        drainComplete = true;
        finish();
      };
      const onClose = (): void => fail(new Error('Redis connection closed before the write completed'));
      const onError = (error: Error): void => fail(error);
      this.socket.once('close', onClose);
      this.socket.once('error', onError);
      try {
        const writable = this.socket.write(bytes, (error?: Error | null) => {
          if (error !== undefined && error !== null) {
            fail(error);
            return;
          }
          callbackComplete = true;
          finish();
        });
        if (!writable) {
          drainComplete = false;
          this.socket.once('drain', onDrain);
        }
      } catch (cause) {
        fail(toError(cause));
      }
    });
  }

  private readonly onData = (chunk: Buffer): void => {
    try {
      for (const value of this.decoder.push(chunk)) {
        this.handleValue(value);
      }
    } catch (cause) {
      this.failConnection(toError(cause));
    }
  };

  private readonly onSocketError = (error: Error): void => {
    this.failConnection(error);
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
    if (this.terminalError === undefined && this.closing) {
      this.connected = false;
      this.rejectPending(new Error('Redis connection closed before all command replies arrived'));
      return;
    }
    this.failConnection(this.terminalError ?? new Error('Redis connection closed'));
  };

  private handleValue(value: RespValue): void {
    const core = unwrapAttributes(value);
    const head = this.pending[this.pendingIndex];
    const replyVersion = head?.name === 'HELLO' && core.kind !== 'push' && !isErrorReply(core)
      ? readHelloProtocolVersion(core)
      : this.currentProtocolVersion;
    assertValueForProtocol(value, replyVersion);
    if (core.kind === 'push') {
      if (this.currentProtocolVersion !== 3) {
        throw new RespProtocolError('Received a RESP3 push while using RESP2');
      }
      this.handlePush(value, core);
      return;
    }

    const acknowledgement = getPubSubKind(core);
    const matchingSubscriptionAck = acknowledgement !== undefined
      && head?.subscription !== undefined
      && head.subscription.acknowledgement === acknowledgement;
    const subscribedMessage = this.currentProtocolVersion === 2
      && this.isSubscribed()
      && acknowledgement !== undefined;
    if (matchingSubscriptionAck || subscribedMessage) {
      this.handlePush(value, core);
      return;
    }

    const pending = this.takePending();
    if (pending === undefined) {
      throw new RespProtocolError('Received a Redis reply with no matching command');
    }
    this.clearPending(pending);
    if (isErrorReply(core)) {
      pending.settled = true;
      pending.reject(createServerError(core.value));
      return;
    }
    if (pending.name === 'HELLO') {
      this.currentProtocolVersion = replyVersion;
    } else if (pending.name === 'RESET') {
      // RESET returns the connection to RESP2 and drops its subscriptions.
      this.currentProtocolVersion = 2;
      for (const names of Object.values(this.subscriptions)) names.clear();
    }
    pending.settled = true;
    pending.resolve(value);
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
        pending.settled = true;
        pending.resolve(array(subscription.responses));
      }
    }
    this.notifyPush(original);
  }

  private isSubscribed(): boolean {
    return Object.values(this.subscriptions).some((names) => names.size > 0);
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
      if (!pending.settled) {
        pending.settled = true;
        pending.reject(error);
      }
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
    protocolVersion: protocolVersion === 2 ? 2 : 3,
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

function subscriptionProgress(args: readonly RespCommandArgument[]): SubscriptionProgress | undefined {
  const name = getCommandName(args);
  switch (name) {
    case 'SUBSCRIBE':
      return args.length > 1 ? { acknowledgement: 'subscribe', remaining: args.length - 1, responses: [] } : undefined;
    case 'PSUBSCRIBE':
      return args.length > 1 ? { acknowledgement: 'psubscribe', remaining: args.length - 1, responses: [] } : undefined;
    case 'SSUBSCRIBE':
      return args.length > 1 ? { acknowledgement: 'ssubscribe', remaining: args.length - 1, responses: [] } : undefined;
    case 'UNSUBSCRIBE':
      return { acknowledgement: 'unsubscribe', remaining: args.length > 1 ? args.length - 1 : null, responses: [] };
    case 'PUNSUBSCRIBE':
      return { acknowledgement: 'punsubscribe', remaining: args.length > 1 ? args.length - 1 : null, responses: [] };
    case 'SUNSUBSCRIBE':
      return { acknowledgement: 'sunsubscribe', remaining: args.length > 1 ? args.length - 1 : null, responses: [] };
    default:
      return undefined;
  }
}

function getPubSubKind(value: RespValue): string | undefined {
  if (value.kind !== 'push' && value.kind !== 'array') {
    return undefined;
  }
  const first = value.items[0];
  if (first === undefined) {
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

function createServerError(response: Buffer): RedisServerError {
  const message = response.toString('utf8');
  const code = /^([A-Z][A-Z0-9_-]*)/.exec(message)?.[1];
  return new RedisServerError(message, code, response);
}

function assertValueForProtocol(value: RespValue, protocolVersion: RespProtocolVersion): void {
  if (protocolVersion === 3) {
    return;
  }
  const values = [value];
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
