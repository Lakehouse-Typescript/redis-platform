import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { createServer as createTlsServer } from 'node:tls';
import { RedisCommandError, RespProtocolError, RespUnexpectedEofError } from './errors.js';
import { RespDecoder } from './decoder.js';
import { encodeRespValue } from './encoder.js';
import { noReply } from './types.js';
import {
  array,
  bulkString,
  integer,
  map,
  nullBulkString,
  simpleError,
  simpleString,
} from './values.js';
import type {
  RedisAuthenticationRequest,
  RedisCommandRequest,
  RedisProtocolServerOptions,
  RedisSessionContext,
  RespCommandResponse,
  RespMapEntry,
  RespProtocolVersion,
  RespPush,
  RespSimpleError,
  RespValue,
} from './types.js';

const defaultPort = 6379;
const defaultMaxConnections = 10_000;
const defaultMaxPendingCommands = 10_000;
const defaultMaxQueuedBytes = 64 * 1024 * 1024;
const defaultMaxResponseBytes = 512 * 1024 * 1024 + 1024 * 1024;
const maxBufferedReplies = 256;
const maxBufferedReplyBytes = 64 * 1024;
const lingerMs = 1_000;

interface MutableSession {
  id: number;
  remoteAddress?: string;
  protocolVersion: RespProtocolVersion;
  username?: string;
  clientName?: string;
  database: number;
  authenticated: boolean;
}

interface QueuedRequest {
  readonly value: RespValue;
}

interface ActiveClient {
  readonly socket: Socket;
  readonly session: MutableSession;
  readonly decoder: RespDecoder;
  readonly requests: (QueuedRequest | undefined)[];
  requestIndex: number;
  /** Input bytes decoded since the request queue was last empty. */
  queuedBytes: number;
  pendingInput: Buffer | undefined;
  inputError: RespProtocolError | undefined;
  readonly reportedErrors: WeakSet<Error>;
  readonly replyBuffers: Buffer[];
  replyBytes: number;
  replyFlush: NodeJS.Immediate | undefined;
  writeBytes: number;
  writeQueue: Promise<void>;
  ready: Promise<void>;
  processing: boolean;
  closed: boolean;
  stopping: boolean;
  closingAfterReply: boolean;
  inputEnded: boolean;
  decoderFinished: boolean;
  currentAbort: AbortController | undefined;
}

interface CommandOutcome {
  readonly value: RespCommandResponse | typeof noReply;
  readonly closeAfterWrite?: true;
}

function queuedRequests(client: ActiveClient): number {
  return client.requests.length - client.requestIndex;
}

function clearRequests(client: ActiveClient): void {
  client.requests.length = 0;
  client.requestIndex = 0;
  client.queuedBytes = 0;
}

function clearReplies(client: ActiveClient): void {
  if (client.replyFlush !== undefined) {
    clearImmediate(client.replyFlush);
    client.replyFlush = undefined;
  }
  client.replyBuffers.length = 0;
  client.replyBytes = 0;
}

function takeRequest(client: ActiveClient): QueuedRequest | undefined {
  const request = client.requests[client.requestIndex];
  if (request === undefined) return undefined;
  client.requests[client.requestIndex] = undefined;
  client.requestIndex += 1;
  if (client.requestIndex === client.requests.length) {
    clearRequests(client);
  } else if (client.requestIndex >= 1024 && client.requestIndex * 2 >= client.requests.length) {
    client.requests.splice(0, client.requestIndex);
    client.requestIndex = 0;
  }
  return request;
}

interface ParsedHello {
  readonly protocolVersion: RespProtocolVersion;
  readonly username?: string;
  readonly password?: Buffer;
  readonly clientName?: string;
}

export class RedisProtocolServer {
  private readonly server: Server;
  private readonly clients = new Set<ActiveClient>();
  /** Every open connection, including TLS handshakes and rejected clients. */
  private readonly sockets = new Set<Socket>();
  private readonly closeHooks = new Set<Promise<void>>();
  private readonly maxConnections: number;
  private readonly maxPendingCommands: number;
  private readonly maxQueuedBytes: number;
  private readonly maxResponseBytes: number;
  private closed = false;
  private nextClientId = 1;
  private listenPromise: Promise<AddressInfo | string | null> | undefined;
  private closePromise: Promise<void> | undefined;

  constructor(private readonly options: RedisProtocolServerOptions) {
    validateOptions(options);
    this.maxConnections = options.maxConnections ?? defaultMaxConnections;
    this.maxPendingCommands = options.maxPendingCommands ?? defaultMaxPendingCommands;
    this.maxQueuedBytes = options.maxQueuedBytes ?? defaultMaxQueuedBytes;
    this.maxResponseBytes = options.maxResponseBytes ?? defaultMaxResponseBytes;
    const accept = (socket: Socket): void => this.accept(socket);
    this.server = options.tls === undefined
      ? createServer({ allowHalfOpen: true }, accept)
      : createTlsServer({ ...options.tls, allowHalfOpen: true }, accept);
    this.server.on('error', (error) => this.reportError(error));
    this.server.on('connection', (socket: Socket) => {
      if (this.closed) {
        socket.destroy();
        return;
      }
      this.sockets.add(socket);
      socket.once('close', () => this.sockets.delete(socket));
    });
    this.server.on('tlsClientError', (error: Error) => {
      if (!this.closed) this.reportError(error);
    });
  }

  address(): AddressInfo | string | null {
    return this.server.address();
  }

  listen(): Promise<AddressInfo | string | null> {
    if (this.closed) {
      return Promise.reject(new Error('Redis protocol server has been closed'));
    }
    if (this.server.listening) {
      return Promise.resolve(this.server.address());
    }
    if (this.listenPromise !== undefined) {
      return this.listenPromise;
    }
    this.listenPromise = new Promise((resolve, reject) => {
      const onError = (error: Error): void => {
        this.server.off('listening', onListening);
        this.listenPromise = undefined;
        reject(error);
      };
      const onListening = (): void => {
        this.server.off('error', onError);
        this.listenPromise = undefined;
        resolve(this.server.address());
      };
      this.server.once('error', onError);
      this.server.once('listening', onListening);
      this.server.listen(this.listenOptions());
    });
    return this.listenPromise;
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise;
    }
    this.closed = true;
    for (const client of this.clients) {
      this.stopClient(client, undefined, new Error('Redis protocol server is closing'));
    }
    for (const socket of this.sockets) {
      socket.destroy();
    }
    this.closePromise = this.closeServer();
    return this.closePromise;
  }

  private async closeServer(): Promise<void> {
    await this.listenPromise?.catch(() => null);
    if (!this.server.listening) {
      await this.waitForCloseHooks();
      return;
    }
    await new Promise<void>((resolve, reject) => {
      this.server.close((error) => {
        if (error !== undefined) {
          reject(error);
        } else {
          resolve();
        }
      });
    });
    await this.waitForCloseHooks();
  }

  private async waitForCloseHooks(): Promise<void> {
    while (this.closeHooks.size > 0) {
      await Promise.all([...this.closeHooks]);
    }
  }

  private listenOptions(): { path: string } | { port: number; host: string } {
    if (this.options.socketPath !== undefined) {
      return { path: this.options.socketPath };
    }
    return {
      port: this.options.port ?? defaultPort,
      host: this.options.host ?? '127.0.0.1',
    };
  }

  private accept(socket: Socket): void {
    if (this.closed) {
      socket.destroy();
      return;
    }
    if (this.clients.size >= this.maxConnections) {
      // The peer may reset the connection; without a listener that would be an uncaught error.
      socket.on('error', () => undefined);
      socket.write(encodeRespValue(simpleError('ERR max number of clients reached'), { protocolVersion: 2 }));
      finishSocket(socket);
      return;
    }
    socket.setNoDelay(true);
    const session: MutableSession = {
      id: this.nextClientId++,
      ...(socket.remoteAddress === undefined ? {} : { remoteAddress: socket.remoteAddress }),
      protocolVersion: 2,
      database: 0,
      authenticated: this.options.authenticate === undefined,
    };
    const client: ActiveClient = {
      socket,
      session,
      decoder: new RespDecoder({ ...this.options.decoderOptions, protocolVersion: 3, allowEmptyLines: true }),
      requests: [],
      requestIndex: 0,
      queuedBytes: 0,
      pendingInput: undefined,
      inputError: undefined,
      reportedErrors: new WeakSet(),
      replyBuffers: [],
      replyBytes: 0,
      replyFlush: undefined,
      writeBytes: 0,
      writeQueue: Promise.resolve(),
      ready: Promise.resolve(),
      processing: false,
      closed: false,
      stopping: false,
      closingAfterReply: false,
      inputEnded: false,
      decoderFinished: false,
      currentAbort: undefined,
    };
    this.clients.add(client);
    socket.on('data', (chunk: Buffer) => this.receive(client, chunk));
    socket.on('error', (error) => {
      this.reportClientError(client, error);
      this.stopClient(client, error);
    });
    socket.once('end', () => this.endInput(client));
    socket.once('close', () => this.closeClient(client));
    client.ready = Promise.resolve()
      .then(() => this.options.onConnect?.(sessionView(session)))
      .then(() => undefined)
      .catch((cause: unknown) => {
        const error = toError(cause);
        if (!client.stopping && !client.closed) {
          this.reportClientError(client, error);
          this.stopClient(client, error);
        }
      });
  }

  private receive(client: ActiveClient, chunk: Buffer): void {
    if (client.closed || client.stopping || client.closingAfterReply || client.inputError !== undefined) {
      return;
    }
    try {
      client.socket.pause();
      if (client.pendingInput !== undefined) {
        throw new Error('Redis client received input while its socket was paused');
      }
      client.pendingInput = chunk;
      this.pumpInput(client);
      this.process(client);
    } catch (cause) {
      const error = toError(cause);
      this.reportClientError(client, error);
      this.stopClient(client, error);
    }
  }

  private pumpInput(client: ActiveClient): void {
    if (client.inputError !== undefined) return;
    try {
      this.decodeInput(client);
    } catch (cause) {
      if (!(cause instanceof RespProtocolError)) throw cause;
      // Commands decoded before the error still run; processQueue then reports it to the peer.
      client.inputError = cause;
      client.pendingInput = undefined;
      this.reportClientError(client, cause);
    }
  }

  private decodeInput(client: ActiveClient): void {
    const decoded: RespValue[] = [];
    while (client.pendingInput !== undefined) {
      const capacity = this.inputCapacity(client);
      if (capacity <= 0) return;

      // A top-level RESP value consumes at least one new byte. Limiting the
      // input slice to the available slots keeps the decoded queue bounded.
      const size = Math.min(capacity, client.pendingInput.length);
      const input = client.pendingInput.subarray(0, size);
      client.pendingInput = size === client.pendingInput.length ? undefined : client.pendingInput.subarray(size);
      client.queuedBytes += size;
      try {
        client.decoder.push(input, decoded);
      } finally {
        for (const value of decoded) client.requests.push({ value });
        decoded.length = 0;
      }
    }

    if (client.inputEnded && !client.decoderFinished) {
      client.decoder.finish();
      client.decoderFinished = true;
    }
    if (!client.inputEnded && this.inputCapacity(client) > 0) {
      client.socket.resume();
    }
  }

  private inputCapacity(client: ActiveClient): number {
    const queued = queuedRequests(client);
    if (queued > 0 && client.queuedBytes >= this.maxQueuedBytes) return 0;
    return this.maxPendingCommands - queued - Number(client.currentAbort !== undefined);
  }

  private endInput(client: ActiveClient): void {
    if (client.closed || client.stopping) {
      return;
    }
    client.inputEnded = true;
    try {
      this.pumpInput(client);
      this.process(client);
    } catch (cause) {
      const error = toError(cause);
      this.reportClientError(client, error);
      this.stopClient(client, error);
    }
  }

  private stopClient(
    client: ActiveClient,
    socketError?: Error,
    abortReason: Error = socketError ?? new Error('Redis client connection stopped'),
  ): void {
    if (client.closed || client.stopping) {
      return;
    }
    client.stopping = true;
    clearRequests(client);
    clearReplies(client);
    client.pendingInput = undefined;
    client.currentAbort?.abort(abortReason);
    if (socketError === undefined) {
      client.socket.destroy();
    } else {
      client.socket.destroy(socketError);
    }
  }

  private closeClient(client: ActiveClient): void {
    if (client.closed) {
      return;
    }
    client.closed = true;
    client.stopping = true;
    clearRequests(client);
    clearReplies(client);
    client.pendingInput = undefined;
    client.currentAbort?.abort(new Error('Redis client disconnected'));
    this.clients.delete(client);
    const closeHook = Promise.resolve()
      .then(() => this.options.onClose?.(sessionView(client.session)))
      .catch((cause: unknown) => this.reportClientError(client, toError(cause)));
    this.closeHooks.add(closeHook);
    void closeHook.then(() => this.closeHooks.delete(closeHook));
  }

  private process(client: ActiveClient): void {
    if (client.processing || client.closed || client.stopping || client.closingAfterReply) {
      return;
    }
    client.processing = true;
    void this.processQueue(client).catch((cause: unknown) => {
      if (client.closed || client.stopping) {
        return;
      }
      const error = toError(cause);
      this.reportClientError(client, error);
      this.stopClient(client, error);
    });
  }

  private async processQueue(client: ActiveClient): Promise<void> {
    try {
      await client.ready;
      while (!client.closed && !client.stopping && !client.closingAfterReply && queuedRequests(client) > 0) {
        const request = takeRequest(client);
        if (request === undefined) {
          break;
        }
        const abortController = new AbortController();
        client.currentAbort = abortController;
        let outcome: CommandOutcome;
        try {
          outcome = await this.executeRequest(client, request, abortController.signal);
        } catch (cause) {
          const error = toError(cause);
          if (!client.closed && !client.stopping && !(cause instanceof RedisCommandError)) {
            this.reportClientError(client, error);
          }
          outcome = { value: commandErrorValue(cause) };
        }
        if (client.closed || client.stopping) {
          return;
        }
        if (outcome.value !== noReply) {
          await this.writeValue(client, outcome.value);
        }
        client.currentAbort = undefined;
        if (outcome.closeAfterWrite === true) {
          client.closingAfterReply = true;
          clearRequests(client);
          client.pendingInput = undefined;
          await this.flushReplies(client);
          finishSocket(client.socket);
          return;
        }
        this.pumpInput(client);
      }
      if (!client.closed && !client.stopping) {
        await this.flushReplies(client);
        // More input can arrive during the flush; the finally block handles it.
        if (!client.closed && !client.stopping && queuedRequests(client) === 0) {
          if (client.inputError !== undefined) {
            await this.rejectInput(client, client.inputError);
          } else if (client.inputEnded && client.decoderFinished) {
            client.socket.end();
          }
        }
      }
    } finally {
      client.processing = false;
      if (!client.closed && !client.stopping && !client.closingAfterReply && queuedRequests(client) > 0) {
        this.process(client);
      }
    }
  }

  private async rejectInput(client: ActiveClient, error: RespProtocolError): Promise<void> {
    client.closingAfterReply = true;
    if (!(error instanceof RespUnexpectedEofError)) {
      const message = Buffer.from(`ERR Protocol error: ${error.message}`, 'utf8');
      await this.writeValue(client, simpleError(safeSimpleError(message)));
      await this.flushReplies(client);
    }
    finishSocket(client.socket);
  }

  private async executeRequest(
    client: ActiveClient,
    request: QueuedRequest,
    signal: AbortSignal,
  ): Promise<CommandOutcome> {
    const parsed = parseRequest(request.value, client.session.protocolVersion);
    if (parsed.error !== undefined) {
      return { value: simpleError(`ERR Protocol error: ${parsed.error.message}`) };
    }
    const [commandBytes, ...args] = parsed.args;
    if (commandBytes === undefined) {
      return { value: simpleError('ERR Protocol error: empty command') };
    }
    const name = commandName(commandBytes);
    if (name === undefined) {
      return { value: simpleError('ERR Protocol error: command name must be ASCII') };
    }

    if (name === 'HELLO') {
      return { value: await this.handleHello(client, args) };
    }
    if (name === 'QUIT') {
      return args.length === 0
        ? { value: simpleString('OK'), closeAfterWrite: true }
        : { value: simpleError('ERR wrong number of arguments for QUIT command') };
    }
    if (name === 'AUTH' && this.options.authenticate !== undefined) {
      return { value: await this.handleAuth(client, args) };
    }
    if (!client.session.authenticated) {
      return { value: simpleError('NOAUTH Authentication required.') };
    }
    if (name === 'PING') {
      if (args.length === 0) {
        return { value: simpleString('PONG') };
      }
      if (args.length === 1) {
        return { value: bulkString(args[0]!) };
      }
      return { value: simpleError('ERR wrong number of arguments for PING command') };
    }
    if (name === 'ECHO') {
      return args.length === 1
        ? { value: bulkString(args[0]!) }
        : { value: simpleError('ERR wrong number of arguments for ECHO command') };
    }
    if (name === 'SELECT') {
      if (args.length !== 1) {
        return { value: simpleError('ERR wrong number of arguments for SELECT command') };
      }
      const database = parseDatabase(args[0]!);
      if (database === undefined) {
        return { value: simpleError('ERR DB index is out of range') };
      }
      client.session.database = database;
      return { value: simpleString('OK') };
    }
    if (name === 'CLIENT') {
      const result = this.handleClientCommand(client, args);
      if (result !== undefined) {
        return { value: result };
      }
    }

    const execution: RedisCommandRequest = {
      name,
      args,
      session: sessionView(client.session),
      signal,
      sendPush: (value) => this.writeValue(client, value, false),
    };
    const response = await this.options.execute(execution) as RespValue | typeof noReply;
    if (response === noReply) {
      return { value: noReply };
    }
    if (!isCommandResponse(response)) {
      let core: RespValue = response;
      for (let depth = 0; depth < 128 && core?.kind === 'attribute'; depth += 1) core = core.value;
      throw new TypeError(core?.kind === 'push'
        ? 'RESP3 pushes must be sent with sendPush'
        : 'Redis command handler must return a RESP response');
    }
    return { value: response };
  }

  private async handleHello(client: ActiveClient, args: readonly Buffer[]): Promise<RespCommandResponse> {
    const hello = parseHello(args, client.session.protocolVersion);
    if ('kind' in hello) {
      return hello;
    }
    const maximumVersion = this.options.protocolVersion ?? 3;
    if (hello.protocolVersion > maximumVersion) {
      return simpleError('NOPROTO sorry, this protocol version is not supported.');
    }
    if (hello.password !== undefined) {
      if (this.options.authenticate === undefined || hello.username === undefined) {
        return simpleError('ERR AUTH is not configured on this server');
      }
      const accepted = await this.authenticate(client, hello.username, hello.password);
      if (!accepted) {
        return simpleError('WRONGPASS invalid username-password pair or user is disabled.');
      }
    } else if (!client.session.authenticated) {
      return simpleError('NOAUTH Authentication required.');
    }
    if (hello.username !== undefined) {
      client.session.username = hello.username;
    }
    if (hello.clientName !== undefined) {
      client.session.clientName = hello.clientName;
    }
    client.session.protocolVersion = hello.protocolVersion;
    return this.helloReply(client.session);
  }

  private async handleAuth(client: ActiveClient, args: readonly Buffer[]): Promise<RespCommandResponse> {
    if (args.length !== 1 && args.length !== 2) {
      return simpleError('ERR wrong number of arguments for AUTH command');
    }
    const username = args.length === 1 ? 'default' : args[0]!.toString('utf8');
    const password = args[args.length - 1]!;
    const accepted = await this.authenticate(client, username, password);
    if (!accepted) {
      return simpleError('WRONGPASS invalid username-password pair or user is disabled.');
    }
    client.session.username = username;
    client.session.authenticated = true;
    return simpleString('OK');
  }

  private async authenticate(client: ActiveClient, username: string, password: Buffer): Promise<boolean> {
    const authenticate = this.options.authenticate;
    if (authenticate === undefined) {
      return false;
    }
    const request: RedisAuthenticationRequest = {
      username,
      password,
      session: sessionView(client.session),
    };
    let accepted: boolean;
    try {
      accepted = await authenticate(request);
    } catch (cause) {
      if (cause instanceof RedisCommandError) throw cause;
      // The peer is not trusted yet, so keep the details for onError.
      this.reportClientError(client, toError(cause));
      throw new RedisCommandError('ERR authentication failed because of an internal error');
    }
    if (accepted) {
      client.session.authenticated = true;
    }
    return accepted;
  }

  private helloReply(session: MutableSession): RespCommandResponse {
    const entries: RespMapEntry<RespCommandResponse, RespCommandResponse>[] = [
      [bulkString('server'), bulkString(this.options.serverName ?? 'redis')],
      [bulkString('version'), bulkString(this.options.serverVersion ?? '0.1.0')],
      [bulkString('proto'), integer(session.protocolVersion)],
      [bulkString('id'), integer(session.id)],
      [bulkString('mode'), bulkString(this.options.mode ?? 'standalone')],
      [bulkString('role'), bulkString(this.options.role ?? 'master')],
      [bulkString('modules'), array((this.options.modules ?? []).map((module) => bulkString(module)))],
    ];
    return map(entries);
  }

  private handleClientCommand(client: ActiveClient, args: readonly Buffer[]): RespCommandResponse | undefined {
    const [subcommand, ...rest] = args;
    const name = subcommand === undefined ? undefined : asciiText(subcommand)?.toUpperCase();
    if (name === 'SETNAME') {
      if (rest.length !== 1) {
        return simpleError('ERR wrong number of arguments for CLIENT SETNAME command');
      }
      client.session.clientName = rest[0]!.toString('utf8');
      return simpleString('OK');
    }
    if (name === 'GETNAME' && rest.length === 0) {
      return client.session.clientName === undefined
        ? nullBulkString()
        : bulkString(client.session.clientName);
    }
    if (name === 'ID' && rest.length === 0) {
      return integer(client.session.id);
    }
    return undefined;
  }

  private writeValue(client: ActiveClient, value: RespValue | RespPush, commandReply = true): Promise<void> {
    if (client.closed || client.stopping || client.socket.destroyed) {
      return Promise.reject(new Error('Client socket is closed'));
    }
    let encoded: Buffer;
    try {
      const response = client.session.protocolVersion === 2
        ? toResp2(value, 0, { remainingBulkBytes: this.maxResponseBytes })
        : toResp3(value);
      encoded = encodeRespValue(response, {
        protocolVersion: client.session.protocolVersion,
        maxOutputBytes: this.maxResponseBytes,
      });
    } catch (cause) {
      const error = toError(cause);
      this.reportClientError(client, error);
      if (!commandReply) {
        return Promise.reject(error);
      }
      const detail = 'ERR invalid command response';
      const message = detail.length + 3 <= this.maxResponseBytes ? detail : 'ERR';
      encoded = encodeRespValue(simpleError(message), {
        protocolVersion: client.session.protocolVersion,
        maxOutputBytes: this.maxResponseBytes,
      });
    }
    if (commandReply) {
      client.replyBuffers.push(encoded);
      client.replyBytes += encoded.length;
      if (client.replyBuffers.length >= maxBufferedReplies ||
        client.replyBytes + client.writeBytes >= maxBufferedReplyBytes) {
        return this.flushReplies(client);
      }
      if (client.replyFlush === undefined) {
        client.replyFlush = setImmediate(() => {
          client.replyFlush = undefined;
          void this.flushReplies(client).catch(() => undefined);
        });
      }
      return Promise.resolve();
    }
    // Pushes must follow any replies already produced by earlier commands.
    void this.flushReplies(client).catch(() => undefined);
    return this.queueWrite(client, encoded);
  }

  private flushReplies(client: ActiveClient): Promise<void> {
    if (client.replyFlush !== undefined) {
      clearImmediate(client.replyFlush);
      client.replyFlush = undefined;
    }
    const [first] = client.replyBuffers;
    if (first === undefined) {
      return client.writeQueue;
    }
    const bytes = client.replyBuffers.length === 1
      ? first
      : Buffer.concat(client.replyBuffers, client.replyBytes);
    client.replyBuffers.length = 0;
    client.replyBytes = 0;
    return this.queueWrite(client, bytes);
  }

  private queueWrite(client: ActiveClient, bytes: Buffer): Promise<void> {
    client.writeBytes += bytes.length;
    const operation = client.writeQueue.then(() => writeSocket(client.socket, bytes));
    client.writeQueue = operation.catch((cause: unknown) => {
      if (client.closed || client.stopping) {
        return;
      }
      const error = toError(cause);
      this.reportClientError(client, error);
      this.stopClient(client, error);
    }).finally(() => {
      client.writeBytes -= bytes.length;
    });
    return operation;
  }

  private reportError(error: Error, session?: RedisSessionContext): void {
    try {
      this.options.onError?.(error, session);
    } catch {
      return;
    }
  }

  private reportClientError(client: ActiveClient, error: Error): void {
    if (client.reportedErrors.has(error)) {
      return;
    }
    client.reportedErrors.add(error);
    this.reportError(error, sessionView(client.session));
  }
}

export function createRedisProtocolServer(options: RedisProtocolServerOptions): RedisProtocolServer {
  return new RedisProtocolServer(options);
}

function parseRequest(value: RespValue, protocolVersion: RespProtocolVersion): {
  readonly args: readonly Buffer[];
  readonly error?: Error;
} {
  let core = value;
  while (core.kind === 'attribute') {
    if (protocolVersion !== 3) {
      return { args: [], error: new RespProtocolError('RESP attributes require RESP3') };
    }
    core = core.value;
  }
  if (core.kind !== 'array') {
    return { args: [], error: new RespProtocolError('command request must be an array') };
  }
  if (protocolVersion !== 3 && core.streamed === true) {
    return { args: [], error: new RespProtocolError('streamed command arrays require RESP3') };
  }
  if (core.items.length === 0) {
    return { args: [], error: new RespProtocolError('command request cannot be empty') };
  }
  const args: Buffer[] = [];
  for (const item of core.items) {
    if (item.kind === 'bulk-string') {
      args.push(item.value);
    } else if (protocolVersion === 3 && item.kind === 'streamed-bulk-string') {
      let length = 0;
      for (const chunk of item.chunks) {
        length += chunk.length;
      }
      args.push(Buffer.concat(item.chunks, length));
    } else {
      return { args: [], error: new RespProtocolError('command arguments must be bulk strings') };
    }
  }
  return { args };
}

const commandResponseKinds = new Set([
  'simple-string', 'simple-error', 'integer', 'bulk-string', 'null-bulk-string',
  'array', 'null-array', 'null', 'boolean', 'double', 'big-number', 'bulk-error',
  'verbatim-string', 'map', 'set', 'streamed-bulk-string',
]);

function isCommandResponse(value: unknown): value is RespCommandResponse {
  let core = value;
  for (let depth = 0; depth <= 128; depth += 1) {
    if (typeof core !== 'object' || core === null || !('kind' in core)) return false;
    if (core.kind !== 'attribute') return typeof core.kind === 'string' && commandResponseKinds.has(core.kind);
    if (!('value' in core)) return false;
    core = core.value;
  }
  return false;
}

function parseHello(args: readonly Buffer[], currentVersion: RespProtocolVersion): ParsedHello | RespSimpleError {
  if (args.length === 0) {
    return { protocolVersion: currentVersion };
  }
  const versionText = asciiText(args[0]!);
  if (versionText === undefined || !/^-?[0-9]+$/.test(versionText)) {
    return simpleError('ERR Protocol version is not an integer or out of range');
  }
  if (versionText !== '2' && versionText !== '3') {
    return simpleError('NOPROTO unsupported protocol version');
  }
  let username: string | undefined;
  let password: Buffer | undefined;
  let clientName: string | undefined;
  let index = 1;
  while (index < args.length) {
    const token = asciiText(args[index]!)?.toUpperCase();
    if (token === 'AUTH' && username === undefined && password === undefined && index + 2 < args.length) {
      username = args[index + 1]!.toString('utf8');
      password = args[index + 2]!;
      index += 3;
      continue;
    }
    if (token === 'SETNAME' && clientName === undefined && index + 1 < args.length) {
      clientName = args[index + 1]!.toString('utf8');
      index += 2;
      continue;
    }
    return simpleError('ERR syntax error');
  }
  return {
    protocolVersion: Number(versionText) as RespProtocolVersion,
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
    ...(clientName === undefined ? {} : { clientName }),
  };
}

function parseDatabase(value: Buffer): number | undefined {
  const text = asciiText(value);
  if (text === undefined || !/^[0-9]+$/.test(text)) {
    return undefined;
  }
  const database = Number(text);
  return Number.isSafeInteger(database) && database <= 0x7fff_ffff ? database : undefined;
}

function commandName(value: Buffer): string | undefined {
  const text = asciiText(value);
  return text === undefined ? undefined : text.toUpperCase();
}

function asciiText(value: Buffer): string | undefined {
  if (value.some((byte) => byte > 0x7f)) {
    return undefined;
  }
  return value.toString('ascii');
}

function sessionView(session: MutableSession): RedisSessionContext {
  return Object.freeze({
    id: session.id,
    ...(session.remoteAddress === undefined ? {} : { remoteAddress: session.remoteAddress }),
    protocolVersion: session.protocolVersion,
    ...(session.username === undefined ? {} : { username: session.username }),
    ...(session.clientName === undefined ? {} : { clientName: session.clientName }),
    database: session.database,
    authenticated: session.authenticated,
  });
}

interface Resp2ConversionBudget {
  remainingBulkBytes: number;
}

function toResp3(value: RespCommandResponse, depth?: number): RespCommandResponse;
function toResp3(value: RespValue, depth?: number): RespValue;
function toResp3(value: RespValue, depth = 0): RespValue {
  if (depth > 128) {
    throw new RespProtocolError('Command response exceeds the maximum nesting depth');
  }
  switch (value.kind) {
    case 'null-bulk-string':
    case 'null-array':
      return { kind: 'null' };
    case 'array':
    case 'set':
      return { ...value, items: value.items.map((item) => toResp3(item, depth + 1)) };
    case 'map':
      return { ...value, entries: value.entries.map(([key, item]) => [toResp3(key, depth + 1), toResp3(item, depth + 1)] as const) };
    case 'attribute':
      return {
        ...value,
        entries: value.entries.map(([key, item]) => [toResp3(key, depth + 1), toResp3(item, depth + 1)] as const),
        value: toResp3(value.value, depth + 1),
      };
    case 'push':
      return { ...value, items: [value.items[0], ...value.items.slice(1).map((item) => toResp3(item, depth + 1))] };
    default:
      return value;
  }
}

function toResp2(
  value: RespValue,
  depth = 0,
  budget: Resp2ConversionBudget = { remainingBulkBytes: defaultMaxResponseBytes },
): RespValue {
  if (depth > 128) {
    throw new RespProtocolError('Command response exceeds the maximum nesting depth');
  }
  switch (value.kind) {
    case 'null':
      return nullBulkString();
    case 'boolean':
      return integer(value.value ? 1 : 0);
    case 'double':
      return bulkString(formatDouble(value.value));
    case 'big-number':
      if (!/^[+-]?[0-9]+$/.test(value.value)) {
        throw new RespProtocolError('RESP big numbers must be signed decimal integers');
      }
      return bulkString(value.value);
    case 'bulk-error':
      return simpleError(safeSimpleError(value.value));
    case 'verbatim-string':
      if (!/^[\x21-\x7e]{3}$/.test(value.format)) {
        throw new RespProtocolError('RESP verbatim string format must be three printable ASCII characters');
      }
      return bulkString(value.value);
    case 'map':
      return array(value.entries.flatMap(([key, entryValue]) => [
        toResp2(key, depth + 1, budget),
        toResp2(entryValue, depth + 1, budget),
      ]));
    case 'attribute':
      return toResp2(value.value, depth + 1, budget);
    case 'set':
      return array(value.items.map((item) => toResp2(item, depth + 1, budget)));
    case 'push':
      return array(value.items.map((item) => toResp2(item, depth + 1, budget)));
    case 'streamed-bulk-string': {
      let length = 0;
      for (const chunk of value.chunks) {
        if (chunk.length > budget.remainingBulkBytes - length) {
          throw new RespProtocolError('Command response exceeds the configured response limit');
        }
        length += chunk.length;
      }
      budget.remainingBulkBytes -= length;
      return bulkString(Buffer.concat(value.chunks, length));
    }
    case 'array':
      return array(value.items.map((item) => toResp2(item, depth + 1, budget)));
    case 'simple-error':
      return simpleError(safeSimpleError(value.value));
    case 'simple-string':
    case 'integer':
    case 'bulk-string':
    case 'null-bulk-string':
    case 'null-array':
      return value;
    default:
      return assertNever(value);
  }
}

function safeSimpleError(value: Buffer): Buffer {
  if (!value.includes(0x0d) && !value.includes(0x0a)) {
    return value;
  }
  const safe = Buffer.from(value);
  for (let index = 0; index < safe.length; index += 1) {
    if (safe[index] === 0x0d || safe[index] === 0x0a) {
      safe[index] = 0x20;
    }
  }
  return safe;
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

function commandErrorValue(cause: unknown): RespCommandResponse {
  if (cause instanceof RedisCommandError) {
    return simpleError(safeSimpleError(Buffer.from(cause.message, 'utf8')));
  }
  const message = cause instanceof Error ? cause.message : String(cause);
  return simpleError(safeSimpleError(Buffer.from(`ERR ${message}`, 'utf8')));
}

/**
 * Sends the end of the stream and discards further input. Destroying a socket
 * that holds unread input resets the connection, which can lose the last reply.
 */
function finishSocket(socket: Socket): void {
  socket.resume();
  socket.end();
  const timer = setTimeout(() => socket.destroy(), lingerMs);
  socket.once('close', () => clearTimeout(timer));
}

function writeSocket(socket: Socket, bytes: Buffer): Promise<void> {
  if (socket.destroyed) {
    return Promise.reject(new Error('Client socket is closed'));
  }
  return new Promise<void>((resolve, reject) => {
    let callbackComplete = false;
    let drainComplete = true;
    let settled = false;
    const cleanup = (): void => {
      socket.off('drain', onDrain);
      socket.off('close', onClose);
      socket.off('error', onError);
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
    const onClose = (): void => fail(new Error('Client socket closed before the write completed'));
    const onError = (error: Error): void => fail(error);
    socket.once('close', onClose);
    socket.once('error', onError);
    try {
      const writable = socket.write(bytes, (error?: Error | null) => {
        if (error !== undefined && error !== null) {
          fail(error);
          return;
        }
        callbackComplete = true;
        finish();
      });
      if (!writable) {
        drainComplete = false;
        socket.once('drain', onDrain);
      }
    } catch (cause) {
      fail(toError(cause));
    }
  });
}

function validateOptions(options: RedisProtocolServerOptions): void {
  if (typeof options.execute !== 'function') {
    throw new TypeError('execute must be a function');
  }
  for (const [name, callback] of [
    ['authenticate', options.authenticate],
    ['onConnect', options.onConnect],
    ['onClose', options.onClose],
    ['onError', options.onError],
  ] as const) {
    if (callback !== undefined && typeof callback !== 'function') {
      throw new TypeError(`${name} must be a function`);
    }
  }
  if (options.socketPath !== undefined && typeof options.socketPath !== 'string') {
    throw new TypeError('socketPath must be a string');
  }
  if (options.host !== undefined && typeof options.host !== 'string') {
    throw new TypeError('host must be a string');
  }
  if (options.serverName !== undefined && typeof options.serverName !== 'string') {
    throw new TypeError('serverName must be a string');
  }
  if (options.serverVersion !== undefined && typeof options.serverVersion !== 'string') {
    throw new TypeError('serverVersion must be a string');
  }
  if (options.tls !== undefined && (typeof options.tls !== 'object' || options.tls === null || Array.isArray(options.tls))) {
    throw new TypeError('tls must be a TLS server options object');
  }
  if (options.mode !== undefined && !['standalone', 'sentinel', 'cluster'].includes(options.mode)) {
    throw new TypeError('mode must be standalone, sentinel, or cluster');
  }
  if (options.role !== undefined && options.role !== 'master' && options.role !== 'replica') {
    throw new TypeError('role must be master or replica');
  }
  if (options.modules !== undefined && (!Array.isArray(options.modules) || options.modules.some((module) => typeof module !== 'string'))) {
    throw new TypeError('modules must be an array of strings');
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
  if (options.port !== undefined && (!Number.isInteger(options.port) || options.port < 0 || options.port > 65535)) {
    throw new RangeError('port must be between 0 and 65535');
  }
  if (options.protocolVersion !== undefined && options.protocolVersion !== 2 && options.protocolVersion !== 3) {
    throw new TypeError('protocolVersion must be 2 or 3');
  }
  validateLimit(options.maxConnections ?? defaultMaxConnections, 'maxConnections', 1);
  validateLimit(options.maxPendingCommands ?? defaultMaxPendingCommands, 'maxPendingCommands', 1);
  validateLimit(options.maxQueuedBytes ?? defaultMaxQueuedBytes, 'maxQueuedBytes', 1);
  validateLimit(options.maxResponseBytes ?? defaultMaxResponseBytes, 'maxResponseBytes', 6);
  new RespDecoder({ ...options.decoderOptions, protocolVersion: 3 });
}

function validateLimit(value: number, name: string, minimum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`${name} must be a safe integer of at least ${minimum}`);
  }
}

function toError(cause: unknown): Error {
  return cause instanceof Error ? cause : new Error(String(cause));
}

function assertNever(value: never): never {
  throw new RespProtocolError(`Unsupported RESP value kind: ${String((value as { kind?: unknown }).kind)}`);
}
