import { createServer, type AddressInfo, type Server, type Socket } from 'node:net';
import { createServer as createTlsServer } from 'node:tls';
import pkg from '../package.json' with { type: 'json' };
import { RedisCommandError, RespProtocolError, RespUnexpectedEofError } from './errors.js';
import { hasLineBreak, isAscii } from './bytes.js';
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

interface ActiveClient {
  readonly socket: Socket;
  session: MutableSession;
  /** The last view given to a callback, reused while the session is unchanged. */
  sessionView: RedisSessionContext | undefined;
  readonly decoder: RespDecoder;
  readonly requests: (RespValue | undefined)[];
  requestIndex: number;
  /** Input bytes decoded since the request queue was last empty. */
  queuedBytes: number;
  pendingInput: Buffer | undefined;
  /** Whether the socket is delivering input. */
  reading: boolean;
  inputError: RespProtocolError | undefined;
  readonly reportedErrors: WeakSet<Error>;
  readonly replyBuffers: Buffer[];
  replyBytes: number;
  replyFlush: NodeJS.Immediate | undefined;
  writeBytes: number;
  writeQueue: Promise<void>;
  /** Rejects the write in progress when the socket fails before calling back. */
  abandonWrite: ((error: Error) => void) | undefined;
  ready: Promise<void>;
  processing: boolean;
  closed: boolean;
  stopping: boolean;
  closingAfterReply: boolean;
  inputEnded: boolean;
  decoderFinished: boolean;
  currentAbort: CommandAbort | undefined;
}

interface HelloReply {
  readonly kind: 'hello';
  readonly session: MutableSession;
}

type CommandReply = RespCommandResponse | HelloReply | typeof noReply;

interface StartedCommand {
  readonly reply: CommandReply | Promise<CommandReply>;
  /** The reply comes from the application and has not been checked yet. */
  readonly unchecked?: true;
  readonly closeAfterWrite?: true;
}

interface ParsedRequest {
  readonly command: Buffer;
  readonly args: readonly Buffer[];
}

/** Creates the abort signal on first use, because most commands never read it. */
class CommandAbort {
  private controller: AbortController | undefined;
  private reason: Error | undefined;

  get signal(): AbortSignal {
    if (this.controller === undefined) {
      this.controller = new AbortController();
      if (this.reason !== undefined) this.controller.abort(this.reason);
    }
    return this.controller.signal;
  }

  abort(reason: Error): void {
    this.reason ??= reason;
    this.controller?.abort(reason);
  }
}

function queuedRequests(client: ActiveClient): number {
  return client.requests.length - client.requestIndex;
}

function clearRequests(client: ActiveClient): void {
  client.requests.length = 0;
  client.requestIndex = 0;
  client.queuedBytes = 0;
}

function setReading(client: ActiveClient, reading: boolean): void {
  if (client.reading === reading) return;
  client.reading = reading;
  if (reading) client.socket.resume();
  else client.socket.pause();
}

function clearReplies(client: ActiveClient): void {
  if (client.replyFlush !== undefined) {
    clearImmediate(client.replyFlush);
    client.replyFlush = undefined;
  }
  client.replyBuffers.length = 0;
  client.replyBytes = 0;
}

function takeRequest(client: ActiveClient): RespValue | undefined {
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

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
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
      sessionView: undefined,
      decoder: new RespDecoder({ ...this.options.decoderOptions, protocolVersion: 3, allowEmptyLines: true }),
      requests: [],
      requestIndex: 0,
      queuedBytes: 0,
      pendingInput: undefined,
      reading: true,
      inputError: undefined,
      reportedErrors: new WeakSet(),
      replyBuffers: [],
      replyBytes: 0,
      replyFlush: undefined,
      writeBytes: 0,
      writeQueue: Promise.resolve(),
      abandonWrite: undefined,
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
      client.abandonWrite?.(error);
    });
    socket.once('end', () => this.endInput(client));
    socket.once('close', () => {
      this.closeClient(client);
      client.abandonWrite?.(new Error('Client socket closed before the write completed'));
    });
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
      setReading(client, false);
      this.reportClientError(client, cause);
    }
  }

  private decodeInput(client: ActiveClient): void {
    while (client.pendingInput !== undefined) {
      const capacity = this.inputCapacity(client);
      if (capacity <= 0) {
        setReading(client, false);
        return;
      }

      // A top-level RESP value consumes at least one new byte. Limiting the
      // input slice to the available slots keeps the decoded queue bounded.
      const size = Math.min(capacity, client.pendingInput.length);
      const input = client.pendingInput.subarray(0, size);
      client.pendingInput = size === client.pendingInput.length ? undefined : client.pendingInput.subarray(size);
      client.queuedBytes += size;
      // Values that precede a protocol error stay in the queue when this throws.
      client.decoder.push(input, client.requests as RespValue[]);
    }

    if (client.inputEnded && !client.decoderFinished) {
      client.decoder.finish();
      client.decoderFinished = true;
    }
    if (!client.inputEnded) {
      setReading(client, this.inputCapacity(client) > 0);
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
        const abort = new CommandAbort();
        client.currentAbort = abort;
        let reply: CommandReply;
        let closeAfterWrite = false;
        try {
          const started = this.startRequest(client, request, abort);
          closeAfterWrite = started.closeAfterWrite === true;
          if (isThenable(started.reply)) {
            // Earlier replies must not wait for this command.
            this.scheduleReplyFlush(client);
            reply = await started.reply;
          } else {
            // Let microtasks queued by a synchronous handler run before the next command.
            if (started.unchecked === true) await undefined;
            reply = started.reply;
          }
          if (started.unchecked === true) assertCommandResponse(reply);
        } catch (cause) {
          const error = toError(cause);
          if (!client.closed && !client.stopping && !(cause instanceof RedisCommandError)) {
            this.reportClientError(client, error);
          }
          reply = commandErrorValue(cause);
        }
        if (client.closed || client.stopping) {
          return;
        }
        if (reply !== noReply) {
          const flushed = this.writeReply(client, reply);
          if (flushed !== undefined) await flushed;
        }
        client.currentAbort = undefined;
        if (closeAfterWrite) {
          client.closingAfterReply = true;
          clearRequests(client);
          client.pendingInput = undefined;
          await this.flushReplies(client);
          finishSocket(client.socket);
          return;
        }
        if (client.pendingInput !== undefined || !client.reading) {
          this.pumpInput(client);
        }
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
      await this.writeReply(client, simpleError(safeSimpleError(message)));
      await this.flushReplies(client);
    }
    finishSocket(client.socket);
  }

  private startRequest(client: ActiveClient, request: RespValue, abort: CommandAbort): StartedCommand {
    const parsed = parseRequest(request, client.session.protocolVersion);
    if (parsed instanceof RespProtocolError) {
      return { reply: simpleError(`ERR Protocol error: ${parsed.message}`) };
    }
    const { args } = parsed;
    const name = commandName(parsed.command);
    if (name === undefined) {
      return { reply: simpleError('ERR Protocol error: command name must be ASCII') };
    }

    if (name === 'HELLO') {
      return { reply: this.handleHello(client, args) };
    }
    if (name === 'QUIT') {
      return args.length === 0
        ? { reply: simpleString('OK'), closeAfterWrite: true }
        : { reply: simpleError('ERR wrong number of arguments for QUIT command') };
    }
    if (name === 'AUTH' && this.options.authenticate !== undefined) {
      return { reply: this.handleAuth(client, args) };
    }
    if (!client.session.authenticated) {
      return { reply: simpleError('NOAUTH Authentication required.') };
    }
    if (name === 'PING') {
      if (args.length === 0) {
        return { reply: simpleString('PONG') };
      }
      if (args.length === 1) {
        return { reply: bulkString(args[0]!) };
      }
      return { reply: simpleError('ERR wrong number of arguments for PING command') };
    }
    if (name === 'ECHO') {
      return args.length === 1
        ? { reply: bulkString(args[0]!) }
        : { reply: simpleError('ERR wrong number of arguments for ECHO command') };
    }
    if (name === 'SELECT') {
      if (args.length !== 1) {
        return { reply: simpleError('ERR wrong number of arguments for SELECT command') };
      }
      const database = parseCommandInteger(args[0]!);
      if (database === undefined || database < -0x8000_0000n || database > 0x7fff_ffffn) {
        return { reply: simpleError('ERR value is not an integer or out of range') };
      }
      if (this.options.mode === 'cluster' && database !== 0n) {
        return { reply: simpleError('ERR SELECT is not allowed in cluster mode') };
      }
      if (database < 0n) {
        return { reply: simpleError('ERR DB index is out of range') };
      }
      client.session.database = Number(database);
      return { reply: simpleString('OK') };
    }
    if (name === 'CLIENT') {
      const result = this.handleClientCommand(client, args);
      if (result !== undefined) {
        return { reply: result };
      }
    }

    const execution: RedisCommandRequest = {
      name,
      args,
      session: currentSession(client),
      get signal() { return abort.signal; },
      sendPush: (value) => this.writePush(client, value),
    };
    return { reply: this.options.execute(execution), unchecked: true };
  }

  private async handleHello(client: ActiveClient, args: readonly Buffer[]): Promise<HelloReply | RespSimpleError> {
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
    const session = { ...client.session, protocolVersion: hello.protocolVersion, authenticated: true };
    if (hello.username !== undefined) {
      session.username = hello.username;
    }
    if (hello.clientName !== undefined) {
      setClientName(session, hello.clientName);
    }
    return { kind: 'hello', session };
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
    try {
      return await authenticate(request);
    } catch (cause) {
      if (cause instanceof RedisCommandError) throw cause;
      // The peer is not trusted yet, so keep the details for onError.
      this.reportClientError(client, toError(cause));
      throw new RedisCommandError('ERR authentication failed because of an internal error');
    }
  }

  private helloReply(session: MutableSession): RespCommandResponse {
    const entries: RespMapEntry<RespCommandResponse, RespCommandResponse>[] = [
      [bulkString('server'), bulkString(this.options.serverName ?? 'redis')],
      [bulkString('version'), bulkString(this.options.serverVersion ?? pkg.version)],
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
    if (subcommand === undefined) return simpleError('ERR wrong number of arguments for CLIENT command');
    const name = asciiText(subcommand)?.toUpperCase();
    if (name === 'SETNAME') {
      if (rest.length !== 1) {
        return simpleError('ERR wrong number of arguments for CLIENT SETNAME command');
      }
      const clientName = parseClientName(rest[0]!);
      if (typeof clientName !== 'string') return clientName;
      setClientName(client.session, clientName);
      return simpleString('OK');
    }
    if ((name === 'GETNAME' || name === 'ID') && rest.length !== 0) {
      return simpleError(`ERR wrong number of arguments for CLIENT ${name} command`);
    }
    if (name === 'GETNAME') {
      return client.session.clientName === undefined
        ? nullBulkString()
        : bulkString(client.session.clientName);
    }
    if (name === 'ID') {
      return integer(client.session.id);
    }
    return undefined;
  }

  private encodeValue(session: MutableSession, value: RespValue): Buffer {
    const response = session.protocolVersion === 2
      ? toResp2(value, 0, { remainingBulkBytes: this.maxResponseBytes })
      : toResp3(value);
    return encodeRespValue(response, {
      protocolVersion: session.protocolVersion,
      maxOutputBytes: this.maxResponseBytes,
    });
  }

  /** Buffers a command reply. Returns a promise when the caller must wait for the socket. */
  private writeReply(client: ActiveClient, value: RespValue | HelloReply): Promise<void> | undefined {
    if (client.closed || client.stopping || client.socket.destroyed) {
      return Promise.reject(new Error('Client socket is closed'));
    }
    let encoded: Buffer;
    try {
      if (value.kind === 'hello') {
        // A failed handshake must leave both peers on the previous protocol.
        encoded = this.encodeValue(value.session, this.helloReply(value.session));
        client.session = value.session;
      } else {
        encoded = this.encodeValue(client.session, value);
      }
    } catch (cause) {
      this.reportClientError(client, toError(cause));
      const detail = 'ERR invalid command response';
      const message = detail.length + 3 <= this.maxResponseBytes ? detail : 'ERR';
      encoded = this.encodeValue(client.session, simpleError(message));
    }
    client.replyBuffers.push(encoded);
    client.replyBytes += encoded.length;
    return client.replyBuffers.length >= maxBufferedReplies ||
      client.replyBytes + client.writeBytes >= maxBufferedReplyBytes
      ? this.flushReplies(client)
      : undefined;
  }

  private writePush(client: ActiveClient, value: RespPush): Promise<void> {
    if (client.closed || client.stopping || client.socket.destroyed) {
      return Promise.reject(new Error('Client socket is closed'));
    }
    let encoded: Buffer;
    try {
      encoded = this.encodeValue(client.session, value);
    } catch (cause) {
      const error = toError(cause);
      this.reportClientError(client, error);
      return Promise.reject(error);
    }
    // Pushes must follow any replies already produced by earlier commands.
    void this.flushReplies(client).catch(() => undefined);
    return this.queueWrite(client, encoded);
  }

  private scheduleReplyFlush(client: ActiveClient): void {
    if (client.replyFlush !== undefined || client.replyBuffers.length === 0) return;
    client.replyFlush = setImmediate(() => {
      client.replyFlush = undefined;
      void this.flushReplies(client).catch(() => undefined);
    });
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
    const operation = client.writeBytes === 0
      ? writeSocket(client, bytes)
      : client.writeQueue.then(() => writeSocket(client, bytes));
    client.writeBytes += bytes.length;
    client.writeQueue = operation.then(() => {
      client.writeBytes -= bytes.length;
    }, (cause: unknown) => {
      client.writeBytes -= bytes.length;
      if (client.closed || client.stopping) {
        return;
      }
      const error = toError(cause);
      this.reportClientError(client, error);
      this.stopClient(client, error);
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

function parseRequest(value: RespValue, protocolVersion: RespProtocolVersion): ParsedRequest | RespProtocolError {
  let core = value;
  while (core.kind === 'attribute') {
    if (protocolVersion !== 3) {
      return new RespProtocolError('RESP attributes require RESP3');
    }
    core = core.value;
  }
  if (core.kind !== 'array') {
    return new RespProtocolError('command request must be an array');
  }
  if (protocolVersion !== 3 && core.streamed === true) {
    return new RespProtocolError('streamed command arrays require RESP3');
  }
  let command: Buffer | undefined;
  const args: Buffer[] = [];
  for (const item of core.items) {
    let bytes: Buffer;
    if (item.kind === 'bulk-string') {
      bytes = item.value;
    } else if (protocolVersion === 3 && item.kind === 'streamed-bulk-string') {
      bytes = Buffer.concat(item.chunks);
    } else {
      return new RespProtocolError('command arguments must be bulk strings');
    }
    if (command === undefined) command = bytes;
    else args.push(bytes);
  }
  return command === undefined
    ? new RespProtocolError('command request cannot be empty')
    : { command, args };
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

function isThenable(value: CommandReply | Promise<CommandReply>): value is Promise<CommandReply> {
  // Applications can return any thenable, or nothing at all, from JavaScript.
  return typeof (value as Partial<Promise<CommandReply>> | null | undefined)?.then === 'function';
}

function assertCommandResponse(response: unknown): void {
  if (response === noReply || isCommandResponse(response)) {
    return;
  }
  let core = response as RespValue;
  for (let depth = 0; depth < 128 && core?.kind === 'attribute'; depth += 1) core = core.value;
  throw new TypeError(core?.kind === 'push'
    ? 'RESP3 pushes must be sent with sendPush'
    : 'Redis command handler must return a RESP response');
}

function parseHello(args: readonly Buffer[], currentVersion: RespProtocolVersion): ParsedHello | RespSimpleError {
  if (args.length === 0) {
    return { protocolVersion: currentVersion };
  }
  const version = parseCommandInteger(args[0]!);
  if (version === undefined) {
    return simpleError('ERR Protocol version is not an integer or out of range');
  }
  if (version !== 2n && version !== 3n) {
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
    if (token === 'SETNAME' && index + 1 < args.length) {
      const parsed = parseClientName(args[index + 1]!);
      if (typeof parsed !== 'string') return parsed;
      clientName = parsed;
      index += 2;
      continue;
    }
    return simpleError('ERR syntax error');
  }
  return {
    protocolVersion: version === 2n ? 2 : 3,
    ...(username === undefined ? {} : { username }),
    ...(password === undefined ? {} : { password }),
    ...(clientName === undefined ? {} : { clientName }),
  };
}

/** Redis command arguments use canonical decimal text, stricter than RESP integers. */
function parseCommandInteger(value: Buffer): bigint | undefined {
  if (value.length > 20) return undefined;
  const text = value.toString('latin1');
  if (!/^(?:0|-?[1-9][0-9]*)$/.test(text)) return undefined;
  const number = BigInt(text);
  return BigInt.asIntN(64, number) === number ? number : undefined;
}

function parseClientName(value: Buffer): string | RespSimpleError {
  for (const byte of value) {
    if (byte < 0x21 || byte > 0x7e) {
      return simpleError('ERR Client names cannot contain spaces, newlines or special characters.');
    }
  }
  return value.toString('latin1');
}

function setClientName(session: MutableSession, name: string): void {
  if (name.length === 0) delete session.clientName;
  else session.clientName = name;
}

function commandName(value: Buffer): string | undefined {
  const text = asciiText(value);
  return text === undefined ? undefined : text.toUpperCase();
}

function asciiText(value: Buffer): string | undefined {
  return isAscii(value) ? value.toString('latin1') : undefined;
}

/** Returns a frozen view of the session, and reuses the last one while it is still accurate. */
function currentSession(client: ActiveClient): RedisSessionContext {
  const { session, sessionView: view } = client;
  if (view !== undefined
    && view.protocolVersion === session.protocolVersion
    && view.database === session.database
    && view.authenticated === session.authenticated
    && view.username === session.username
    && view.clientName === session.clientName) {
    return view;
  }
  client.sessionView = sessionView(session);
  return client.sessionView;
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
    case 'set': {
      const items = convertItems(value.items, (item) => toResp3(item, depth + 1));
      return items === value.items ? value : { ...value, items };
    }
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

/** Converts items, and returns the same array when none of them changed. */
function convertItems(items: readonly RespValue[], convert: (item: RespValue) => RespValue): readonly RespValue[] {
  let converted: RespValue[] | undefined;
  for (let index = 0; index < items.length; index += 1) {
    const item = items[index]!;
    const result = convert(item);
    if (converted !== undefined) {
      converted.push(result);
    } else if (result !== item) {
      converted = items.slice(0, index);
      converted.push(result);
    }
  }
  return converted ?? items;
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
    case 'array': {
      const items = convertItems(value.items, (item) => toResp2(item, depth + 1, budget));
      return items === value.items && value.streamed !== true ? value : array(items);
    }
    case 'simple-error':
      return hasLineBreak(value.value) ? simpleError(safeSimpleError(value.value)) : value;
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
  if (!hasLineBreak(value)) {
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

function writeSocket(client: ActiveClient, bytes: Buffer): Promise<void> {
  if (client.socket.destroyed) {
    return Promise.reject(new Error('Client socket is closed'));
  }
  return new Promise<void>((resolve, reject) => {
    client.abandonWrite = reject;
    // One write is in progress at a time, so its callback also means that the socket has drained.
    client.socket.write(bytes, (error?: Error | null) => {
      client.abandonWrite = undefined;
      if (error === undefined || error === null) resolve();
      else reject(error);
    });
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
