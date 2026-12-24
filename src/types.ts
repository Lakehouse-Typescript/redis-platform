import type { ConnectionOptions, TlsOptions } from 'node:tls';

export type RespProtocolVersion = 2 | 3;
export type RespProtocolPreference = RespProtocolVersion | 'auto';

/** Return after sending push acknowledgements for a command without a separate reply. */
export const noReply: unique symbol = Symbol('noReply');

export interface RespSimpleString {
  readonly kind: 'simple-string';
  readonly value: Buffer;
}

export interface RespSimpleError {
  readonly kind: 'simple-error';
  readonly value: Buffer;
}

export interface RespInteger {
  readonly kind: 'integer';
  readonly value: bigint;
}

export interface RespBulkString {
  readonly kind: 'bulk-string';
  readonly value: Buffer;
}

export interface RespNullBulkString {
  readonly kind: 'null-bulk-string';
}

export interface RespArray<TValue = RespValue> {
  readonly kind: 'array';
  readonly items: readonly TValue[];
  readonly streamed?: true;
}

export interface RespNullArray {
  readonly kind: 'null-array';
}

export interface RespNull {
  readonly kind: 'null';
}

export interface RespBoolean {
  readonly kind: 'boolean';
  readonly value: boolean;
}

export interface RespDouble {
  readonly kind: 'double';
  readonly value: number;
}

export interface RespBigNumber {
  readonly kind: 'big-number';
  readonly value: string;
}

export interface RespBulkError {
  readonly kind: 'bulk-error';
  readonly value: Buffer;
}

export interface RespVerbatimString {
  readonly kind: 'verbatim-string';
  readonly format: string;
  readonly value: Buffer;
}

export type RespMapEntry<TKey = RespValue, TValue = RespValue> = readonly [TKey, TValue];

export interface RespMap<TKey = RespValue, TValue = RespValue> {
  readonly kind: 'map';
  readonly entries: readonly RespMapEntry<TKey, TValue>[];
  readonly streamed?: true;
}

export interface RespAttribute<TValue = RespValue, TKey = RespValue, TEntryValue = RespValue> {
  readonly kind: 'attribute';
  readonly entries: readonly RespMapEntry<TKey, TEntryValue>[];
  readonly value: TValue;
}

export interface RespSet<TValue = RespValue> {
  readonly kind: 'set';
  readonly items: readonly TValue[];
  readonly streamed?: true;
}

export interface RespPush {
  readonly kind: 'push';
  readonly items: readonly [RespSimpleString | RespBulkString, ...RespCommandResponse[]];
}

export interface RespStreamedBulkString {
  readonly kind: 'streamed-bulk-string';
  readonly chunks: readonly Buffer[];
}

export type RespCommandResponse =
  | RespSimpleString
  | RespSimpleError
  | RespInteger
  | RespBulkString
  | RespNullBulkString
  | RespArray<RespCommandResponse>
  | RespNullArray
  | RespNull
  | RespBoolean
  | RespDouble
  | RespBigNumber
  | RespBulkError
  | RespVerbatimString
  | RespMap<RespCommandResponse, RespCommandResponse>
  | RespAttribute<RespCommandResponse, RespCommandResponse, RespCommandResponse>
  | RespSet<RespCommandResponse>
  | RespStreamedBulkString;

export type RespValue =
  | RespCommandResponse
  | RespPush
  | RespArray<RespValue>
  | RespMap<RespValue, RespValue>
  | RespAttribute<RespValue, RespValue, RespValue>
  | RespSet<RespValue>;

export interface RespDecoderOptions {
  readonly protocolVersion?: RespProtocolVersion;
  /** Ignore empty lines between top-level values, as Redis does for pipelined commands. */
  readonly allowEmptyLines?: boolean;
  readonly maxBulkStringBytes?: number;
  readonly maxLineBytes?: number;
  readonly maxAggregateElements?: number;
  readonly maxTotalAggregateElements?: number;
  readonly maxStreamedChunks?: number;
  readonly maxDepth?: number;
  readonly maxFrameBytes?: number;
  readonly maxBufferedBytes?: number;
}

export interface RespEncoderOptions {
  readonly protocolVersion?: RespProtocolVersion;
  readonly maxDepth?: number;
  readonly maxAggregateElements?: number;
  readonly maxOutputBytes?: number;
}

export type RespCommandArgument = string | Uint8Array | number | bigint;

export interface RedisCommandOptions {
  readonly signal?: AbortSignal;
  readonly timeoutMs?: number;
}

export interface RedisProtocolClientOptions {
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly username?: string;
  readonly password?: string | Uint8Array;
  readonly clientName?: string;
  readonly database?: number;
  readonly protocolVersion?: RespProtocolPreference;
  readonly tls?: boolean | ConnectionOptions;
  readonly connectionTimeoutMs?: number;
  readonly commandTimeoutMs?: number;
  /** Limit on how long `close()` waits for outstanding replies and the peer; `0` waits indefinitely. */
  readonly closeTimeoutMs?: number;
  readonly maxPendingCommands?: number;
  readonly maxQueuedBytes?: number;
  readonly maxCommandBytes?: number;
  readonly maxPipelineBytes?: number;
  readonly decoderOptions?: RespDecoderOptions;
  readonly onPush?: (value: RespValue) => void;
  readonly onError?: (error: Error) => void;
}

export interface RedisSessionContext {
  readonly id: number;
  readonly remoteAddress?: string;
  readonly protocolVersion: RespProtocolVersion;
  readonly username?: string;
  readonly clientName?: string;
  readonly database: number;
  readonly authenticated: boolean;
}

export interface RedisAuthenticationRequest {
  readonly username: string;
  readonly password: Buffer;
  readonly session: RedisSessionContext;
}

export interface RedisCommandRequest {
  readonly name: string;
  readonly args: readonly Buffer[];
  readonly session: RedisSessionContext;
  readonly signal: AbortSignal;
  readonly sendPush: (value: RespPush) => Promise<void>;
}

export interface RedisProtocolServerOptions {
  readonly host?: string;
  readonly port?: number;
  readonly socketPath?: string;
  readonly protocolVersion?: RespProtocolVersion;
  readonly serverName?: string;
  readonly serverVersion?: string;
  readonly mode?: 'standalone' | 'sentinel' | 'cluster';
  readonly role?: 'master' | 'replica';
  readonly modules?: readonly string[];
  readonly tls?: TlsOptions;
  readonly maxConnections?: number;
  readonly maxPendingCommands?: number;
  /** Stop reading from a client while its waiting commands were decoded from at least this many bytes. */
  readonly maxQueuedBytes?: number;
  readonly decoderOptions?: RespDecoderOptions;
  readonly maxResponseBytes?: number;
  readonly authenticate?: (request: RedisAuthenticationRequest) => boolean | Promise<boolean>;
  readonly execute: (request: RedisCommandRequest) =>
    | RespCommandResponse
    | typeof noReply
    | Promise<RespCommandResponse | typeof noReply>;
  readonly onConnect?: (session: RedisSessionContext) => void | Promise<void>;
  readonly onClose?: (session: RedisSessionContext) => void | Promise<void>;
  readonly onError?: (error: Error, session?: RedisSessionContext) => void;
}
