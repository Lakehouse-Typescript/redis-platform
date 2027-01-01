# Redis Platform — RESP and connection guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[Encode and decode commands](#encode-and-decode-commands) · [Client](#client) · [Callback server](#callback-server) · [Connection options and capacity](#connection-options-and-capacity) · [Handle fragmented replies](#handle-fragmented-replies) · [Build RESP values](#build-resp-values) · [Resource cleanup](#resource-cleanup) · [Check error types](#check-error-types) · [Development](#development)

## Encode and decode commands

`encodeRespValue()` and `RespDecoder` handle RESP2 and RESP3 simple values, errors, integers, bulk strings, arrays, nulls, maps, attributes, sets, pushes, verbatim strings, doubles, big numbers, and streamed encodings. Decoder and encoder options set frame, buffer, aggregate, depth, and output limits.

`encodePipeline([['SET', 'id', 9007199254740993n], ['GET', 'id']])` writes multiple
commands into one buffer. `maxOutputBytes` covers the entire pipeline and
`maxAggregateElements` applies to each command. `command()`, `encodeCommand()`
and `encodePipeline()` accept text, byte arrays, finite numbers and bigints.

`decoder.push(chunk, output)` appends decoded values to an array you provide. Values that precede a protocol error remain in that array when `push()` throws.

The `values` helpers construct typed responses such as `bulkString()`, `integer()`, `map()`, `set()`, and `push()`. Integer values use `bigint`, and string payloads use `Buffer` to preserve their bytes.

## Client

Use a disposable Redis server on `127.0.0.1:6379`. This example writes
`hello` to the `greeting` key, reads it back, and sends a ping.

`RedisProtocolClient` connects over TCP, a Unix socket, or TLS. It negotiates RESP3 by default and falls back to RESP2 when the server supports RESP2 only. Commands and pipeline replies use the `RespValue` union, which preserves binary values and RESP data types.

```ts
import { RedisProtocolClient } from 'redis-platform';

const client = await RedisProtocolClient.connect({
  host: '127.0.0.1',
  port: 6379,
  clientName: 'sample-app',
});

try {
  const reply = await client.sendCommand(['SET', 'greeting', Buffer.from('hello')]);
  console.log(reply);

  const replies = await client.pipeline([
    ['GET', 'greeting'],
    ['PING'],
  ]);
  console.log(replies);
} finally {
  await client.close();
}
```

Use `protocolVersion: 2` or `protocolVersion: 3` to select the initial protocol.
You can switch later with `await client.sendCommand(['HELLO', 3])` or
`await client.sendCommand(['HELLO', 2])`. A successful switch takes effect
in reply order, even within a pipeline. If Redis rejects `HELLO`,
`client.protocolVersion` stays unchanged. Pub/Sub messages still go to
`onPush` while the client waits for the reply.

`client.serverInfo` holds the most recent successful `HELLO` reply, including
protocol switches inside a pipeline. A successful `RESET` clears this value
and returns the connection to RESP2.

Pass `username` and `password` for ACL authentication, `database` for initial database selection, and `tls: true` or Node.js TLS connection options for a secure connection. TLS connections send `host` as the server name (SNI) unless it is an IP address or the TLS options set `servername`. `connectionTimeoutMs` defaults to 10 seconds. Set it to `0` to wait indefinitely. `onPush` and `client.onPush()` receive RESP3 push values and RESP2 Pub/Sub messages.

Each command accepts `signal` and `timeoutMs` options. `commandTimeoutMs` defaults to `0`, and timeout values range from `0` through `2,147,483,647` milliseconds. A command timeout or abort ends the connection so later replies remain aligned with their commands.

`pipeline()` returns replies in command order. An individual Redis error is returned as a `RedisServerError` in its position. Connection, timeout, and abort failures reject the pipeline.

If Redis sends a malformed frame, the client delivers all complete replies
and pushes before that frame, even when they arrive in the same TCP read.
The client then disconnects and rejects outstanding commands with
`RespProtocolError`. A pipeline requires every reply to resolve successfully.

`close()` stops accepting commands, waits for outstanding replies, and then closes the connection. After `closeTimeoutMs` (5 seconds by default, `0` to wait indefinitely) it ends the connection and rejects the commands that are still waiting, such as a blocking `BLPOP`. `destroy()` ends the connection immediately.

### Read keys and hash fields as bytes

Use `mGetBuffers(keys)` for string keys and `hmGetBuffers(key, fields)` for
fields in one hash. Each call sends a single command for a nonempty list.
An empty list returns `[]` locally. Both methods accept command options such
as `timeoutMs` and `signal` as their final argument.

```ts
const sku = 9007199254740993n;
await client.sendCommand(['HSET', 'stock', sku, Buffer.of(0, 255), 'note', '']);
const values = await client.hmGetBuffers('stock', [sku, 'missing', 'note', sku]);
// [<Buffer 00 ff>, null, <Buffer >, <Buffer 00 ff>]
```

RESP2 and RESP3 preserve request order and duplicate positions. A missing
value is `null` and a stored empty value is a zero-length `Buffer`.
Use `sendCommand()` for the complete RESP reply including attributes.

### Recover a mutation after a timeout

A timeout tells you when the client stopped waiting. The server may already
have applied a command, and a callback can finish after the connection closes.
Treat each outstanding mutation in a rejected pipeline as having an unknown
outcome. Reconnect and check the stored result before repeating a mutation
such as `INCR`.

For a callback server, give each logical mutation a stable operation ID.
Scope it to the caller and command, and store the request parameters and
reply atomically with the mutation. A retry with matching parameters returns
the saved reply. A different payload under the same ID returns a conflict.
Keep receipts for the full retry window and pass the same ID to external
services that support idempotency keys.

The [lost-reply example](test/uncertain-outcome.test.js) aborts a client after
a credit is applied, reconnects, and verifies the original balance. It uses
an in-memory receipt map for a single process. Use durable transactional
storage for recovery across restarts.

## Callback server

`createRedisProtocolServer()` provides TCP, Unix socket, and TLS listeners. Applications provide command behavior through `execute`; the server supplies each command's name, binary arguments, session context, abort signal, and a `sendPush()` function. The connection layer handles HELLO negotiation, optional authentication, PING, ECHO, SELECT, CLIENT connection names and IDs, and QUIT. Set `tls` to Node.js TLS server options such as `{ key, cert, requestCert, rejectUnauthorized }` to configure secure listeners.

```ts
import {
  bulkString,
  createRedisProtocolServer,
  nullBulkString,
  simpleError,
  simpleString,
} from 'redis-platform';

const values = new Map<string, Buffer>();
const server = createRedisProtocolServer({
  host: '127.0.0.1',
  port: 6379,
  execute: ({ name, args }) => {
    if (name === 'SET' && args.length === 2) {
      values.set(args[0]!.toString('utf8'), args[1]!);
      return simpleString('OK');
    }
    if (name === 'GET' && args.length === 1) {
      const value = values.get(args[0]!.toString('utf8'));
      return value === undefined ? nullBulkString() : bulkString(value);
    }
    return simpleError('ERR unsupported command');
  },
});

await server.listen();
```

The `authenticate` callback receives the username, password bytes, and session context. `onConnect`, `onClose`, and `onError` provide lifecycle hooks; `server.close()` waits for asynchronous `onClose` hooks to finish. The server handles one command at a time per connection and preserves response order while pipelined commands are processed. Malformed input receives a protocol error reply after the commands before it complete, and the server then closes that connection.

Throw `RedisCommandError` from `execute` or `authenticate` to send its message as the error reply. Any other error is passed to `onError`: `execute` errors are also sent to the client as `ERR <message>`, while `authenticate` errors are replaced with a generic reply.

Use visible ASCII characters from `!` through `~` for a connection name.
Pass an empty string to [`CLIENT SETNAME`](https://redis.io/docs/latest/commands/client-setname/)
or `HELLO 3 SETNAME` to clear it. `CLIENT GETNAME` then returns a null reply.
For [`SELECT`](https://redis.io/docs/latest/commands/select/), use a decimal
database index such as `0` or `12`. Cluster mode uses database zero.
Each callback sees the state established by preceding successful commands.

For commands such as `SUBSCRIBE` that acknowledge through push messages, send each acknowledgement with `sendPush()` and return `noReply` from `execute`. The connection remains available for subsequent commands. Applications manage subscription state and remove it in `onClose`.

## Connection options and capacity

Client and server options expose connection timeouts, command queue sizes, frame and buffer limits, command and pipeline output limits, and response output limits. The default command and response byte limits include 1 MiB of framing overhead for Redis's standard 512 MiB bulk string limit. On the client, `maxQueuedBytes` bounds encoded command data waiting to be written. On the server, it pauses reading from a connection while its waiting commands hold that much input (64 MiB by default). Applications can tune these limits for their workloads.

The RESP wire types and handshake follow the [Redis serialization protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/).

## Handle fragmented replies

`new RespDecoder({ maxBulkStringBytes: 4 })` accepts a four-byte bulk string
even when each byte arrives separately. A streamed string uses one budget
across all chunks. A declared fifth byte raises `RespProtocolError` as soon
as its length is known. `maxStreamedChunks` counts nonempty chunks. The decoder
rejects an extra chunk as soon as it reads the length header. The zero-length
terminator is always allowed at the chunk limit.

Close the connection after a protocol error and use a fresh decoder for the
next connection. Both `push` and `finish` reject after a protocol failure.

## Build RESP values

Use `import * as values from 'redis-platform/values'` or
`import { values } from 'redis-platform'`. For example,
`values.array([values.bulkString('count'), values.integer(2)])` constructs
a typed response while keeping names such as `values.map` scoped to RESP.

## Resource cleanup

Use `await using` with `RedisProtocolClient` and `RedisProtocolServer` to call `close()`
on scope exit.

Declare the server before its clients so clients finish their work before the listener
closes.

## Check error types

Import `isRedisServerError` from `redis-platform` or `redis-platform/errors`.
`isRedisServerError(error, 'WRONGTYPE')` narrows `error.code` to
`'WRONGTYPE'`. Pass several values to match any of them, or just `error` to
match the class.

## Development

Build and check the package from a local checkout.

```sh
npm install
npm run build
npm run typecheck
npm test
```

### Check reply alignment

Place an error inside a large pipeline. The fixture verifies that later
replies still reach the correct requests in order.

```sh
npm run build
node --test test/large-pipeline.test.js
```
