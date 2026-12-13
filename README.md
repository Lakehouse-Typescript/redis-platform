# redis-protocol

`redis-protocol` is a TypeScript RESP2 and RESP3 wire protocol library for Node.js. It provides binary-safe codecs, a Redis client, and a callback-driven server that connects an application command handler to Redis-compatible clients.

## Install

```sh
npm install @lakehouse-typescript/redis-protocol
```

The package supports Node.js 22.15 and later.

## Client

`RedisProtocolClient` connects over TCP, a Unix socket, or TLS. It negotiates RESP3 by default and falls back to RESP2 when the server supports RESP2 only. Commands and pipeline replies use the `RespValue` union, which preserves binary values and RESP data types.

```ts
import { RedisProtocolClient } from '@lakehouse-typescript/redis-protocol';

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

Use `protocolVersion: 2` or `protocolVersion: 3` to select a protocol version explicitly. Pass `username` and `password` for ACL authentication, `database` for initial database selection, and `tls: true` or Node.js TLS connection options for a secure connection. `connectionTimeoutMs` defaults to 10 seconds; set it to `0` to wait without a connection timer. `onPush` and `client.onPush()` receive RESP3 push values and RESP2 Pub/Sub messages.

Each command accepts `signal` and `timeoutMs` options. `commandTimeoutMs` defaults to `0`, and timeout values range from `0` through `2,147,483,647` milliseconds. A command timeout or abort ends the connection so later replies remain aligned with their commands.

## Codec

`encodeRespValue()` and `RespDecoder` handle RESP2 and RESP3 simple values, errors, integers, bulk strings, arrays, nulls, maps, attributes, sets, pushes, verbatim strings, doubles, big numbers, and streamed encodings. Decoder and encoder options set frame, buffer, aggregate, depth, and output limits.

```ts
import { RespDecoder, encodeCommand } from '@lakehouse-typescript/redis-protocol';

const request = encodeCommand(['HGET', 'profile', 'name']);
const decoder = new RespDecoder({ protocolVersion: 3 });
const replies = decoder.push(Buffer.from('%1\r\n+name\r\n$4\r\nAda!\r\n'));
console.log(request, replies);
```

The `values` helpers construct typed responses such as `bulkString()`, `integer()`, `map()`, `set()`, and `push()`. Integer values use `bigint`, and string payloads use `Buffer` to preserve their bytes.

## Callback server

`createRedisProtocolServer()` provides TCP, Unix socket, and TLS listeners. Applications provide command behavior through `execute`; the server supplies each command's name, binary arguments, session context, abort signal, and a `sendPush()` function. The connection layer handles HELLO negotiation, optional authentication, PING, ECHO, SELECT, CLIENT connection names and IDs, and QUIT. Set `tls` to Node.js TLS server options such as `{ key, cert, requestCert, rejectUnauthorized }` to configure secure listeners.

```ts
import {
  bulkString,
  createRedisProtocolServer,
  nullBulkString,
  simpleError,
  simpleString,
} from '@lakehouse-typescript/redis-protocol';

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

The `authenticate` callback receives the username, password bytes, and session context. `onConnect`, `onClose`, and `onError` provide lifecycle hooks; `server.close()` waits for asynchronous `onClose` hooks to finish. The server handles one command at a time per connection and preserves response order while pipelined commands are processed.

## Limits and connection options

Client and server options expose connection timeouts, command queue sizes, frame and buffer limits, command and pipeline output limits, and response output limits. The default command and response byte limits include 1 MiB of framing overhead for Redis's standard 512 MiB bulk string limit. `maxQueuedBytes` bounds encoded command data waiting to be written; applications can tune these limits for their workloads.

The RESP wire types and handshake follow the [Redis serialization protocol specification](https://redis.io/docs/latest/develop/reference/protocol-spec/).
