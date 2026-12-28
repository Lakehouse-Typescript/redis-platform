# Redis Platform — TypeScript client, RESP codecs and server

Connect to Redis, decode RESP2 and RESP3 streams, or serve custom commands to Redis clients. The Node.js codecs preserve binary payloads as buffers and integer values as `bigint`.

Node.js 22.15+ · [`redis-platform` on npm](https://www.npmjs.com/package/redis-platform) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/FEATURES.md) · [RESP and connection guide](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

```sh
npm install redis-platform
```

## Codec

Save this as `codec.mts` and run `node --experimental-strip-types codec.mts`. The example reads one RESP3 map in two chunks, entirely in memory.

```ts
import { RespDecoder, encodeCommand } from 'redis-platform';

const request = encodeCommand(['HGETALL', 'profile']);
const decoder = new RespDecoder({ protocolVersion: 3 });
const partial = decoder.push(Buffer.from('%1\r\n$4\r\nname\r\n$4\r\nAd'));
console.log(partial.length); // 0
const [reply] = decoder.push(Buffer.from('a!\r\n'));
console.log(request.toString('utf8'));
if (reply?.kind === 'map') {
  for (const [field, value] of reply.entries) {
    if (field.kind === 'bulk-string' && value.kind === 'bulk-string') {
      console.log(field.value.toString(), value.value.toString());
    }
  }
}
```

The decoder buffers the first chunk and returns the complete map after the second. Look for `name Ada!` after the encoded `HGETALL profile` command.

## Client

Use [RedisProtocolClient](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#client) to send commands over TCP, TLS or a Unix socket. It negotiates RESP3 by default and supports RESP2.

## Callback server

The [server example](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#callback-server) shows how to handle commands and [build typed replies](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#build-resp-values) for existing Redis clients.
