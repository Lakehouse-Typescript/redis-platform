# Redis Platform

Connect to Redis from Node.js, handle incoming commands in your own server or use the RESP2 and RESP3 codecs on their own. When you run a server, your command handler owns the data and controls persistence, expiration and eviction. The codecs preserve binary data as buffers and integers as `bigint`.

Node.js 22.15+ · [`redis-platform` on npm](https://www.npmjs.com/package/redis-platform) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Cache a database row](#cache-a-database-row) · [Features](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/FEATURES.md) · [RESP and connection guide](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="install"></a>

## Quick start

A Redis reply can arrive in pieces. Here you’ll split a RESP3 map in the middle of a value and decode it entirely in memory.

```sh
npm install redis-platform
```

## Codec

Save this as `codec.mts` and run `node --experimental-strip-types codec.mts`.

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

The first chunk ends at `Ad`, so the decoder has zero complete replies. The second adds `a!` and finishes the map. After the encoded `HGETALL profile` command, you’ll see `name Ada!`.

## Client

Use [RedisProtocolClient](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#client) to send commands over TCP, TLS or a Unix socket. It negotiates RESP3 by default and supports RESP2.

## Callback server

The [server example](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#callback-server) shows how to handle commands and [build typed replies](https://github.com/Lakehouse-Typescript/redis-platform/blob/main/GUIDE.md#build-resp-values) for existing Redis clients.

## Cache a database row

The [MySQL and Redis example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#cache-database-rows) passes a row through a pipeline and reads it back. Compare the binary field byte for byte and the unsigned ID digit for digit.

## Run the example locally

After installing dependencies, run `npm run demo` from the repository root to try the [local example](examples/quickstart.mts). The second chunk completes the map and prints `name Ada!`.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `RespDecoder`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { RespDecoder } from 'redis-platform'; console.log(RespDecoder.name)")
```
