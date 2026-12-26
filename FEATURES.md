# Redis Platform features

[Quick start](README.md#codec) · [redis-platform](README.md)

## Encode and decode RESP

- Represent binary data and RESP2 or RESP3 values through typed constructors.
- Feed fragmented replies to the incremental decoder as network chunks arrive.

## Connect to Redis

- Send commands and pipelines over TCP, a Unix socket or TLS.
- Negotiate RESP3 with RESP2 fallback and preserve the response type for each command.

## Serve application commands

- Provide a callback that handles requests from Redis-compatible clients.
- Build typed replies with the `values` namespace and configure connection limits.

[Codec](README.md#codec) · [Client](README.md#client) · [Callback server](README.md#callback-server) · [Build RESP values](README.md#build-resp-values)
