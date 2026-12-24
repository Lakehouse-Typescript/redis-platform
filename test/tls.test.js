import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import test from 'node:test';
import { createServer as createTlsServer } from 'node:tls';
import { RedisProtocolClient, RedisProtocolServer, bulkString } from '../dist/index.js';

// Pre-shared keys exercise real TLS connections without certificate fixtures.
const psk = Buffer.alloc(32, 7);
const shared = { ciphers: 'PSK', minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2' };
const serverTls = { ...shared, pskIdentityHint: 'test', pskCallback: () => psk };
const clientTls = {
  ...shared, checkServerIdentity: () => undefined, pskCallback: () => ({ psk, identity: 'client' }),
};

test('commands work over TLS', { timeout: 10_000 }, async () => {
  const server = new RedisProtocolServer({
    host: '127.0.0.1', port: 0, tls: serverTls, execute: ({ args }) => bulkString(args[0]),
  });
  const { port } = await server.listen();
  try {
    const client = await RedisProtocolClient.connect({ port, tls: clientTls });
    assert.equal(client.isSecure, true);
    const payload = Buffer.alloc(300_000, 0x61);
    assert.deepEqual(await client.sendCommand(['X', payload]), bulkString(payload));
    await client.close();
  } finally {
    await server.close();
  }
});

test('server reports failed handshakes and closes during unfinished ones', { timeout: 10_000 }, async () => {
  let reportError;
  const reported = new Promise((resolve) => { reportError = resolve; });
  const server = new RedisProtocolServer({
    host: '127.0.0.1', port: 0, tls: serverTls, onError: reportError, execute: () => bulkString('x'),
  });
  const { port } = await server.listen();
  const plain = createConnection({ host: '127.0.0.1', port });
  plain.on('error', () => undefined);
  plain.write('*1\r\n$4\r\nPING\r\n');
  assert.ok(await reported instanceof Error);

  const stalled = createConnection({ host: '127.0.0.1', port });
  stalled.on('error', () => undefined);
  await once(stalled, 'connect');
  await server.close();
  plain.destroy();
  stalled.destroy();
});

test('client sends the host as the TLS server name', { timeout: 10_000 }, async () => {
  const names = [];
  const server = createTlsServer(serverTls, (socket) => {
    names.push(socket.servername);
    socket.on('error', () => undefined);
    socket.destroy();
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const { port } = server.address();
  try {
    for (const [host, tls] of [
      ['localhost', clientTls],
      ['localhost', { ...clientTls, servername: 'redis.example' }],
      ['127.0.0.1', clientTls],
    ]) {
      await assert.rejects(RedisProtocolClient.connect({ host, port, tls }));
    }
    assert.deepEqual(names, ['localhost', 'redis.example', false]);
  } finally {
    server.close();
  }
});
