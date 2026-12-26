import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:net';
import test from 'node:test';
import {
  RedisProtocolClient, RedisProtocolServer, RedisServerError, RespDecoder, RespProtocolError, integer, push, simpleString,
} from '../dist/index.js';

async function startPeer(onCommand, options = {}) {
  const server = createServer(options, (socket) => {
    const decoder = new RespDecoder();
    let initialized = false;
    socket.on('error', () => undefined);
    socket.on('data', (chunk) => {
      for (const { items } of decoder.push(chunk)) {
        if (!initialized) {
          initialized = true;
          socket.write(items[1].value.toString() === '2' ? '*2\r\n+proto\r\n:2\r\n' : '%1\r\n+proto\r\n:3\r\n');
        } else {
          onCommand(socket, items[0].value.toString());
        }
      }
    });
  });
  const sockets = new Set();
  server.on('connection', (socket) => sockets.add(socket));
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const stop = () => {
    for (const socket of sockets) socket.destroy();
    server.close();
  };
  return { server, sockets, stop, port: server.address().port };
}

test('a malformed frame only rejects unfinished work in the same read', { timeout: 10_000 }, async () => {
  const peer = await startPeer((socket, name) => {
    if (name === 'LAST') socket.write(':1\r\n>1\r\n+notice\r\n+PONG\r\n-ERR failed\r\n+PONG\r\n?\r\n');
  });
  const pushes = [];
  const errors = [];
  const client = await RedisProtocolClient.connect({
    port: peer.port, onPush: (value) => pushes.push(value), onError: (error) => errors.push(error),
  });
  try {
    const [increment, complete, partial, last] = await Promise.allSettled([
      client.sendCommand(['INCR', 'count']),
      client.pipeline([['PING'], ['FAIL']]),
      client.pipeline([['PING'], ['PING']]),
      client.sendCommand(['LAST']),
    ]);
    assert.deepEqual(increment, { status: 'fulfilled', value: integer(1) });
    assert.deepEqual(pushes, [push([simpleString('notice')])]);
    assert.equal(complete.status, 'fulfilled');
    assert.deepEqual(complete.value[0], simpleString('PONG'));
    assert.ok(complete.value[1] instanceof RedisServerError);
    assert.equal(errors.length, 1);
    assert.ok(errors[0] instanceof RespProtocolError);
    for (const result of [partial, last]) {
      assert.equal(result.status, 'rejected');
      assert.equal(result.reason, errors[0]);
    }
    assert.equal(client.pendingCommandCount, 0);
    assert.equal(client.isConnected, false);
  } finally {
    peer.stop();
  }
});

test('explicit RESP2 rejects a nested RESP3 prefix without waiting for its payload', { timeout: 10_000 }, async () => {
  const peer = await startPeer((socket) => socket.write('*1\r\n#'));
  const client = await RedisProtocolClient.connect({ port: peer.port, protocolVersion: 2 });
  try {
    await assert.rejects(client.sendCommand(['VALUES'], { timeoutMs: 2000 }), RespProtocolError);
    assert.equal(client.isConnected, false);
  } finally {
    peer.stop();
  }
});

test('HELLO 2 enforces RESP2 on the next frame in the same read', { timeout: 10_000 }, async () => {
  const peer = await startPeer((socket, name) => {
    if (name === 'PING') socket.write('*2\r\n+proto\r\n:2\r\n*1\r\n#');
  });
  const client = await RedisProtocolClient.connect({ port: peer.port });
  try {
    await assert.rejects(client.pipeline([['HELLO', 2], ['PING']], { timeoutMs: 2000 }), RespProtocolError);
    assert.equal(client.protocolVersion, 2);
    assert.equal(client.pendingCommandCount, 0);
  } finally {
    peer.stop();
  }
});

test('client close collects replies from a peer that disconnects at end of input', { timeout: 10_000 }, async () => {
  // Redis frees the client, with any unsent reply, when it reads the end of the stream.
  const peer = await startPeer((socket) => {
    setTimeout(() => socket.writable && socket.write('+LATE\r\n'), 50);
  }, { allowHalfOpen: true });
  peer.server.on('connection', (socket) => socket.on('end', () => socket.destroy()));
  const client = await RedisProtocolClient.connect({ port: peer.port });
  try {
    const reply = client.sendCommand(['SLOW']);
    const closing = client.close();
    assert.deepEqual(await reply, simpleString('LATE'));
    await closing;
  } finally {
    peer.stop();
  }
});

test('client close gives up on an unresponsive peer', { timeout: 10_000 }, async () => {
  const peer = await startPeer(() => undefined, { allowHalfOpen: true });
  try {
    const options = { port: peer.port, closeTimeoutMs: 50 };
    const idle = await RedisProtocolClient.connect(options);
    await idle.close();

    const busy = await RedisProtocolClient.connect(options);
    const reply = assert.rejects(busy.sendCommand(['BLOCK']), /did not close within 50 ms/);
    await busy.close();
    await reply;
  } finally {
    peer.stop();
  }
  await assert.rejects(RedisProtocolClient.connect({ closeTimeoutMs: -1 }), RangeError);
});

test('client close resolves when the peer resets the connection', { timeout: 10_000 }, async () => {
  const peer = await startPeer(() => undefined, { allowHalfOpen: true });
  peer.server.on('connection', (socket) => socket.on('end', () => socket.resetAndDestroy()));
  try {
    const client = await RedisProtocolClient.connect({ port: peer.port });
    await client.close();
    assert.equal(client.isConnected, false);
  } finally {
    peer.stop();
  }
});

test('sendCommand reports invalid input as a rejection and stays usable', { timeout: 10_000 }, async () => {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute: () => simpleString('OK') });
  const { port } = await server.listen();
  const client = await RedisProtocolClient.connect({ port });
  try {
    for (const [args, options, type] of [
      [['X'], { timeoutMs: -1 }, RangeError],
      [['X', Number.NaN], {}, TypeError],
      [['X', undefined], {}, TypeError],
    ]) {
      const reply = client.sendCommand(args, options);
      await assert.rejects(reply, type);
    }
    assert.deepEqual(await client.ping(), simpleString('PONG'));
  } finally {
    await client.close();
    await server.close();
  }
});

test('client follows protocol changes made with HELLO', { timeout: 10_000 }, async () => {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute: () => simpleString('OK') });
  const { port } = await server.listen();
  const client = await RedisProtocolClient.connect({ port });
  try {
    assert.equal((await client.sendCommand(['HELLO', 2])).kind, 'array');
    assert.equal(client.protocolVersion, 2);
    await assert.rejects(client.sendCommand(['HELLO', 4]), { code: 'NOPROTO' });
    assert.equal(client.protocolVersion, 2);
    assert.equal((await client.sendCommand(['HELLO', 3])).kind, 'map');
    assert.equal(client.protocolVersion, 3);
  } finally {
    await client.close();
    await server.close();
  }
});

test('a pipeline can switch protocols after an explicit RESP2 handshake', { timeout: 10_000 }, async () => {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute: () => simpleString('OK') });
  const { port } = await server.listen();
  const client = await RedisProtocolClient.connect({ port, protocolVersion: 2 });
  try {
    const replies = await client.pipeline([
      ['HELLO', 3], ['PING'], ['HELLO', 2], ['HELLO', 4], ['PING'],
    ]);
    assert.equal(replies[0].kind, 'map');
    assert.deepEqual(replies[1], simpleString('PONG'));
    assert.equal(replies[2].kind, 'array');
    assert.equal(replies[3].code, 'NOPROTO');
    assert.deepEqual(replies[4], simpleString('PONG'));
    assert.equal(client.protocolVersion, 2);
    assert.equal((await client.sendCommand(['HELLO', 3])).kind, 'map');
    assert.equal(client.protocolVersion, 3);
  } finally {
    await client.close();
    await server.close();
  }
});
