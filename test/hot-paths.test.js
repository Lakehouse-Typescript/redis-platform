import assert from 'node:assert/strict';
import { getEventListeners, once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import {
  RedisProtocolClient, RedisProtocolServer, RedisServerError, RespDecoder, array, bulkString, encodeCommand, encodeRespValue,
  integer, map, nullBulkString, set, simpleError, simpleString,
} from '../dist/index.js';

async function startServer(execute, options = {}) {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute, ...options });
  const { port } = await server.listen();
  return { server, port };
}

/** A peer that answers HELLO and passes the rest of the connection to `onReady`. */
async function startPeer(onReady) {
  const server = createServer((socket) => {
    socket.on('error', () => undefined);
    socket.once('data', () => {
      onReady(socket);
      socket.write('%1\r\n+proto\r\n:3\r\n');
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return { server, port: server.address().port };
}

test('decoded values are the same for every chunk size and do not alias the input', () => {
  const expected = [
    simpleString(''), simpleString('x'.repeat(31)), simpleString('x'.repeat(32)), simpleString('x'.repeat(33)),
    simpleError('ERR no'), integer(0n), integer(-7n), integer(999_999_999_999_999n), integer(-1_000_000_000_000_000n),
    integer((1n << 63n) - 1n), bulkString(''), bulkString(Buffer.alloc(32, 0x0d)), bulkString(Buffer.alloc(33, 0x0a)),
    nullBulkString(), array([]), array([bulkString('a'), array([integer(1n)]), set([bulkString('b')])]),
    map([[bulkString('k'), nullBulkString()]]),
  ];
  const wire = Buffer.concat(expected.map((value) => encodeRespValue(value)));
  for (let size = 1; size <= wire.length; size += 1) {
    const decoder = new RespDecoder();
    const values = [];
    const chunks = [];
    for (let start = 0; start < wire.length; start += size) {
      const chunk = Buffer.from(wire.subarray(start, start + size));
      decoder.push(chunk, values);
      chunks.push(chunk);
    }
    decoder.finish();
    for (const chunk of chunks) chunk.fill(0xff);
    assert.deepEqual(values, expected);
  }
});

test('commands sent together keep their order around large payloads', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer(({ args }) => bulkString(args[0]));
  const client = await RedisProtocolClient.connect({ port, maxQueuedBytes: 1024 * 1024 });
  try {
    for (let round = 0; round < 3; round += 1) {
      const payloads = Array.from({ length: 400 }, (_, index) =>
        index % 100 === 50 ? Buffer.alloc(100_000, index) : Buffer.from(`${round}:${index}`));
      const replies = await Promise.all(payloads.map((payload) => client.sendCommand(['X', payload])));
      assert.deepEqual(replies, payloads.map((payload) => bulkString(payload)));
    }
    // Every round released its share of the queue, so a command that needs most of it still fits.
    assert.equal((await client.sendCommand(['X', Buffer.alloc(1_000_000)])).value.length, 1_000_000);
  } finally {
    await client.close();
    await server.close();
  }
});

test('a connection lost during a blocked write rejects every command', { timeout: 10_000 }, async () => {
  let peerSocket;
  const peer = await startPeer((socket) => { peerSocket = socket.pause(); });
  const errors = [];
  const client = await RedisProtocolClient.connect({ port: peer.port, onError: (error) => errors.push(error) });
  try {
    const replies = [
      client.sendCommand(['SET', Buffer.alloc(32 * 1024 * 1024)]), client.sendCommand(['PING']),
      client.pipeline([['PING'], ['PING']]),
    ];
    const settled = Promise.allSettled(replies);
    await delay(50);
    const later = Promise.allSettled([client.sendCommand(['PING'])]);
    peerSocket.resetAndDestroy();
    for (const { status } of [...await settled, ...await later]) assert.equal(status, 'rejected');
    assert.equal(errors.length, 1);
    assert.equal(client.pendingCommandCount, 0);
    await client.close();
  } finally {
    client.destroy();
    peer.server.close();
  }
});

test('one timeout or abort ends a whole pipeline and a finished one leaves nothing behind', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer(({ name }) => name === 'HANG' ? new Promise(() => undefined) : simpleString('OK'));
  try {
    const slow = await RedisProtocolClient.connect({ port });
    await assert.rejects(slow.pipeline([['X'], ['HANG'], ['X']], { timeoutMs: 50 }), { name: 'RedisCommandTimeoutError' });
    assert.equal(slow.isConnected, false);

    const controller = new AbortController();
    const client = await RedisProtocolClient.connect({ port });
    const { signal } = controller;
    assert.equal((await client.pipeline(Array(50).fill(['X']), { signal, timeoutMs: 100 })).length, 50);
    assert.equal(getEventListeners(signal, 'abort').length, 0);
    await delay(150);
    assert.equal(client.isConnected, true);
    const blocked = client.pipeline([['X'], ['HANG']], { signal });
    controller.abort(new Error('stop now'));
    await assert.rejects(blocked, /stop now/);
  } finally {
    await server.close();
  }
});

test('the command signal reports a disconnect whenever it is first read', { timeout: 10_000 }, async () => {
  const seen = {};
  let finish;
  const finished = new Promise((resolve) => { finish = resolve; });
  const { server, port } = await startServer(async (request) => {
    if (request.name === 'EARLY') {
      await once(request.signal, 'abort');
      seen.early = request.signal.reason.message;
    } else {
      await closed.promise;
      seen.late = [request.signal.aborted, request.signal.reason.message];
    }
    if (seen.early !== undefined && seen.late !== undefined) finish();
    return simpleString('OK');
  }, { onClose: () => { closed.count += 1; if (closed.count === 2) closed.resolve(); } });
  const closed = { count: 0 };
  closed.promise = new Promise((resolve) => { closed.resolve = resolve; });
  try {
    for (const name of ['EARLY', 'LATE']) {
      const socket = createConnection({ host: '127.0.0.1', port });
      socket.on('error', () => undefined);
      await once(socket, 'connect');
      socket.write(encodeCommand([name]));
      await delay(50);
      socket.resetAndDestroy();
    }
    await finished;
    assert.equal(seen.late[0], true);
    assert.equal(typeof seen.early, 'string');
    assert.equal(typeof seen.late[1], 'string');
  } finally {
    await server.close();
  }
});

test('earlier replies do not wait for a handler that returns a custom thenable', { timeout: 10_000 }, async () => {
  let release;
  const { server, port } = await startServer(() => ({ then: (resolve) => { release = () => resolve(simpleString('DONE')); } }));
  const socket = createConnection({ host: '127.0.0.1', port });
  try {
    await once(socket, 'connect');
    socket.write(Buffer.concat([encodeCommand(['PING']), encodeCommand(['WAIT'])]));
    assert.equal(String((await once(socket, 'data'))[0]), '+PONG\r\n');
    release();
    assert.equal(String((await once(socket, 'data'))[0]), '+DONE\r\n');
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('each command sees the session as it was when the command started', { timeout: 10_000 }, async () => {
  const sessions = [];
  const { server, port } = await startServer(({ session }) => {
    sessions.push(session);
    return simpleString('OK');
  });
  const client = await RedisProtocolClient.connect({ port });
  try {
    await client.pipeline([
      ['X'], ['SELECT', 4], ['X'], ['CLIENT', 'SETNAME', 'worker'], ['X'], ['HELLO', 2], ['X'],
    ]);
    assert.deepEqual(sessions.map(({ database, clientName, protocolVersion }) => [database, clientName, protocolVersion]),
      [[0, undefined, 3], [4, undefined, 3], [4, 'worker', 3], [4, 'worker', 2]]);
    assert.ok(sessions.every((session) => Object.isFrozen(session)));
  } finally {
    await client.close();
    await server.close();
  }
});

test('partial pipeline replies release slots individually and pushes keep their position', { timeout: 10_000 }, async () => {
  let socket;
  const peer = await startPeer((connection) => {
    socket = connection;
    connection.once('data', () => connection.write('-ERR first\r\n+OK\r\n>1\r\n+notice\r\n'));
  });
  let pushed;
  const notice = new Promise((resolve) => { pushed = resolve; });
  const client = await RedisProtocolClient.connect({ port: peer.port, maxPendingCommands: 4, onPush: pushed });
  try {
    const first = client.pipeline([['FAIL'], ['SET', 'k', 'v'], ['PING'], ['ECHO', 'x']]);
    assert.equal(client.pendingCommandCount, 4);
    await assert.rejects(client.ping(), RangeError);
    await notice;
    assert.equal(client.pendingCommandCount, 2);
    const second = client.pipeline([['PING']]);
    const third = client.ping();
    assert.equal(client.pendingCommandCount, 4);
    await assert.rejects(client.pipeline([['PING']]), RangeError);
    socket.write('+PONG\r\n$1\r\nx\r\n+second\r\n+third\r\n');
    const [error, ...replies] = await first;
    assert.ok(error instanceof RedisServerError);
    assert.deepEqual(replies, [simpleString('OK'), simpleString('PONG'), bulkString('x')]);
    assert.deepEqual(await second, [simpleString('second')]);
    assert.deepEqual(await third, simpleString('third'));
    assert.equal(client.pendingCommandCount, 0);
  } finally {
    client.destroy();
    peer.server.close();
  }
});

test('a disconnect after a partial pipeline rejects all unfinished work', { timeout: 10_000 }, async () => {
  const peer = await startPeer((socket) => {
    socket.once('data', () => socket.end('+PONG\r\n'));
  });
  const client = await RedisProtocolClient.connect({ port: peer.port });
  const controller = new AbortController();
  try {
    const results = await Promise.allSettled([
      client.pipeline([['PING'], ['PING'], ['PING']], { signal: controller.signal }),
      client.ping(), client.pipeline([['PING'], ['PING']]),
    ]);
    assert.deepEqual(results.map(({ status }) => status), ['rejected', 'rejected', 'rejected']);
    assert.equal(client.pendingCommandCount, 0);
    assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
  } finally {
    client.destroy();
    peer.server.close();
  }
});

test('destroy rejects a pipeline even when the reason is a RedisServerError', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer(() => simpleString('OK'));
  const client = await RedisProtocolClient.connect({ port });
  try {
    const reason = new RedisServerError('ERR stopped', 'ERR', Buffer.from('ERR stopped'));
    const replies = client.pipeline([['PING'], ['PING']]);
    client.destroy(reason);
    await assert.rejects(replies, (error) => error === reason);
    assert.equal(client.pendingCommandCount, 0);
  } finally {
    client.destroy();
    await server.close();
  }
});

test('pipeline boundaries preserve mixed arguments and protocol changes', async () => {
  const { server, port } = await startServer(({ args }) => array(args.map(bulkString)));
  const client = await RedisProtocolClient.connect({ port });
  try {
    const binary = Uint8Array.of(0, 13, 10, 255);
    const args = ['café', binary, -42, 9007199254740993n, ...Array(6).fill('')];
    const replies = await client.pipeline([
      ['PING'], ['HELLO', 2], ['ARGS', ...args], ['HELLO', 3], ['ECHO', binary],
    ]);
    assert.deepEqual(replies[0], simpleString('PONG'));
    assert.equal(replies[1].kind, 'array');
    assert.deepEqual(replies[2], array(args.map((arg) => bulkString(arg === binary ? arg : String(arg)))));
    assert.equal(replies[3].kind, 'map');
    assert.deepEqual(replies[4], bulkString(binary));
    assert.equal(client.protocolVersion, 3);
  } finally {
    await client.close();
    await server.close();
  }
});

test('commands preserve binary and UTF-8 arguments at exact output limits', () => {
  for (const args of [['PING'], ['GET', ''], ['GET', '東京'], ['SET', Buffer.of(0, 255), '😀'], ['SET', 0, -42n], ['MGET', ...Array(64).fill('key')]]) {
    const expected = encodeRespValue(array(args.map(arg => bulkString(Buffer.isBuffer(arg) ? arg : String(arg)))));
    assert.deepEqual(encodeCommand(args, { maxOutputBytes: expected.length }), expected);
    assert.throws(() => encodeCommand(args, { maxOutputBytes: expected.length - 1 }), /output limit/);
  }
});
