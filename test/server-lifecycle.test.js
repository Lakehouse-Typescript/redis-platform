import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pkg from '../package.json' with { type: 'json' };
import {
  RedisCommandError, RedisProtocolServer, RespDecoder, bulkString, encodeCommand, push, simpleError, simpleString,
} from '../dist/index.js';

async function startServer(options = {}) {
  const server = new RedisProtocolServer({
    host: '127.0.0.1', port: 0, execute: () => simpleString('OK'), ...options,
  });
  const { port } = await server.listen();
  return { server, port };
}

async function connect(port, options = {}) {
  const socket = createConnection({ host: '127.0.0.1', port, ...options });
  socket.on('error', () => undefined);
  await once(socket, 'connect');
  return socket;
}

async function readAll(socket) {
  const chunks = [];
  socket.on('data', (chunk) => chunks.push(chunk));
  await once(socket, 'end');
  return Buffer.concat(chunks).toString();
}

test('clients over the connection limit cannot disrupt the server', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer({ maxConnections: 1 });
  const accepted = await connect(port);
  try {
    accepted.write(encodeCommand(['PING']));
    await once(accepted, 'data');
    assert.equal(await readAll(await connect(port)), '-ERR max number of clients reached\r\n');
    for (let index = 0; index < 20; index += 1) {
      const rejected = await connect(port);
      rejected.write('x');
      rejected.resetAndDestroy();
    }
    accepted.write(encodeCommand(['PING']));
    assert.equal(String((await once(accepted, 'data'))[0]), '+PONG\r\n');
    await connect(port, { allowHalfOpen: true });
    await server.close();
  } finally {
    accepted.destroy();
    await server.close();
  }
});

test('QUIT releases the connection when the peer stays open', { timeout: 10_000 }, async () => {
  let markClosed;
  const closed = new Promise((resolve) => { markClosed = resolve; });
  const { server, port } = await startServer({ onClose: () => markClosed(), maxPendingCommands: 2 });
  const socket = await connect(port, { allowHalfOpen: true });
  try {
    socket.write(Buffer.concat([encodeCommand(['QUIT']), ...Array(20).fill(encodeCommand(['PING']))]));
    assert.equal(await readAll(socket), '+OK\r\n');
    await closed;
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('malformed input is reported after earlier commands complete', { timeout: 10_000 }, async () => {
  const errors = [];
  const { server, port } = await startServer({
    onError: (error) => errors.push(error.name),
    execute: async ({ args }) => {
      await delay(10);
      return bulkString(args[0]);
    },
  });
  try {
    const socket = await connect(port);
    socket.write(Buffer.concat([
      encodeCommand(['X', 'a']), encodeCommand(['X', 'b']), Buffer.from('*1\r\n$abc\r\n'), encodeCommand(['X', 'c']),
    ]));
    assert.equal(await readAll(socket),
      '$1\r\na\r\n$1\r\nb\r\n-ERR Protocol error: Invalid RESP length: abc\r\n');

    const truncated = await connect(port, { allowHalfOpen: true });
    truncated.end(Buffer.concat([encodeCommand(['X', 'a']), Buffer.from('*1\r\n$4\r\nPI')]));
    assert.equal(await readAll(truncated), '$1\r\na\r\n');
    assert.deepEqual(errors, ['RespProtocolError', 'RespUnexpectedEofError']);
  } finally {
    await server.close();
  }
});

test('input that arrives with a half-close during a blocked flush is answered', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer({
    execute: ({ name, sendPush }) => {
      if (name === 'FILL') void sendPush(push([bulkString('fill'), bulkString(Buffer.alloc(16 * 1024 * 1024))]));
      return simpleString(name);
    },
  });
  const socket = await connect(port, { allowHalfOpen: true });
  const decoder = new RespDecoder();
  const replies = [];
  try {
    socket.write(Buffer.concat([encodeCommand(['HELLO', '3']), encodeCommand(['FILL'])]));
    await delay(100);
    socket.end(encodeCommand(['LAST']));
    await delay(100);
    socket.on('data', (chunk) => decoder.push(chunk, replies));
    await once(socket, 'end');
    assert.deepEqual(replies.map(({ kind }) => kind), ['map', 'push', 'simple-string', 'simple-string']);
    assert.deepEqual(replies[3], simpleString('LAST'));
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('queued input is bounded by bytes while a command runs', { timeout: 20_000 }, async () => {
  let release;
  const waiting = new Promise((resolve) => { release = resolve; });
  let executed = 0;
  const { server, port } = await startServer({
    maxQueuedBytes: 1024 * 1024,
    execute: async () => {
      await waiting;
      executed += 1;
      return simpleString('OK');
    },
  });
  const socket = await connect(port);
  const count = 64;
  try {
    const command = encodeCommand(['SET', Buffer.alloc(512 * 1024)]);
    for (let index = 0; index < count; index += 1) socket.write(command);
    for (let previous = -1; previous !== socket.writableLength;) {
      previous = socket.writableLength;
      await delay(200);
    }
    assert.ok(socket.writableLength > 0, 'the server read every command while the first one was still running');
    release();
    socket.end();
    assert.equal(await readAll(socket), '+OK\r\n'.repeat(count));
    assert.equal(executed, count);
  } finally {
    release();
    socket.destroy();
    await server.close();
  }
  assert.throws(() => new RedisProtocolServer({ maxQueuedBytes: 0, execute: () => simpleString('OK') }), RangeError);
});

test('HELLO uses the installed package version or the configured compatibility version', async () => {
  for (const options of [{}, { serverVersion: '7.4.1' }]) {
    const { server, port } = await startServer(options);
    const socket = await connect(port);
    try {
      const version = options.serverVersion ?? pkg.version;
      socket.end(encodeCommand(['HELLO', '3']));
      assert.ok((await readAll(socket)).includes(`$7\r\nversion\r\n$${version.length}\r\n${version}\r\n`));
    } finally {
      socket.destroy();
      await server.close();
    }
  }
});

test('HELLO distinguishes unsupported and invalid versions', { timeout: 10_000 }, async () => {
  const { server, port } = await startServer();
  const socket = await connect(port);
  try {
    for (const [version, reply] of [
      ['4', 'NOPROTO unsupported protocol version'],
      ['x', 'ERR Protocol version is not an integer or out of range'],
    ]) {
      socket.write(encodeCommand(['HELLO', version]));
      assert.equal(String((await once(socket, 'data'))[0]), `-${reply}\r\n`);
    }
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('authentication callback failures stay private', { timeout: 10_000 }, async () => {
  const errors = [];
  const { server, port } = await startServer({
    onError: (error) => errors.push(error.message),
    authenticate: ({ username }) => {
      if (username === 'locked') throw new RedisCommandError('WRONGPASS account is locked');
      throw new Error('connect ECONNREFUSED 10.0.0.5:5432');
    },
  });
  const socket = await connect(port);
  const send = async (...args) => {
    socket.write(encodeCommand(args));
    return new RespDecoder().push((await once(socket, 'data'))[0])[0];
  };
  try {
    const failure = simpleError('ERR authentication failed because of an internal error');
    assert.deepEqual(await send('AUTH', 'user', 'pw'), failure);
    assert.deepEqual(await send('HELLO', '3', 'AUTH', 'user', 'pw'), failure);
    assert.deepEqual(await send('AUTH', 'locked', 'pw'), simpleError('WRONGPASS account is locked'));
    assert.deepEqual(await send('PING'), simpleError('NOAUTH Authentication required.'));
    assert.deepEqual(errors, Array(2).fill('connect ECONNREFUSED 10.0.0.5:5432'));
  } finally {
    socket.destroy();
    await server.close();
  }
});
