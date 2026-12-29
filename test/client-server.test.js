import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection, createServer } from 'node:net';
import test from 'node:test';
import {
  RedisProtocolClient,
  RedisProtocolServer,
  RedisServerError,
  array,
  attribute,
  boolean,
  bulkString,
  encodeCommand,
  decodeRespValue,
  encodeRespValue,
  integer,
  map,
  noReply,
  push,
  RespProtocolError,
  simpleError,
  simpleString,
} from '../dist/index.js';
import { RespDecoder } from '../dist/decoder.js';

async function startServer(options = {}) {
  const server = new RedisProtocolServer({
    host: '127.0.0.1',
    port: 0,
    execute: async () => simpleError('ERR no command handler'),
    ...options,
  });
  const address = await server.listen();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  return { server, port: address.port };
}

test('client negotiates RESP2 and RESP3 with the callback server', async () => {
  const { server, port } = await startServer({
    execute: async ({ name, args, session }) => {
      if (name === 'BYTES') {
        return bulkString(args[0] ?? Buffer.alloc(0));
      }
      if (name === 'CONTEXT') {
        return map([
          [bulkString('database'), integer(session.database)],
          [bulkString('name'), bulkString(session.clientName ?? '')],
          [bulkString('authenticated'), boolean(session.authenticated)],
        ]);
      }
      return simpleError('ERR unknown command');
    },
  });

  try {
    for (const protocolVersion of [2, 3]) {
      const client = await RedisProtocolClient.connect({
        host: '127.0.0.1',
        port,
        protocolVersion,
        clientName: `client-${protocolVersion}`,
        database: 4,
      });
      try {
        assert.equal(client.protocolVersion, protocolVersion);
        assert.equal((await client.ping()).kind, 'simple-string');
        assert.deepStrictEqual(await client.sendCommand(['BYTES', Buffer.from([0, 13, 10, 255])]), bulkString(Buffer.from([0, 13, 10, 255])));
        const context = await client.sendCommand(['CONTEXT']);
        if (protocolVersion === 3) {
          assert.equal(context.kind, 'map');
          assert.equal(context.entries.length, 3);
        } else {
          assert.equal(context.kind, 'array');
          assert.equal(context.items.length, 6);
        }
      } finally {
        await client.close();
      }
    }
  } finally {
    await server.close();
  }
});

test('client pipelines commands in order and surfaces server errors', async () => {
  const calls = [];
  const { server, port } = await startServer({
    execute: async ({ name, args }) => {
      calls.push([name, args[0]?.toString('utf8')]);
      if (name === 'FAIL') {
        return simpleError('WRONGTYPE invalid operation');
      }
      return bulkString(args[0] ?? Buffer.alloc(0));
    },
  });
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    const replies = await client.pipeline([['ECHOX', 'one'], ['ECHOX', 'two'], ['ECHOX', 'three']]);
    assert.deepStrictEqual(replies, [bulkString('one'), bulkString('two'), bulkString('three')]);
    assert.deepStrictEqual(calls, [['ECHOX', 'one'], ['ECHOX', 'two'], ['ECHOX', 'three']]);
    const mixed = await client.pipeline([['ECHOX', 'before'], ['FAIL'], ['ECHOX', 'after']]);
    assert.deepStrictEqual(mixed[0], bulkString('before'));
    assert.ok(mixed[1] instanceof RedisServerError);
    assert.equal(mixed[1].code, 'WRONGTYPE');
    assert.deepStrictEqual(mixed[2], bulkString('after'));
    await assert.rejects(client.sendCommand(['FAIL']), (error) => error.name === 'RedisServerError' && error.code === 'WRONGTYPE');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('HELLO authentication gates commands and supports ACL usernames', async () => {
  const { server, port } = await startServer({
    authenticate: async ({ username, password }) => username === 'user03' && password.equals(Buffer.from('secret')),
    execute: async ({ session }) => bulkString(session.username ?? ''),
  });
  try {
    const client = await RedisProtocolClient.connect({
      host: '127.0.0.1',
      port,
      username: 'user03',
      password: 'secret',
    });
    try {
      assert.deepStrictEqual(await client.sendCommand(['WHOAMI']), bulkString('user03'));
    } finally {
      await client.close();
    }
    await assert.rejects(
      RedisProtocolClient.connect({ host: '127.0.0.1', port, username: 'user03', password: 'wrong' }),
      (error) => error.name === 'RedisServerError' && error.code === 'WRONGPASS',
    );
  } finally {
    await server.close();
  }
});

test('client routes RESP3 push messages and collects subscription acknowledgements', async () => {
  const fakeServer = createServer((socket) => {
    const decoder = new RespDecoder({ protocolVersion: 3 });
    socket.on('data', (chunk) => {
      for (const value of decoder.push(chunk)) {
        const args = commandArguments(value);
        const name = args[0]?.toString('ascii').toUpperCase();
        if (name === 'HELLO') {
          socket.write(encodeRespValue(map([[bulkString('proto'), integer(3n)]])));
        } else if (name === 'SUBSCRIBE') {
          const channels = args.slice(1);
          for (let index = 0; index < channels.length; index += 1) {
            socket.write(encodeRespValue(push([
              bulkString('subscribe'),
              bulkString(channels[index]),
              integer(BigInt(channels.length - index)),
            ])));
          }
          socket.write(encodeRespValue(push([bulkString('message'), bulkString('news'), bulkString('hello')])));
        }
      }
    });
    socket.on('end', () => socket.end());
  });
  fakeServer.listen(0, '127.0.0.1');
  await once(fakeServer, 'listening');
  const address = fakeServer.address();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port: address.port });
    const pushes = [];
    let resolvePushCount;
    const pushCountReached = new Promise((resolve) => { resolvePushCount = resolve; });
    client.onPush((value) => {
      pushes.push(value);
      if (pushes.length >= 3) {
        resolvePushCount();
      }
    });
    const acknowledgements = await client.sendCommand(['SUBSCRIBE', 'news', 'updates']);
    assert.equal(acknowledgements.kind, 'array');
    assert.equal(acknowledgements.items.length, 2);
    await pushCountReached;
    assert.equal(pushes.length, 3);
    assert.equal(pushes[2]?.kind, 'push');
  } finally {
    await client?.close();
    await closeFakeServer(fakeServer);
  }
});

test('server sends subscription acknowledgements without an extra reply', async () => {
  for (const protocolVersion of [2, 3]) {
    const { server, port } = await startServer({
      execute: async ({ name, args, sendPush }) => {
        if (name !== 'SUBSCRIBE') return simpleError('ERR unsupported command');
        for (const [index, channel] of args.entries()) {
          await sendPush(push([bulkString('subscribe'), bulkString(channel), integer(BigInt(index + 1))]));
        }
        return noReply;
      },
    });
    let client;
    try {
      client = await RedisProtocolClient.connect({ host: '127.0.0.1', port, protocolVersion, commandTimeoutMs: 1000 });
      const pushes = [];
      client.onPush((value) => pushes.push(value));
      const result = await client.sendCommand(['SUBSCRIBE', 'news', 'updates']);
      assert.equal(result.kind, 'array');
      assert.equal(result.items.length, 2);
      assert.equal(pushes.length, 2);
      assert.equal((await client.ping()).kind, 'simple-string');
    } finally {
      await client?.close();
      await server.close();
    }
  }
});

test('client routes RESP3 pushes wrapped in attributes', async () => {
  const fakeServer = createServer((socket) => {
    const decoder = new RespDecoder({ protocolVersion: 3 });
    socket.on('data', (chunk) => {
      for (const value of decoder.push(chunk)) {
        const args = commandArguments(value);
        const name = args[0]?.toString('ascii').toUpperCase();
        if (name === 'HELLO') {
          socket.write(encodeRespValue(map([[bulkString('proto'), integer(3n)]])));
        } else if (name === 'PING') {
          socket.write(encodeRespValue(attribute(
            [[bulkString('source'), bulkString('test')]],
            push([bulkString('notice')]),
          )));
          socket.write(encodeRespValue(simpleString('PONG')));
        }
      }
    });
  });
  fakeServer.listen(0, '127.0.0.1');
  await once(fakeServer, 'listening');
  const address = fakeServer.address();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port: address.port });
    let receivedPush;
    client.onPush((value) => { receivedPush = value; });
    assert.deepStrictEqual(await client.ping(), simpleString('PONG'));
    assert.equal(receivedPush?.kind, 'attribute');
  } finally {
    await client?.close();
    await closeFakeServer(fakeServer);
  }
});

test('client routes RESP2 pubsub arrays as pushes', async () => {
  const fakeServer = createServer((socket) => {
    const decoder = new RespDecoder({ protocolVersion: 2 });
    socket.on('data', (chunk) => {
      for (const value of decoder.push(chunk)) {
        const args = commandArguments(value);
        const name = args[0]?.toString('ascii').toUpperCase();
        if (name === 'HELLO') {
          socket.write(encodeRespValue(array([
            bulkString('server'), bulkString('redis'),
            bulkString('proto'), integer(2n),
          ]), { protocolVersion: 2 }));
        } else if (name === 'SUBSCRIBE') {
          socket.write(encodeRespValue(array([bulkString('subscribe'), bulkString('news'), integer(1n)]), { protocolVersion: 2 }));
          socket.write(encodeRespValue(array([bulkString('message'), bulkString('news'), bulkString('hello')]), { protocolVersion: 2 }));
        }
      }
    });
    socket.on('end', () => socket.end());
  });
  fakeServer.listen(0, '127.0.0.1');
  await once(fakeServer, 'listening');
  const address = fakeServer.address();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port: address.port, protocolVersion: 2 });
    const pushes = [];
    let resolvePushCount;
    const pushCountReached = new Promise((resolve) => { resolvePushCount = resolve; });
    client.onPush((value) => {
      pushes.push(value);
      if (pushes.length >= 2) {
        resolvePushCount();
      }
    });
    const acknowledgements = await client.sendCommand(['SUBSCRIBE', 'news']);
    assert.equal(acknowledgements.kind, 'array');
    assert.equal(acknowledgements.items.length, 1);
    await pushCountReached;
    assert.equal(pushes.length, 2);
    assert.equal(pushes[1]?.kind, 'array');
  } finally {
    await client?.close();
    await closeFakeServer(fakeServer);
  }
});

test('client falls back to RESP2 when HELLO is unavailable', async () => {
  const commands = [];
  const fakeServer = createServer((socket) => {
    const decoder = new RespDecoder({ protocolVersion: 2 });
    socket.on('data', (chunk) => {
      for (const value of decoder.push(chunk)) {
        const args = commandArguments(value);
        const name = args[0]?.toString('ascii').toUpperCase();
        commands.push(name);
        if (name === 'HELLO') {
          socket.write(encodeRespValue(simpleError("ERR unknown command 'HELLO'"), { protocolVersion: 2 }));
        } else if (name === 'PING') {
          socket.write(encodeRespValue(simpleString('PONG'), { protocolVersion: 2 }));
        } else {
          socket.write(encodeRespValue(simpleString('OK'), { protocolVersion: 2 }));
        }
      }
    });
    socket.on('end', () => socket.end());
  });
  fakeServer.listen(0, '127.0.0.1');
  await once(fakeServer, 'listening');
  const address = fakeServer.address();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  let client;
  try {
    client = await RedisProtocolClient.connect({
      host: '127.0.0.1',
      port: address.port,
      password: 'secret',
      clientName: 'legacy-client',
      database: 2,
    });
    assert.equal(client.protocolVersion, 2);
    assert.deepStrictEqual(await client.ping(), simpleString('PONG'));
    assert.deepStrictEqual(commands, ['HELLO', 'AUTH', 'CLIENT', 'SELECT', 'PING']);
  } finally {
    await client?.close();
    await closeFakeServer(fakeServer);
  }
});

test('client rejects RESP3-only replies after automatic RESP2 fallback', async () => {
  const fakeServer = createServer((socket) => {
    const decoder = new RespDecoder({ protocolVersion: 2 });
    socket.on('data', (chunk) => {
      for (const value of decoder.push(chunk)) {
        const args = commandArguments(value);
        const name = args[0]?.toString('ascii').toUpperCase();
        if (name === 'HELLO') {
          socket.write(encodeRespValue(simpleError("ERR unknown command 'HELLO'"), { protocolVersion: 2 }));
        } else if (name === 'PING') {
          socket.write(Buffer.from('_\r\n'));
        } else {
          socket.write(encodeRespValue(simpleString('OK'), { protocolVersion: 2 }));
        }
      }
    });
    socket.on('end', () => socket.end());
  });
  fakeServer.listen(0, '127.0.0.1');
  await once(fakeServer, 'listening');
  const address = fakeServer.address();
  assert.equal(typeof address, 'object');
  assert.notEqual(address, null);
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port: address.port });
    await assert.rejects(client.ping(), (error) => error.name === 'RespProtocolError');
  } finally {
    await client?.close();
    await closeFakeServer(fakeServer);
  }
});

test('client close blocks new commands and completes once the socket closes', async () => {
  const { server, port } = await startServer();
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    const closing = client.close();
    await assert.rejects(client.ping(), /not connected/);
    await closing;
  } finally {
    await server.close();
  }
});

test('client close waits for replies to commands in flight', async () => {
  const { server, port } = await startServer({
    execute: async () => {
      await new Promise((resolve) => setTimeout(resolve, 30));
      return simpleString('OK');
    },
  });
  const client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
  try {
    const reply = client.sendCommand(['SLOW']);
    const closing = client.close();
    assert.deepStrictEqual(await reply, simpleString('OK'));
    await closing;
  } finally {
    await client.close();
    await server.close();
  }
});

test('server accepts the empty line sent before the redis-cli pipe sentinel', async () => {
  const { server, port } = await startServer();
  const socket = createConnection({ host: '127.0.0.1', port });
  const chunks = [];
  try {
    await once(socket, 'connect');
    socket.on('data', (chunk) => chunks.push(chunk));
    socket.end(Buffer.concat([
      encodeCommand(['PING']), Buffer.from('\r\n'), encodeCommand(['ECHO', 'sentinel']),
    ]));
    await once(socket, 'close');
    assert.equal(Buffer.concat(chunks).toString(), '+PONG\r\n$8\r\nsentinel\r\n');
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('server does not execute pipelined commands after QUIT', async () => {
  const executed = [];
  const { server, port } = await startServer({
    execute: async ({ name }) => {
      executed.push(name);
      return simpleString('OK');
    },
  });
  const socket = createConnection({ host: '127.0.0.1', port });
  const decoder = new RespDecoder({ protocolVersion: 3 });
  const reply = new Promise((resolve) => {
    socket.on('data', (chunk) => {
      const [value] = decoder.push(chunk);
      if (value !== undefined) {
        resolve(value);
      }
    });
  });
  try {
    await once(socket, 'connect');
    const ended = once(socket, 'end');
    socket.write(Buffer.concat([encodeCommand(['QUIT']), encodeCommand(['SIDE_EFFECT'])]));
    assert.deepStrictEqual(await reply, simpleString('OK'));
    await ended;
    assert.deepStrictEqual(executed, []);
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('client validates decoder limits before opening a socket', async () => {
  await assert.rejects(
    RedisProtocolClient.connect({ decoderOptions: { maxBufferedBytes: 1 } }),
    RangeError,
  );
  await assert.rejects(
    RedisProtocolClient.connect({ connectionTimeoutMs: 2_147_483_648 }),
    RangeError,
  );
  await assert.rejects(
    RedisProtocolClient.connect({ maxQueuedBytes: 0 }),
    RangeError,
  );
});

test('client enforces pipeline and queued-byte limits before sending', async () => {
  const { server, port } = await startServer();
  let client;
  try {
    client = await RedisProtocolClient.connect({
      host: '127.0.0.1',
      port,
      maxPipelineBytes: 24,
      maxQueuedBytes: 32,
    });
    assert.throws(() => client.pipeline([['PING'], ['PING']]), RangeError);
    await assert.rejects(client.sendCommand(['ECHO', Buffer.alloc(20)]), RangeError);
    assert.deepStrictEqual(await client.ping(), simpleString('PONG'));
  } finally {
    await client?.close();
    await server.close();
  }
});

test('server validates decoder limits during construction', () => {
  assert.throws(() => new RedisProtocolServer({
    decoderOptions: { maxBufferedBytes: 1 },
    execute: async () => simpleString('OK'),
  }), RangeError);
});

test('server reports synchronous close hook errors', { timeout: 5000 }, async () => {
  let resolveHookError;
  const hookError = new Promise((resolve) => { resolveHookError = resolve; });
  const { server, port } = await startServer({
    onClose: () => { throw new Error('close hook failed'); },
    onError: (error) => {
      if (error.message === 'close hook failed') {
        resolveHookError(error);
      }
    },
  });
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    await client.close();
    assert.equal((await hookError).message, 'close hook failed');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('server.close waits for asynchronous client close hooks', async () => {
  let hookFinished = false;
  const { server, port } = await startServer({
    onClose: async () => {
      await new Promise((resolve) => setTimeout(resolve, 30));
      hookFinished = true;
    },
  });
  const client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
  try {
    await client.close();
    await server.close();
    assert.equal(hookFinished, true);
  } finally {
    await client.close();
    await server.close();
  }
});

test('callback server serializes pushes before command replies', async () => {
  const { server, port } = await startServer({
    execute: async ({ sendPush }) => {
      await sendPush(push([bulkString('notice'), bulkString('ready')]));
      return simpleString('OK');
    },
  });
  const client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
  const pushes = [];
  client.onPush((value) => pushes.push(value));
  try {
    assert.deepStrictEqual(await client.sendCommand(['NOTIFY']), simpleString('OK'));
    assert.equal(pushes.length, 1);
    assert.equal(pushes[0]?.kind, 'push');
  } finally {
    await client?.close();
    await server.close();
  }
});

test('callback server reserves top-level push frames for sendPush', async () => {
  const { server, port } = await startServer({
    execute: async () => push([bulkString('notice'), bulkString('ready')]),
  });
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    await assert.rejects(
      client.sendCommand(['NOTIFY']),
      (error) => error.name === 'RedisServerError' && error.message.includes('must be sent with sendPush'),
    );
  } finally {
    await client?.close();
    await server.close();
  }
});

test('callback server rejects attribute-wrapped pushes as command replies', async () => {
  const { server, port } = await startServer({
    execute: async () => attribute([], push([bulkString('notice')])) ,
  });
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    await assert.rejects(
      client.sendCommand(['NOTIFY']),
      (error) => error.name === 'RedisServerError' && error.message.includes('must be sent with sendPush'),
    );
  } finally {
    await client?.close();
    await server.close();
  }
});

test('an oversized push does not become a command reply', async () => {
  const { server, port } = await startServer({
    maxResponseBytes: 512,
    execute: async ({ sendPush }) => {
      await assert.rejects(sendPush(push([bulkString(Buffer.alloc(2048, 0x78))])), RespProtocolError);
      return simpleString('OK');
    },
  });
  let client;
  try {
    client = await RedisProtocolClient.connect({ host: '127.0.0.1', port });
    assert.deepStrictEqual(await client.sendCommand(['NOTIFY']), simpleString('OK'));
    assert.equal(client.isConnected, true);
  } finally {
    await client?.close();
    await server.close();
  }
});

test('server requires command arguments to use bulk strings', async () => {
  const { server, port } = await startServer();
  const socket = createConnection({ host: '127.0.0.1', port });
  try {
    await once(socket, 'connect');
    socket.write('*1\r\n+PING\r\n');
    const [chunk] = await once(socket, 'data');
    assert.equal(chunk.toString('ascii'), '-ERR Protocol error: command arguments must be bulk strings\r\n');
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('server accepts streamed RESP3 command arrays and bulk arguments', async () => {
  const { server, port } = await startServer({
    execute: async ({ name, args }) => name === 'ECHO' && args.length === 1
      ? bulkString(args[0])
      : simpleError('ERR unsupported command'),
  });
  const socket = createConnection({ host: '127.0.0.1', port });
  const decoder = new RespDecoder({ protocolVersion: 3 });
  const readValue = async () => {
    while (true) {
      const [chunk] = await once(socket, 'data');
      const [value] = decoder.push(chunk);
      if (value !== undefined) {
        return value;
      }
    }
  };
  try {
    await once(socket, 'connect');
    socket.write(encodeCommand(['HELLO', 3]));
    assert.equal((await readValue()).kind, 'map');
    socket.write(Buffer.from('*?\r\n$4\r\nECHO\r\n$?\r\n;2\r\nhe\r\n;3\r\nllo\r\n;0\r\n.\r\n'));
    assert.deepStrictEqual(await readValue(), bulkString('hello'));
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('server keeps fallback error replies within the configured output limit', async () => {
  const { server, port } = await startServer({
    maxResponseBytes: 8,
    execute: async () => bulkString(Buffer.alloc(32, 0x61)),
  });
  const socket = createConnection({ host: '127.0.0.1', port });
  try {
    await once(socket, 'connect');
    socket.write(encodeCommand(['LARGE']));
    const [chunk] = await once(socket, 'data');
    assert.equal(chunk.toString('ascii'), '-ERR\r\n');
    assert.ok(chunk.length <= 8);
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('a reply one collection too deep leaves the rest of the pipeline usable', async () => {
  let deepest = array([]);
  for (let level = 1; level < 128; level++) deepest = array([deepest]);
  const { server, port } = await startServer({
    execute: ({ name }) => name === 'DEEP' ? deepest : array([deepest]),
  });
  try {
    for (const protocolVersion of [2, 3]) {
      const client = await RedisProtocolClient.connect({ port, protocolVersion });
      try {
        const [valid, invalid, ping] = await client.pipeline([['DEEP'], ['DEEPER'], ['PING']]);
        assert.deepEqual(valid, deepest);
        assert.ok(invalid instanceof RedisServerError);
        assert.deepEqual(ping, simpleString('PONG'));
        assert.deepEqual(await client.ping('next'), bulkString('next'));
      } finally {
        await client.close();
      }
    }
  } finally {
    await server.close();
  }
});

function commandArguments(value) {
  assert.equal(value.kind, 'array');
  return value.items.map((item) => {
    assert.equal(item.kind, 'bulk-string');
    return item.value;
  });
}

function closeFakeServer(server) {
  if (!server.listening) {
    return Promise.resolve();
  }
  return new Promise((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
}
