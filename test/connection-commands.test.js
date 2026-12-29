import assert from 'node:assert/strict';
import test from 'node:test';
import {
  RedisProtocolClient, RedisProtocolServer, RedisServerError,
  bulkString, encodeRespValue, integer, nullBulkString, nullValue, simpleString,
} from '../dist/index.js';

async function connect(t, { mode, protocolVersion = 3, execute, maxResponseBytes } = {}) {
  const server = new RedisProtocolServer({
    port: 0, mode, maxResponseBytes, execute: execute ?? (({ session }) => integer(session.database)),
  });
  const { port } = await server.listen();
  t.after(() => server.close());
  const client = await RedisProtocolClient.connect({ port, protocolVersion, clientName: 'worker' });
  t.after(() => client.close());
  return client;
}

test('a failed SELECT leaves subsequent commands in the previous database', async (t) => {
  const client = await connect(t);
  const invalid = ['01', '00', '-0', '+1', '2 ', '1\n', '1.0', '', -1, 2147483648, 9223372036854775808n];
  const replies = await client.pipeline([
    ['SELECT', 7],
    ...invalid.flatMap((database) => [['SELECT', database], ['DB']]),
    ['SELECT', 0], ['DB'],
  ]);
  assert.deepEqual(replies[0], simpleString('OK'));
  for (const [i, database] of invalid.entries()) {
    assert.ok(replies[2 * i + 1] instanceof RedisServerError, String(database));
    assert.deepEqual(replies[2 * i + 2], integer(7));
  }
  assert.deepEqual(replies.slice(-2), [simpleString('OK'), integer(0)]);
});

test('cluster connections keep database zero throughout a pipeline', async (t) => {
  const client = await connect(t, { mode: 'cluster' });
  const [zero, other, database, ping] = await client.pipeline([
    ['SELECT', 0], ['SELECT', 4], ['DB'], ['PING'],
  ]);
  assert.deepEqual(zero, simpleString('OK'));
  assert.ok(other instanceof RedisServerError);
  assert.match(other.message, /cluster mode/);
  assert.deepEqual(database, integer(0));
  assert.deepEqual(ping, simpleString('PONG'));
});

for (const protocolVersion of [2, 3]) {
  test(`RESP${protocolVersion} validates client names before applying HELLO and CLIENT SETNAME`, async (t) => {
    const sessions = [];
    const client = await connect(t, {
      protocolVersion,
      execute: ({ session }) => {
        sessions.push(session);
        return integer(session.protocolVersion);
      },
    });
    const other = protocolVersion === 2 ? 3 : 2;
    const handshake = client.serverInfo;
    for (const name of ['bad input', 'line\nfeed', '\t', 'café', Buffer.from([127]), Buffer.from([255])]) {
      const [set, hello, current, version] = await client.pipeline([
        ['CLIENT', 'SETNAME', name], ['HELLO', other, 'SETNAME', name], ['CLIENT', 'GETNAME'], ['STATE'],
      ]);
      assert.ok(set instanceof RedisServerError);
      assert.ok(hello instanceof RedisServerError);
      assert.deepEqual(current, bulkString('worker'));
      assert.deepEqual(version, integer(protocolVersion));
      assert.equal(client.protocolVersion, protocolVersion);
      assert.equal(client.serverInfo, handshake);
    }
    assert.ok(sessions.every((session) => session.clientName === 'worker'));

    const [clear, empty, , set, name, hello, after, version] = await client.pipeline([
      ['CLIENT', 'SETNAME', ''], ['CLIENT', 'GETNAME'], ['STATE'],
      ['CLIENT', 'SETNAME', '!worker~'], ['CLIENT', 'GETNAME'],
      ['HELLO', other, 'SETNAME', ''], ['CLIENT', 'GETNAME'], ['STATE'],
    ]);
    assert.deepEqual(clear, simpleString('OK'));
    assert.deepEqual(empty, protocolVersion === 2 ? nullBulkString() : nullValue());
    assert.deepEqual(set, simpleString('OK'));
    assert.deepEqual(name, bulkString('!worker~'));
    assert.equal(hello.kind, other === 3 ? 'map' : 'array');
    assert.deepEqual(after, other === 2 ? nullBulkString() : nullValue());
    assert.deepEqual(version, integer(other));
    assert.equal(client.protocolVersion, other);
    assert.equal(client.serverInfo, hello);
    assert.ok(sessions.slice(-2).every((session) => !Object.hasOwn(session, 'clientName')));
  });
}

test('HELLO distinguishes signed 64-bit versions from invalid input and keeps the last successful reply', async (t) => {
  const client = await connect(t);
  const [hello, padded, negative, largest, overflow, pong] = await client.pipeline([
    ['HELLO', 2], ['HELLO', '03'], ['HELLO', -9223372036854775808n],
    ['HELLO', 9223372036854775807n], ['HELLO', 9223372036854775808n], ['PING'],
  ]);
  assert.equal(hello.kind, 'array');
  assert.deepEqual([padded, negative, largest, overflow].map((r) => r.code), ['ERR', 'NOPROTO', 'NOPROTO', 'ERR']);
  assert.equal(client.protocolVersion, 2);
  assert.equal(client.serverInfo, hello);
  assert.deepEqual(pong, simpleString('PONG'));
  const renamed = await client.sendCommand(['HELLO', 3, 'SETNAME', 'one', 'setname', 'two']);
  assert.equal(client.serverInfo, renamed);
  assert.deepEqual(await client.sendCommand(['CLIENT', 'GETNAME']), bulkString('two'));
});

test('a HELLO that exceeds the reply budget keeps the existing protocol and name', async (t) => {
  // The RESP2 array header has two count digits, while the RESP3 map has one.
  const sample = await connect(t);
  const maxResponseBytes = encodeRespValue(sample.serverInfo).length;
  const client = await connect(t, {
    maxResponseBytes,
    execute: ({ session }) => integer(session.protocolVersion),
  });
  const handshake = client.serverInfo;
  const [hello, version, name, ping] = await client.pipeline([
    ['HELLO', 2, 'SETNAME', 'changed'], ['STATE'], ['CLIENT', 'GETNAME'], ['PING'],
  ]);
  assert.ok(hello instanceof RedisServerError);
  assert.deepEqual(version, integer(3));
  assert.deepEqual(name, bulkString('worker'));
  assert.deepEqual(ping, simpleString('PONG'));
  assert.equal(client.protocolVersion, 3);
  assert.equal(client.serverInfo, handshake);
});

test('invalid built-in CLIENT commands stay out of the application callback', async (t) => {
  const calls = [];
  const client = await connect(t, {
    execute: ({ args }) => {
      calls.push(args[0]?.toString());
      return simpleString('custom');
    },
  });
  const replies = await client.pipeline([
    ['CLIENT'], ['CLIENT', 'ID', 'extra'], ['CLIENT', 'GETNAME', 'extra'], ['CLIENT', 'SETNAME'],
    ['CLIENT', 'custom'], ['CLIENT', 'ID'], ['CLIENT', 'GETNAME'],
  ]);
  assert.deepEqual(calls, ['custom']);
  assert.ok(replies.slice(0, 4).every((r) => r instanceof RedisServerError));
  assert.deepEqual(replies.slice(4), [simpleString('custom'), integer(1), bulkString('worker')]);
});
