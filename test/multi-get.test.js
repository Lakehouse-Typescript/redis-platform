import assert from 'node:assert/strict';
import test from 'node:test';
import {
  RedisProtocolClient, RedisProtocolServer, RedisServerError, RespDecoder, RespProtocolError,
  array, attribute, bulkString, integer, nullBulkString, nullValue, simpleError, streamedBulkString,
} from '../dist/index.js';

async function withClient(version, execute, run, options = {}) {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute });
  const { port } = await server.listen();
  let client;
  try {
    client = await RedisProtocolClient.connect({ port, protocolVersion: version, ...options });
    await run(client);
  } finally {
    await client?.close();
    await server.close();
  }
}

for (const protocol of [2, 3]) {
  test(`RESP${protocol} multi-get preserves bytes, misses, empty values, duplicate positions and wide keys`, async () => {
    const calls = [];
    const hash = Buffer.of(0, 255);
    const keys = [new Uint8Array([128, 0]), 9007199254740993n, '東京', Buffer.of(128, 0)];
    const bytes = Buffer.from([0, 128, 0xff, 13, 10]);
    const missing = protocol === 2 ? nullBulkString() : nullValue();
    const expected = [bytes, null, Buffer.alloc(0), bytes];
    await withClient(protocol, ({ name, args }) => {
      calls.push([name, args]);
      return array([bulkString(bytes), missing, bulkString(''), bulkString(bytes)]);
    }, async client => {
      assert.deepEqual(await client.mGetBuffers([]), []);
      assert.deepEqual(await client.hmGetBuffers(hash, []), []);
      const result = await client.mGetBuffers(keys);
      assert.deepEqual(result, expected);
      result[0].fill(1);
      assert.deepEqual(result[3], bytes);
      assert.deepEqual(await client.hmGetBuffers(hash, keys), expected);
      const encoded = [Buffer.of(128, 0), Buffer.from('9007199254740993'), Buffer.from('東京'), Buffer.of(128, 0)];
      assert.deepEqual(calls, [['MGET', encoded], ['HMGET', [hash, ...encoded]]]);
      assert.equal(client.pendingCommandCount, 0);
    });
  });

  test(`RESP${protocol} nulls decode identically across split points, byte limits and pipelined frames`, () => {
    const marker = protocol === 2 ? '$-1\r\n' : '_\r\n';
    const frame = Buffer.from('*4\r\n' + marker + '$0\r\n\r\n' + marker + '$1\r\nx\r\n:4\r\n');
    const miss = protocol === 2 ? nullBulkString() : nullValue();
    const expected = [array([miss, bulkString(''), miss, bulkString('x')]), integer(4n)];
    for (let i = 0; i <= frame.length; ++i) {
      const decoder = new RespDecoder({ protocolVersion: protocol });
      const output = decoder.push(frame.subarray(0, i));
      decoder.push(frame.subarray(i), output);
      decoder.finish();
      assert.deepEqual(output, expected);
    }
    const limited = options => new RespDecoder({ protocolVersion: protocol, ...options });
    assert.throws(() => limited({ maxFrameBytes: frame.length - 5 }).push(frame), RespProtocolError);
    assert.throws(() => limited({ maxTotalAggregateElements: 3 }).push(frame), RespProtocolError);
    assert.throws(() => limited({}).push(Buffer.from(protocol === 2 ? '$-2\r\n' : '_x\r\n')), RespProtocolError);
    if (protocol === 2) {
      assert.throws(() => limited({ maxLineBytes: 1 }).push(Buffer.from(marker)), RespProtocolError);
      assert.throws(() => limited({}).push(Buffer.from('_\r\n')), RespProtocolError);
    }
  });
}

test('multi-get unwraps RESP3 attributes and streamed payloads', async () => {
  const reply = attribute([], array([
    attribute([[bulkString('index'), integer(1n)]], streamedBulkString([Buffer.of(255), Buffer.of(0)])),
    attribute([], nullValue()),
  ], true));
  await withClient(3, () => reply, async client => {
    assert.deepEqual(await client.mGetBuffers(['a', 'b']), [Buffer.of(255, 0), null]);
  });
});

test('bad reply shapes and command errors preserve alignment for later requests', async () => {
  const replies = [array([]), array([integer(2)]), bulkString('bad'), simpleError('WRONGTYPE not a hash'), array([bulkString('ok')])];
  await withClient(3, () => replies.shift(), async client => {
    const requests = replies.map(() => client.hmGetBuffers('key', ['field']));
    const results = await Promise.allSettled(requests);
    for (const result of results.slice(0, 3)) { assert.ok(result.reason instanceof RespProtocolError); }
    assert.ok(results[3].reason instanceof RedisServerError);
    assert.equal(results[3].reason.code, 'WRONGTYPE');
    assert.deepEqual(results[4].value, [Buffer.from('ok')]);
    assert.equal(client.pendingCommandCount, 0);
  });
});

test('an aborted request occupies no pending slots and an oversized command sends no fields', async () => {
  let calls = 0;
  await withClient(3, () => { calls++; return array([nullValue()]); }, async client => {
    const error = new Error('cancelled');
    await assert.rejects(client.mGetBuffers(['a'], { signal: AbortSignal.abort(error) }), e => e === error);
    await assert.rejects(client.hmGetBuffers('h', [Buffer.alloc(200)]), RespProtocolError);
    assert.equal(calls, 0);
    assert.deepEqual(await client.hmGetBuffers('h', ['a']), [null]);
    assert.equal(calls, 1);
  }, { maxCommandBytes: 100 });
});
