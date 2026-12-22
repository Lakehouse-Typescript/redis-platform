import assert from 'node:assert/strict';
import test from 'node:test';
import { RedisProtocolClient, RedisProtocolServer, RedisServerError, simpleError } from '../dist/index.js';

test('large pipelines preserve errors and subsequent replies', { timeout: 60_000 }, async () => {
  const server = new RedisProtocolServer({
    host: '127.0.0.1', port: 0,
    execute: () => simpleError('ERR expected failure'),
  });
  const address = await server.listen();
  const client = await RedisProtocolClient.connect({ host: '127.0.0.1', port: address.port,
    maxPendingCommands: 160_000 });
  try {
    const commands = Array(150_000).fill(['PING']);
    commands[75_000] = ['FAIL'];
    const replies = await client.pipeline(commands);
    assert.equal(replies.length, commands.length);
    assert.equal(replies[74_999].kind, 'simple-string');
    assert.ok(replies[75_000] instanceof RedisServerError);
    assert.equal(replies[75_001].kind, 'simple-string');
    assert.equal(client.pendingCommandCount, 0);
  } finally {
    await client.close();
    await server.close();
  }
});
