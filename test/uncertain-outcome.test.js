import assert from 'node:assert/strict';
import test from 'node:test';
import { RedisProtocolClient, RedisProtocolServer, integer, simpleError } from '../dist/index.js';

test('retrying a committed mutation after a lost reply returns the original receipt', { timeout: 10000 }, async () => {
  const receipts = new Map();
  let balance = 0n;
  const controller = new AbortController();
  const server = new RedisProtocolServer({
    host: '127.0.0.1', port: 0,
    execute: ({ args }) => {
      const id = args[0].toString('hex');
      const amount = BigInt(args[1].toString());
      const prior = receipts.get(id);
      if (prior) return prior.amount === amount ? integer(prior.balance) : simpleError('ERR operation conflict');
      balance += amount;
      receipts.set(id, { amount, balance });
      controller.abort();
      return integer(balance);
    },
  });
  const { port } = await server.listen();
  const clients = [];
  try {
    const first = await RedisProtocolClient.connect({ port, host: '127.0.0.1' });
    clients.push(first);
    const command = ['CREDIT', 'payment-42', '10'];
    await assert.rejects(first.sendCommand(command, { signal: controller.signal }), { name: 'AbortError' });
    const retry = await RedisProtocolClient.connect({ port, host: '127.0.0.1' });
    clients.push(retry);
    assert.deepEqual(await retry.sendCommand(command), integer(10n));
    await assert.rejects(retry.sendCommand(['CREDIT', 'payment-42', '20']), /operation conflict/);
    assert.equal(balance, 10n);
  } finally {
    for (const client of clients) client.destroy();
    await server.close();
  }
});
