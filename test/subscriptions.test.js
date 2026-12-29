import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:net';
import test from 'node:test';
import { RedisProtocolClient, RespDecoder, simpleString } from '../dist/index.js';

const bulk = (text) => `$${text.length}\r\n${text}\r\n`;

/** Starts a scripted peer that tracks subscriptions and counts them the way Redis does. */
async function startPubSubPeer(initialVersion) {
  let protocolVersion = initialVersion;
  const names = { '': new Set(), P: new Set(), S: new Set() };
  const frame = (kind, name, last) =>
    `${protocolVersion === 3 ? '>' : '*'}3\r\n${bulk(kind)}${name === null ? '$-1\r\n' : bulk(name)}${last}`;
  const server = createServer((socket) => {
    const decoder = new RespDecoder();
    socket.on('error', () => undefined);
    socket.on('data', (chunk) => {
      for (const { items } of decoder.push(chunk)) {
        const [name, ...args] = items.map((item) => item.value.toString());
        const match = /^([PS]?)(UN)?SUBSCRIBE$/.exec(name);
        if (match !== null) {
          const [, scope, removes] = match;
          const count = () => scope === 'S' ? names.S.size : names[''].size + names.P.size;
          const targets = args.length > 0 ? args : names[scope].size > 0 ? [...names[scope]] : [null];
          for (const target of targets) {
            if (removes) names[scope].delete(target);
            else names[scope].add(target);
            socket.write(frame(name.toLowerCase(), target, `:${count()}\r\n`));
          }
        } else if (name === 'HELLO' && protocolVersion === 2 && names[''].size > 0) {
          socket.write(`${frame('message', [...names['']][0], bulk('hi'))}-ERR subscribed\r\n`);
        } else if (name === 'HELLO') {
          socket.write(protocolVersion === 3 ? '%1\r\n+proto\r\n:3\r\n' : '*2\r\n+proto\r\n:2\r\n');
        } else if (name === 'PUBLISH-TO-SELF') {
          socket.write(`${frame('message', args[0], bulk('hi'))}+OK\r\n`);
        } else if (name === 'RESET') {
          for (const set of Object.values(names)) set.clear();
          protocolVersion = 2;
          socket.write('+RESET\r\n');
        } else {
          socket.write('+PONG\r\n');
        }
      }
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  return { server, port: server.address().port };
}

test('a RESP2 message before a HELLO error stays out of the reply queue', { timeout: 10_000 }, async () => {
  const { server, port } = await startPubSubPeer(2);
  const pushes = [];
  const client = await RedisProtocolClient.connect({
    port, protocolVersion: 2, onPush: (value) => pushes.push(value.items[0].value.toString()),
  });
  try {
    await client.sendCommand(['SUBSCRIBE', 'news']);
    await assert.rejects(client.sendCommand(['HELLO', 3]), { code: 'ERR', message: 'ERR subscribed' });
    assert.deepEqual(pushes, ['subscribe', 'message']);
    assert.equal(client.protocolVersion, 2);
    await client.sendCommand(['UNSUBSCRIBE']);
    assert.deepEqual(await client.ping(), simpleString('PONG'));
  } finally {
    client.destroy();
    server.close();
  }
});

for (const protocolVersion of [2, 3]) {
  test(`RESP${protocolVersion} subscription state follows each scope`, { timeout: 10_000 }, async () => {
    const { server, port } = await startPubSubPeer(protocolVersion);
    const pushes = [];
    const client = await RedisProtocolClient.connect({
      port, protocolVersion, onPush: (value) => pushes.push(value.items[0].value.toString()),
    });
    try {
      await client.sendCommand(['SUBSCRIBE', 'a', 'b']);
      await client.sendCommand(['PSUBSCRIBE', 'p*']);
      await client.sendCommand(['SSUBSCRIBE', 's']);

      // A shard count of zero says nothing about the remaining channels.
      await client.sendCommand(['SUNSUBSCRIBE', 's']);
      pushes.length = 0;
      assert.deepEqual(await client.sendCommand(['PUBLISH-TO-SELF', 'a']), simpleString('OK'));
      assert.deepEqual(pushes, ['message']);

      // The remaining pattern keeps the reported count above zero.
      const removed = await client.sendCommand(['UNSUBSCRIBE']);
      assert.equal(removed.items.length, 2);
      assert.deepEqual(await client.ping(), simpleString('PONG'));

      assert.equal((await client.sendCommand(['UNSUBSCRIBE'])).items.length, 1);
      assert.equal((await client.sendCommand(['PUNSUBSCRIBE'])).items.length, 1);

      await client.sendCommand(['SUBSCRIBE', 'a']);
      await client.sendCommand(['RESET']);
      assert.equal(client.protocolVersion, 2);
      assert.equal(client.serverInfo, undefined);
      assert.equal((await client.sendCommand(['UNSUBSCRIBE'])).items.length, 1);
      assert.deepEqual(await client.ping(), simpleString('PONG'));
    } finally {
      client.destroy();
      server.close();
    }
  });
}
