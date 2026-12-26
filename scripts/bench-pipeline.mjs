// npm run build && node --expose-gc scripts/bench-pipeline.mjs
import assert from 'node:assert/strict';
import { RedisProtocolClient, RedisProtocolServer, simpleError } from '../dist/index.js';

const count = 150_000;
const commands = Array.from({ length: count }, (_, index) => ['ECHO', `key:${index}`]);
const server = new RedisProtocolServer({
  host: '127.0.0.1', port: 0,
  execute: () => simpleError('ERR unexpected command'),
});
const { port } = await server.listen();
let client;
try {
  client = await RedisProtocolClient.connect({ port, maxPendingCommands: count });
  for (let round = 0; round < 4; round += 1) await client.pipeline(commands.slice(0, 2000));
  global.gc?.();
  const heap = process.memoryUsage().heapUsed;
  const cpu = process.cpuUsage();
  const start = performance.now();
  const pending = client.pipeline(commands);
  const enqueueMs = performance.now() - start;
  // Snapshot before the first reply. This includes temporary allocations still awaiting GC.
  const enqueueHeapMiB = (process.memoryUsage().heapUsed - heap) / 1024 ** 2;
  const replies = await pending;
  const elapsedMs = performance.now() - start;
  const { user, system } = process.cpuUsage(cpu);

  assert.equal(client.pendingCommandCount, 0);
  assert.equal(replies.length, count);
  for (let index = 0; index < count; index += 1) {
    assert.equal(replies[index].value.toString(), commands[index][1]);
  }
  console.log(JSON.stringify({ count, enqueueMs, enqueueHeapMiB, elapsedMs, cpuMs: (user + system) / 1000 }));
} finally {
  client?.destroy();
  await server.close();
}
