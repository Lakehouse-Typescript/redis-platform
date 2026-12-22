import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createConnection } from 'node:net';
import test from 'node:test';
import {
  bulkString, encodeCommand, push, RedisProtocolServer, RespDecoder,
  simpleString,
} from '../dist/index.js';

async function startServer(execute) {
  const server = new RedisProtocolServer({ host: '127.0.0.1', port: 0, execute });
  const address = await server.listen();
  const socket = createConnection({ host: '127.0.0.1', port: address.port });
  await once(socket, 'connect');
  return { server, socket };
}

test('pipelined replies remain ordered across pushes and a half-close', async () => {
  const { server, socket } = await startServer(async ({ name, args, sendPush }) => {
    if (name === 'NOTICE') {
      await sendPush(push([bulkString('notice'), bulkString('ready')]));
      return simpleString('OK');
    }
    return bulkString(args[0]);
  });
  const decoder = new RespDecoder({ protocolVersion: 3 });
  const replies = [];
  socket.on('data', (chunk) => replies.push(...decoder.push(chunk)));
  try {
    const ended = once(socket, 'end', { signal: AbortSignal.timeout(5000) });
    const commands = [encodeCommand(['HELLO', '3'])];
    for (let index = 0; index < 300; index += 1) {
      commands.push(encodeCommand(['ECHOX', String(index)]));
    }
    commands.push(encodeCommand(['NOTICE']));
    commands.push(encodeCommand(['ECHOX', Buffer.alloc(100_000, 0x78)]));
    socket.end(Buffer.concat(commands));
    await ended;
    decoder.finish();
    assert.equal(replies.shift()?.kind, 'map');
    assert.deepEqual(replies.splice(0, 300),
      Array.from({ length: 300 }, (_, index) => bulkString(String(index))));
    assert.deepEqual(replies, [
      push([bulkString('notice'), bulkString('ready')]),
      simpleString('OK'), bulkString(Buffer.alloc(100_000, 0x78)),
    ]);
  } finally {
    socket.destroy();
    await server.close();
  }
});

test('replies flush while a later command is waiting', async () => {
  let release;
  const waiting = new Promise((resolve) => { release = resolve; });
  const { server, socket } = await startServer(async () => {
    await waiting;
    return simpleString('DONE');
  });
  try {
    const first = once(socket, 'data', { signal: AbortSignal.timeout(5000) });
    socket.write(Buffer.concat([encodeCommand(['PING']), encodeCommand(['WAIT'])]));
    const [chunk] = await first;
    assert.deepEqual(new RespDecoder().push(chunk), [simpleString('PONG')]);
    const second = once(socket, 'data', { signal: AbortSignal.timeout(5000) });
    release();
    const [reply] = await second;
    assert.deepEqual(new RespDecoder().push(reply), [simpleString('DONE')]);
  } finally {
    release();
    socket.destroy();
    await server.close();
  }
});
