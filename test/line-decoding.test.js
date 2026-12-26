import assert from 'node:assert/strict';
import test from 'node:test';
import { RespDecoder, RespProtocolError } from '../dist/index.js';

test('complete and fragmented lines enforce the same byte limit', () => {
  for (const fragments of [['+1234\r\n'], ['+12', '34\r', '\n']]) {
    const decoder = new RespDecoder({ maxLineBytes: 4 });
    const values = fragments.flatMap((part) => decoder.push(Buffer.from(part)));
    decoder.finish();
    assert.equal(values[0].value.toString(), '1234');
  }
  for (const fragments of [['+12345\r\n'], ['+123', '45\r\n']]) {
    const decoder = new RespDecoder({ maxLineBytes: 4 });
    assert.throws(() => fragments.forEach((part) => decoder.push(Buffer.from(part))), RespProtocolError);
  }
});

test('decoded lines do not alias the input buffer', () => {
  const input = Buffer.from('+hello\r\n');
  const [value] = new RespDecoder().push(input);
  input.fill(0);
  assert.equal(value.value.toString(), 'hello');
});

test('fragmented lines own their bytes and leave following replies intact at every split', () => {
  const payload = Buffer.alloc(129, 0xff);
  const wire = Buffer.concat([Buffer.from('-'), payload, Buffer.from('\r\n+OK\r\n')]);
  for (let split = 0; split <= wire.length; split++) {
    const decoder = new RespDecoder({ maxLineBytes: payload.length });
    const input = Buffer.from(wire);
    const replies = decoder.push(input.subarray(0, split));
    input.fill(0, 0, split);
    decoder.push(input.subarray(split), replies);
    input.fill(0);
    decoder.finish();
    assert.deepEqual(replies, [
      { kind: 'simple-error', value: payload },
      { kind: 'simple-string', value: Buffer.from('OK') },
    ]);
  }
});

test('fragmented lines reject invalid delimiters and excess bytes before completion', () => {
  for (const suffix of ['\n', '\rX', 'x']) {
    const decoder = new RespDecoder({ maxLineBytes: 128 });
    decoder.push(Buffer.from('+' + 'a'.repeat(64)));
    assert.throws(() => decoder.push(Buffer.from('b'.repeat(64) + suffix)), RespProtocolError);
  }
  const decoder = new RespDecoder();
  decoder.push(Buffer.from('+hello\r'));
  assert.throws(() => decoder.push(Buffer.from('X')), RespProtocolError);
});
