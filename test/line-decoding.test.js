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
