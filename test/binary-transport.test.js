import assert from 'node:assert/strict';
import test from 'node:test';
import {
  RespDecoder, RespProtocolError, RespUnexpectedEofError,
  array, bulkError, bulkString, encodeRespValue, integer, streamedBulkString, verbatimString,
} from '../dist/index.js';

const payload = Buffer.alloc(65_537, Buffer.from([0x00, 0xff, 0x0d, 0x0a, 0x24, 0xf0, 0x9f]));
const trailer = integer(9_007_199_254_740_993n);

test('large binary fields cross queue windows and release sliced Uint8Array input after each push', () => {
  for (const field of [
    bulkString(payload), bulkError(payload), verbatimString('bin', payload),
    streamedBulkString([payload, payload.subarray(11, 500)]),
  ]) {
    const frame = array([field, trailer]);
    const encoded = encodeRespValue(frame);
    const input = Buffer.concat([encoded, encodeRespValue(trailer)]);
    for (const split of [0, 10, 4096, payload.length, encoded.length - 1]) {
      const decoder = new RespDecoder({ maxBufferedBytes: 17, maxFrameBytes: encoded.length });
      const output = [];
      for (const piece of [input.subarray(0, split), input.subarray(split)]) {
        const scratch = new Uint8Array(piece.length + 18).fill(0x3f);
        const view = scratch.subarray(9, scratch.length - 9);
        view.set(piece);
        decoder.push(view, output);
        scratch.fill(0);
      }
      decoder.finish();
      assert.deepEqual(output, [frame, trailer]);
    }
    const limited = new RespDecoder({ maxBufferedBytes: 17, maxFrameBytes: encoded.length - 1 });
    assert.throws(() => limited.push(input), RespProtocolError);
  }
});

test('a direct payload still needs its own CRLF and respects the declared length', () => {
  for (const prefix of ['$65537\r\n', '$?\r\n;65537\r\n']) {
    const input = Buffer.concat([Buffer.from(prefix), payload, Buffer.from('\r')]);
    const decoder = new RespDecoder({ maxBufferedBytes: 2 });
    assert.deepEqual(decoder.push(input), []);
    assert.equal(decoder.bufferedBytes, 1);
    assert.throws(() => decoder.push(Buffer.from('+OK\r\n')), RespProtocolError);

    const partial = new RespDecoder({ maxBufferedBytes: 2 });
    assert.deepEqual(partial.push(input.subarray(0, -2)), []);
    assert.throws(() => partial.finish(), RespUnexpectedEofError);

    const limited = new RespDecoder({ maxBufferedBytes: 2, maxBulkStringBytes: payload.length - 1 });
    assert.throws(() => limited.push(input), RespProtocolError);
  }
});
