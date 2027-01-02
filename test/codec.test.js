import assert from 'node:assert/strict';
import test from 'node:test';
import {
  RespDecoder,
  RespProtocolError,
  RespUnexpectedEofError,
  array,
  attribute,
  bigNumber,
  boolean,
  bulkError,
  bulkString,
  command,
  decodeRespValue,
  decodeRespValues,
  double,
  encodeCommand,
  encodePipeline,
  encodeRespValue,
  integer,
  map,
  nullArray,
  nullBulkString,
  nullValue,
  push,
  set,
  simpleError,
  simpleString,
  streamedBulkString,
  verbatimString,
} from '../dist/index.js';

test('pipelines and command values agree on byte slices, UTF-8, numeric values, and bounds', () => {
  const bytes = Uint8Array.of(7, 0, 255, 9);
  const commands = [['SET', 'clé', bytes.subarray(1, 3)], ['INCRBY', 'id', 9007199254740993n], ['ZADD', 'z', 1.25, 'π']];
  const expected = Buffer.concat(commands.map((args) => encodeCommand(args)));
  const encoded = encodePipeline(commands, { maxOutputBytes: expected.length, maxAggregateElements: 4 });
  assert.deepEqual(encoded, expected);
  assert.deepEqual(decodeRespValues(encoded), commands.map(command));
  bytes.fill(42);
  assert.deepEqual(encoded, expected);
  assert.deepEqual(encodePipeline([]), Buffer.alloc(0));
  assert.throws(() => encodePipeline([['PING'], []]), TypeError);
  assert.throws(() => encodePipeline(commands, { maxOutputBytes: expected.length - 1 }), RespProtocolError);
  assert.throws(() => encodePipeline(commands, { maxAggregateElements: 3 }), RespProtocolError);
  assert.throws(() => command(['SET', 'k', Infinity]), TypeError);
  assert.throws(() => encodePipeline([['SET', 'k', NaN]]), TypeError);
});

test('optionally skips empty lines between commands across chunks', () => {
  const decoder = new RespDecoder({ allowEmptyLines: true });
  assert.deepEqual(decoder.push(Buffer.from('\r')), []);
  assert.deepEqual(decoder.push(Buffer.from('\n*1\r\n$4\r\nPING\r')), []);
  assert.deepEqual(decoder.push(Buffer.from('\n\r\n+OK\r\n')), [array([bulkString('PING')]), simpleString('OK')]);
  decoder.finish();
  assert.throws(() => decodeRespValue(Buffer.from('\r\n+OK\r\n')), RespProtocolError);
  const truncated = new RespDecoder({ allowEmptyLines: true });
  truncated.push(Buffer.from('\r'));
  assert.throws(() => truncated.finish(), RespUnexpectedEofError);
  assert.throws(() => new RespDecoder({ allowEmptyLines: true }).push(Buffer.from('\rX')), RespProtocolError);
});

test('RESP2 values preserve binary payloads and legacy null forms', () => {
  const values = [
    simpleString('OK'),
    simpleError('ERR wrong type'),
    integer(-(1n << 63n)),
    bulkString(Buffer.from([0x00, 0x0d, 0x0a, 0xff])),
    nullBulkString(),
    array([bulkString('key'), bulkString('value')]),
    nullArray(),
  ];

  for (const value of values) {
    const encoded = encodeRespValue(value, { protocolVersion: 2 });
    assert.deepStrictEqual(decodeRespValue(encoded, { protocolVersion: 2 }), value);
  }
});

test('RESP3 data types encode and decode recursively', () => {
  const values = [
    nullValue(),
    boolean(false),
    double(Number.POSITIVE_INFINITY),
    double(Number.NEGATIVE_INFINITY),
    double(Number.NaN),
    double(-0),
    bigNumber('1234567890123456789012345678901234567890'),
    bulkError(Buffer.from('ERR\r\nmessage')),
    verbatimString('txt', Buffer.from('binary\0text')),
    map([[simpleString('answer'), integer(42n)], [bulkString('dup'), bulkString('first')], [bulkString('dup'), bulkString('second')]]),
    attribute([[simpleString('ttl'), integer(5n)]], array([simpleString('payload')])),
    set([bulkString('a'), bulkString('b')]),
    push([bulkString('message'), bulkString('channel'), bulkString('payload')]),
    streamedBulkString([Buffer.from('hello '), Buffer.from('world')]),
    array([integer(1n), integer(2n)], true),
    map([[simpleString('a'), integer(1n)], [simpleString('b'), integer(2n)]], true),
    set([integer(3n), integer(4n)], true),
  ];

  for (const value of values) {
    assert.deepStrictEqual(decodeRespValue(encodeRespValue(value)), value);
  }
});

test('RESP pushes are top-level values, with attributes allowed around them', () => {
  const value = push([bulkString('notice')]);
  const attributed = attribute([[simpleString('source'), simpleString('server')]], value);
  assert.deepStrictEqual(decodeRespValue(encodeRespValue(attributed)), attributed);
  assert.throws(() => encodeRespValue(array([value])), RespProtocolError);
  assert.throws(() => decodeRespValue(Buffer.from('*1\r\n>1\r\n$6\r\nnotice\r\n')), RespProtocolError);
});

test('incremental decoder accepts every byte boundary and multiple frames', () => {
  const first = attribute([[simpleString('source'), simpleString('server')]], map([
    [bulkString('bytes'), bulkString(Buffer.from([0, 1, 2, 255]))],
  ]));
  const second = push([simpleString('invalidate'), array([bulkString('key')])]);
  const wire = Buffer.concat([encodeRespValue(first), encodeRespValue(second), encodeRespValue(integer(9n))]);
  const decoder = new RespDecoder();
  const values = [];

  for (const byte of wire) {
    values.push(...decoder.push(Buffer.from([byte])));
  }
  decoder.finish();

  assert.deepStrictEqual(values, [first, second, integer(9n)]);
});

test('decoder accepts tiny transport chunks without requiring a large input buffer', () => {
  const bulk = bulkString(Buffer.alloc(300, 0xa5));
  const streamed = streamedBulkString([Buffer.alloc(70, 0x61), Buffer.alloc(80, 0x62)]);
  const wire = Buffer.concat([encodeRespValue(bulk), encodeRespValue(streamed)]);
  const decoder = new RespDecoder({
    maxBulkStringBytes: 512,
    maxLineBytes: 64,
    maxBufferedBytes: 2,
    maxFrameBytes: 1024,
  });

  const values = decoder.push(wire);
  decoder.finish();
  assert.deepStrictEqual(values, [bulk, streamed]);
});

test('decoder handles several complete frames in one chunk', () => {
  const wire = Buffer.concat([
    encodeRespValue(simpleString('one')),
    encodeRespValue(simpleString('two')),
    encodeRespValue(array([])),
  ]);
  assert.deepStrictEqual(decodeRespValues(wire), [simpleString('one'), simpleString('two'), array([])]);
});

test('streamed aggregate forms require an even number of map values', () => {
  assert.deepStrictEqual(decodeRespValue(Buffer.from('*?\r\n:1\r\n:2\r\n.\r\n')), array([integer(1n), integer(2n)], true));
  assert.throws(() => decodeRespValue(Buffer.from('%?\r\n+key\r\n.\r\n')), RespProtocolError);
  assert.throws(() => decodeRespValue(Buffer.from('~?\r\n+item\r\n.\r\n'), { protocolVersion: 2 }), RespProtocolError);
});

test('decoder rejects invalid framing and out-of-range scalars', () => {
  const invalidFrames = [
    Buffer.from('+line\n'),
    Buffer.from('$2\r\nabX\r\n'),
    Buffer.from(':9223372036854775808\r\n'),
    Buffer.from(':\u00b1\r\n', 'utf8'),
    Buffer.from(',not-a-number\r\n'),
    Buffer.from(',.5\r\n'),
    Buffer.from(',1.\r\n'),
    Buffer.from('_payload\r\n'),
    Buffer.from('#yes\r\n'),
    Buffer.from('=3\r\ntxt\r\n'),
    Buffer.from('.\r\n'),
  ];

  for (const frame of invalidFrames) {
    assert.throws(() => decodeRespValue(frame), RespProtocolError);
  }
});

test('decoder reports truncated values at end of input', () => {
  assert.throws(() => decodeRespValue(Buffer.from('$5\r\nabc')), RespUnexpectedEofError);
  assert.throws(() => decodeRespValue(Buffer.from('*2\r\n+one\r\n')), RespUnexpectedEofError);
});

test('decoder enforces configured byte, element, and nesting limits', () => {
  const options = {
    maxBulkStringBytes: 4,
    maxLineBytes: 16,
    maxAggregateElements: 2,
    maxTotalAggregateElements: 4,
    maxDepth: 2,
    maxFrameBytes: 128,
    maxBufferedBytes: 32,
  };
  assert.throws(() => decodeRespValue(Buffer.from('$5\r\nabcde\r\n'), options), RespProtocolError);
  assert.throws(() => decodeRespValue(Buffer.from('*3\r\n:1\r\n:2\r\n:3\r\n'), options), RespProtocolError);
  assert.throws(() => decodeRespValue(Buffer.from('*1\r\n*1\r\n*0\r\n'), options), RespProtocolError);
  assert.throws(() => decodeRespValue(Buffer.from('$10\r\n0123456789\r\n'), { ...options, maxBulkStringBytes: 10, maxFrameBytes: 8, maxBufferedBytes: 32 }), RespProtocolError);
});

test('decoder rejects RESP3 values when configured for RESP2', () => {
  for (const prefix of ['_\r\n', '#t\r\n', ',1.0\r\n', '(123\r\n', '!0\r\n', '=4\r\ntxt:\r\n', '%0\r\n', '|0\r\n+ok\r\n', '~0\r\n', '>0\r\n', '$?\r\n;0\r\n', '*?\r\n.\r\n']) {
    assert.throws(() => decodeRespValue(Buffer.from(prefix), { protocolVersion: 2 }), RespProtocolError);
  }
});

test('command encoder uses arrays of binary-safe bulk strings', () => {
  const binary = Buffer.from([0, 13, 10, 255]);
  assert.deepStrictEqual(
    encodeCommand(['SET', 'key', binary, 42n]),
    Buffer.concat([
      Buffer.from('*4\r\n$3\r\nSET\r\n$3\r\nkey\r\n$4\r\n'),
      binary,
      Buffer.from('\r\n$2\r\n42\r\n'),
    ]),
  );
  assert.throws(() => encodeCommand([]), TypeError);
  assert.throws(() => encodeCommand(['PING', Number.POSITIVE_INFINITY]), TypeError);
});

test('encoder rejects protocol and value violations', () => {
  assert.throws(() => encodeRespValue(nullValue(), { protocolVersion: 2 }), RespProtocolError);
  assert.throws(() => encodeRespValue(simpleString('line\nbreak')), TypeError);
  assert.throws(() => encodeRespValue(integer(1n << 63n)), RangeError);
  assert.throws(() => encodeRespValue(bigNumber('1.5')), TypeError);
  assert.throws(() => encodeRespValue(verbatimString('txt', 'x'), { maxOutputBytes: 4 }), RespProtocolError);
  assert.throws(() => encodeCommand(['PING', 'PONG'], { maxAggregateElements: 1 }), RespProtocolError);
});

test('encoder and decoder count every aggregate level, including empty collections', () => {
  for (const streamed of [false, true]) {
    for (const empty of [array([], streamed), map([], streamed), set([], streamed)]) {
      for (const nested of [
        array([empty], streamed), set([empty], streamed), map([[simpleString('key'), empty]], streamed),
        attribute([], empty), push([simpleString('notice'), empty]),
      ]) {
        const wire = encodeRespValue(nested, { maxDepth: 2 });
        assert.deepEqual(decodeRespValue(wire, { maxDepth: 2 }), nested);
        assert.throws(() => encodeRespValue(nested, { maxDepth: 1 }), RespProtocolError);
        assert.throws(() => decodeRespValue(wire, { maxDepth: 1 }), RespProtocolError);
      }
    }
  }
  const resp2 = { protocolVersion: 2, maxDepth: 1 };
  const scalars = array([integer(1), nullArray(), nullBulkString()]);
  assert.deepEqual(decodeRespValue(encodeRespValue(scalars, resp2), resp2), scalars);
  assert.throws(() => encodeRespValue(array([array([])]), resp2), RespProtocolError);
  for (const item of [attribute([], integer(1)), push([simpleString('notice')])]) {
    const wrapped = attribute([], item);
    const wire = encodeRespValue(wrapped, { maxDepth: 2 });
    assert.deepEqual(decodeRespValue(wire, { maxDepth: 2 }), wrapped);
    assert.throws(() => encodeRespValue(wrapped, { maxDepth: 1 }), RespProtocolError);
    assert.throws(() => decodeRespValue(wire, { maxDepth: 1 }), RespProtocolError);
  }
});

test('decoder keeps values that precede a protocol error', () => {
  const output = [];
  const decoder = new RespDecoder();
  assert.throws(() => decoder.push(Buffer.from('+OK\r\n:1\r\n$abc\r\n'), output), RespProtocolError);
  assert.deepEqual(output, [simpleString('OK'), integer(1)]);
});

test('command encoder measures multi-byte, byte array, and numeric arguments', () => {
  const bytes = new Uint8Array([0xff, 0x0d, 0x0a, 0x00]).subarray(0, 3);
  const args = ['SET', 'caf\u00e9 \u{1f600} \ud800', bytes, -1.5, 10n ** 20n, ''];
  const expected = args.map((item) => bulkString(typeof item === 'object' ? item : String(item)));
  const encoded = encodeCommand(args);
  assert.deepEqual(decodeRespValue(encoded).items, expected);
  assert.deepEqual(encodeCommand(args, { maxOutputBytes: encoded.length }), encoded);
  assert.throws(() => encodeCommand(args, { maxOutputBytes: encoded.length - 1 }), RespProtocolError);
  assert.throws(() => encodeCommand(['SET', undefined]), TypeError);
});

test('bulk limits hold across every split and a failed decoder stays closed', () => {
  for (const wire of ['$4\r\nabcd\r\n', '$?\r\n;2\r\nab\r\n;2\r\ncd\r\n;0\r\n']) {
    const bytes = Buffer.from(wire);
    for (let i = 0; i <= bytes.length; i++) {
      const decoder = new RespDecoder({ maxBulkStringBytes: 4 });
      const values = [...decoder.push(bytes.subarray(0, i)), ...decoder.push(bytes.subarray(i))];
      assert.deepEqual(values, [wire.startsWith('$?')
        ? streamedBulkString([Buffer.from('ab'), Buffer.from('cd')])
        : bulkString('abcd')]);
      decoder.finish();
      const smaller = new RespDecoder({ maxBulkStringBytes: 3 });
      assert.throws(() => {
        smaller.push(bytes.subarray(0, i));
        smaller.push(bytes.subarray(i));
      }, RespProtocolError);
      assert.throws(() => smaller.push(Buffer.from('+OK\r\n')), /failed/);
      assert.throws(() => smaller.finish(), /failed/);
    }
  }
});

test('standalone replies match nested encoding at exact byte limits', () => {
  const replies = [
    simpleString(''), simpleString('café'), simpleError('ERR no'),
    integer(-(1n << 63n)), integer((1n << 63n) - 1n),
    ...[0, 9, 10, 32, 33, 99, 100, 1024].map((length) => bulkString(Buffer.alloc(length, 0xff))),
  ];
  for (const protocolVersion of [2, 3]) {
    for (const reply of replies) {
      const expected = encodeRespValue(array([reply]), { protocolVersion }).subarray(4);
      const options = { protocolVersion, maxOutputBytes: expected.length };
      const encoded = encodeRespValue(reply, options);
      assert.deepEqual(encoded, expected);
      encoded.fill(0);
      assert.deepEqual(encodeRespValue(reply, options), expected);
      assert.throws(() => encodeRespValue(reply, { ...options, maxOutputBytes: expected.length - 1 }), RespProtocolError);
    }
  }
  assert.throws(() => encodeRespValue(simpleError('ERR\rbroken')), TypeError);
});

test('streamed bulk chunk limits reject extra headers but allow the terminator', () => {
  for (const limit of [0, 1]) {
    const prefix = '$?\r\n' + ';1\r\na\r\n'.repeat(limit);
    const options = { maxStreamedChunks: limit };
    const valid = decodeRespValue(Buffer.from(prefix + ';0\r\n'), options);
    assert.deepEqual(valid, streamedBulkString(limit ? [Buffer.from('a')] : []));

    const decoder = new RespDecoder(options);
    const output = decoder.push(Buffer.from('+OK\r\n' + prefix + ';16384\r'));
    assert.throws(() => decoder.push(Buffer.from('\n'), output), {
      name: 'RespProtocolError',
      message: `RESP streamed bulk string exceeds the ${limit}-chunk limit`,
    });
    assert.deepEqual(output, [simpleString('OK')]);
    assert.throws(() => decoder.finish(), /failed/);
  }
});

test('split bulk terminators do not retain input buffers between pushes', () => {
  for (const [wire, suffix, expected] of [
    ['$1\r\nx', '\n', bulkString('x')],
    ['!1\r\nx', '\n', bulkError('x')],
    ['=5\r\ntxt:x', '\n', verbatimString('txt', 'x')],
    ['$?\r\n;1\r\nx', '\n;0\r\n', streamedBulkString([Buffer.from('x')])],
  ]) {
    for (const maxBufferedBytes of [2, 64]) {
      const decoder = new RespDecoder({ maxBufferedBytes });
      const input = Buffer.from(wire + '\r');
      assert.deepEqual(decoder.push(input), []);
      assert.equal(decoder.bufferedBytes, 1);
      input.fill(0);
      assert.deepEqual(decoder.push(Buffer.from(suffix)), [expected]);
      assert.equal(decoder.bufferedBytes, 0);
      decoder.finish();

      const malformed = new RespDecoder({ maxBufferedBytes });
      const invalid = Buffer.from(wire + '!');
      assert.deepEqual(malformed.push(invalid), []);
      invalid.fill(0x0d);
      assert.throws(() => malformed.push(Buffer.from(suffix)), RespProtocolError);
    }
  }
});

test('command encoders reject argument count changes across header widths', () => {
  for (const encode of [encodeCommand, (args) => encodePipeline([args])]) {
    for (const grow of [false, true]) {
      const args = ['MGET', ...Array(grow ? 8 : 9).fill('a')];
      Object.defineProperty(args, 1, {
        get() {
          if (grow) args.push('b');
          else args.pop();
          return 'a';
        },
      });
      assert.throws(() => encode(args), /argument count changed/);
    }
  }
});

test('bulk headers use exact decimal lengths at digit boundaries', () => {
  for (const size of [9, 10, 11, 99, 100, 101, 999, 1000]) {
    const payload = 'x'.repeat(size);
    const frame = Buffer.from(`$${size}\r\n${payload}\r\n`);
    assert.deepEqual(encodeRespValue(bulkString(payload)), frame);
    assert.deepEqual(encodeCommand([payload]), Buffer.concat([Buffer.from('*1\r\n'), frame]));
  }
});
