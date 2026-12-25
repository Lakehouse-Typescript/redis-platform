import assert from 'node:assert/strict';
import { writeAscii, writeBytes, utf8Length } from '../src/bytes.ts';

const value = 'café';
assert.equal(utf8Length(value), 5);
const frame = Buffer.alloc(11);
const start = writeAscii(frame, 0, '$5\r\n');
const end = writeBytes(frame, start, Buffer.from(value));
assert.equal(writeAscii(frame, end, '\r\n'), frame.length);
assert.equal(frame.toString(), '$5\r\ncafé\r\n');
