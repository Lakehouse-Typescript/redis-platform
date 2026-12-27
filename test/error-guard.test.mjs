import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  RedisServerError, isRedisServerError,
} from 'redis-platform/errors';
import { isRedisServerError as fromRoot } from 'redis-platform';

test('isRedisServerError matches the public class and code', () => {
  assert.equal(fromRoot, isRedisServerError);
  const error = new RedisServerError(
    'Wrong type', 'WRONGTYPE', Buffer.alloc(0),
  );
  assert.ok(isRedisServerError(error));
  assert.ok(isRedisServerError(error, 'WRONGTYPE'));
  assert.ok(isRedisServerError(error, 'different', 'WRONGTYPE'));
  assert.equal(isRedisServerError(error, 'different'), false);
  assert.equal(isRedisServerError({ code: 'WRONGTYPE' }), false);
  assert.equal(isRedisServerError(null), false);
});
