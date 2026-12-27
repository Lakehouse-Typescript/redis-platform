export class RedisCommandError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'RedisCommandError';
  }
}

export class RedisCommandTimeoutError extends Error {
  constructor(timeoutMs: number) {
    super(`Redis command timed out after ${timeoutMs} ms`);
    this.name = 'RedisCommandTimeoutError';
  }
}

export class RedisServerError extends Error {
  constructor(
    message: string,
    readonly code: string | undefined,
    readonly response: Buffer,
  ) {
    super(message);
    this.name = 'RedisServerError';
  }
}

export class RespProtocolError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = 'RespProtocolError';
  }
}

/** Match RedisServerError and optionally narrow its code. */
export function isRedisServerError<
  Value extends RedisServerError['code'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is RedisServerError & { readonly code: Value };
export function isRedisServerError(
  error: unknown, ...codes: RedisServerError['code'][]
): error is RedisServerError;
export function isRedisServerError(
  error: unknown, ...codes: RedisServerError['code'][]
): error is RedisServerError {
  return error instanceof RedisServerError &&
    (codes.length === 0 || codes.includes(error.code));
}
