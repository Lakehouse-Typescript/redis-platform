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
