import { RespProtocolError } from './error-definitions.js';
export { RespProtocolError } from './error-definitions.js';

export class RespUnexpectedEofError extends RespProtocolError {
  constructor(message = 'Input ended in the middle of a RESP value') {
    super(message);
    this.name = 'RespUnexpectedEofError';
  }
}

export { RedisServerError } from './error-definitions.js';

export { RedisCommandError } from './error-definitions.js';

export { RedisCommandTimeoutError } from './error-definitions.js';
