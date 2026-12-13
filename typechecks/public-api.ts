import { array, attribute, bulkString, integer, push } from '../src/index.js';
import type { RespCommandResponse, RespValue } from '../src/index.js';

const notification = push([bulkString('notice')]);
const ordinaryReply: RespCommandResponse = array([bulkString('ok')]);
const metadataReply: RespCommandResponse = attribute(
  [[bulkString('count'), integer(3n)]],
  bulkString('value'),
);
const attributedNotification: RespValue = attribute([], notification);

// @ts-expect-error Pushes use the out-of-band sendPush path.
const nestedNotification: RespCommandResponse = array([notification]);

// @ts-expect-error A command response cannot wrap a push in attributes.
const pushReply: RespCommandResponse = attributedNotification;

void ordinaryReply;
void metadataReply;
void nestedNotification;
void pushReply;
