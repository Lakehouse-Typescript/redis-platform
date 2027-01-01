import { array, attribute, bulkString, command, encodePipeline, integer, push } from '../src/index.js';
import type { RedisProtocolClient, RespCommandResponse, RespValue } from '../src/index.js';

const notification = push([bulkString('notice')]);
const ordinaryReply: RespCommandResponse = array([bulkString('ok')]);
const metadataReply: RespCommandResponse = attribute(
  [[bulkString('count'), integer(3n)]],
  bulkString('value'),
);
const attributedNotification: RespValue = attribute([], notification);

const pipeline = [['SET', 9007199254740993n, new Uint8Array([0, 255])], ['INCRBY', 'n', 2]] as const;
const encoded: Buffer = encodePipeline(pipeline);
const payload: Buffer = command(pipeline[0]).items[2].value;
// @ts-expect-error The command contains three arguments.
void command(pipeline[0]).items[3];

// @ts-expect-error Redis commands accept scalar arguments and byte arrays.
encodePipeline([['SET', 'k', { x: 1 }]]);

// @ts-expect-error Pushes use the out-of-band sendPush path.
const nestedNotification: RespCommandResponse = array([notification]);

// @ts-expect-error A command response cannot wrap a push in attributes.
const pushReply: RespCommandResponse = attributedNotification;

void ordinaryReply;
void metadataReply;
void nestedNotification;
void pushReply;
void encoded;
void payload;

function readFields(client: RedisProtocolClient): Promise<(Buffer | null)[]> {
  const fields = [9007199254740993n, Buffer.of(0), 'name'] as const;
  const keys: Promise<(Buffer | null)[]> = client.mGetBuffers(fields, { timeoutMs: 500 });
  void keys;
  return client.hmGetBuffers('stock', fields, { signal: new AbortController().signal });
}
void readFields;

async function orderedReplies(client: RedisProtocolClient, dynamic: string[]) {
  const keys = await client.mGetBuffers(['a', 'b', 'a']);
  const last: Buffer | null = keys[2];
  const fields: [Buffer | null, Buffer | null] = await client.hmGetBuffers('k', ['a', 'b']);
  const empty: [] = await client.mGetBuffers([]);
  const replies = await client.pipeline(pipeline);
  const count: 2 = replies.length;
  const values: (Buffer | null)[] = await client.mGetBuffers(dynamic);
  // @ts-expect-error One reply per command.
  void replies[2];
  return { last, fields, empty, count, values };
}
void orderedReplies;
