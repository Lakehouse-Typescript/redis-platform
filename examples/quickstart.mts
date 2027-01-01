import { RespDecoder, encodeCommand } from 'redis-platform';

const request = encodeCommand(['HGETALL', 'profile']);
const decoder = new RespDecoder({ protocolVersion: 3 });
const partial = decoder.push(Buffer.from('%1\r\n$4\r\nname\r\n$4\r\nAd'));
console.log(partial.length); // 0
const [reply] = decoder.push(Buffer.from('a!\r\n'));
console.log(request.toString('utf8'));
if (reply?.kind === 'map') {
  for (const [field, value] of reply.entries) {
    if (field.kind === 'bulk-string' && value.kind === 'bulk-string') {
      console.log(field.value.toString(), value.value.toString());
    }
  }
}
