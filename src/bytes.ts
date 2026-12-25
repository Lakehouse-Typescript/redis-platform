/**
 * Below this size an indexed loop is faster than a call into the native Buffer
 * methods. Most RESP headers, command names, and keys are this short.
 */
const inlineBytes = 32;

/** Writes ASCII text and returns the offset after it. */
export function writeAscii(target: Buffer, offset: number, text: string): number {
  if (text.length > inlineBytes) {
    return offset + target.write(text, offset, 'latin1');
  }
  for (let index = 0; index < text.length; index += 1) {
    target[offset + index] = text.charCodeAt(index);
  }
  return offset + text.length;
}

/** Copies all of `source` and returns the offset after it. */
export function writeBytes(target: Buffer, offset: number, source: Uint8Array): number {
  if (source.length > inlineBytes) {
    target.set(source, offset);
  } else {
    for (let index = 0; index < source.length; index += 1) {
      target[offset + index] = source[index]!;
    }
  }
  return offset + source.length;
}

/** Returns a copy of a range that does not alias `source`. */
export function copyRange(source: Buffer, start: number, end: number): Buffer {
  const length = end - start;
  const result = Buffer.allocUnsafe(length);
  if (length > inlineBytes) {
    source.copy(result, 0, start, end);
  } else {
    for (let index = 0; index < length; index += 1) {
      result[index] = source[start + index]!;
    }
  }
  return result;
}

export function hasLineBreak(value: Buffer): boolean {
  if (value.length > inlineBytes) {
    return value.includes(0x0d) || value.includes(0x0a);
  }
  for (let index = 0; index < value.length; index += 1) {
    const byte = value[index];
    if (byte === 0x0d || byte === 0x0a) {
      return true;
    }
  }
  return false;
}

export function isAscii(value: Uint8Array): boolean {
  for (let index = 0; index < value.length; index += 1) {
    if (value[index]! > 0x7f) {
      return false;
    }
  }
  return true;
}

export function utf8Length(text: string): number {
  if (text.length > inlineBytes) {
    return Buffer.byteLength(text, 'utf8');
  }
  for (let index = 0; index < text.length; index += 1) {
    if (text.charCodeAt(index) > 0x7f) {
      return Buffer.byteLength(text, 'utf8');
    }
  }
  return text.length;
}
