export class SchemaFrameError extends Error {
  override readonly name = 'SchemaFrameError';
}

const maxIndexDepth = 128;

export function hasConfluentFrame(bytes: Uint8Array): boolean {
  return bytes.length >= 5 && bytes[0] === 0;
}

export function readConfluentSchemaId(bytes: Uint8Array): number {
  if (!hasConfluentFrame(bytes)) throw new SchemaFrameError('Invalid Confluent frame');
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(1);
}

function writeIndex(prefix: number[], value: number): void {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new SchemaFrameError('Invalid Protobuf message index');
  }
  let remaining = value * 2;
  do {
    const byte = remaining & 0x7f;
    remaining >>>= 7;
    prefix.push(byte | (remaining ? 0x80 : 0));
  } while (remaining);
}

function readIndex(bytes: Uint8Array, start: number): { value: number; next: number } {
  let value = 0;
  for (let index = 0; index < 5; index += 1) {
    const byte = bytes[start + index];
    if (byte === undefined) throw new SchemaFrameError('Confluent Protobuf message index is truncated');
    // A 32-bit ZigZag value has four bits left after the first four groups.
    if (index === 4 && byte > 0x0f) break;
    value |= (byte & 0x7f) << (index * 7);
    if (!(byte & 0x80)) {
      return { value: (value >>> 1) ^ -(value & 1), next: start + index + 1 };
    }
  }
  throw new SchemaFrameError('Confluent Protobuf message index is too large');
}

export function decodeProtobufMessageIndexes(bytes: Uint8Array): { indexes: number[]; bodyOffset: number } {
  if (bytes[0] === 0) return { indexes: [0], bodyOffset: 1 };
  const length = readIndex(bytes, 0);
  if (length.value < 1 || length.value > maxIndexDepth) {
    throw new SchemaFrameError('Confluent Protobuf message index depth is invalid');
  }
  const indexes: number[] = [];
  let offset = length.next;
  for (let index = 0; index < length.value; index += 1) {
    const entry = readIndex(bytes, offset);
    if (entry.value < 0) throw new SchemaFrameError('Confluent Protobuf message index is invalid');
    indexes.push(entry.value);
    offset = entry.next;
  }
  return { indexes, bodyOffset: offset };
}

export function encodeConfluentFrame(schemaId: number, payload: Uint8Array, indexes?: readonly number[]): Uint8Array {
  if (!Number.isSafeInteger(schemaId) || schemaId < 0 || schemaId > 0x7fff_ffff) {
    throw new SchemaFrameError('Invalid schema ID');
  }
  const prefix: number[] = [];
  if (indexes) {
    if (!indexes.length || indexes.length > maxIndexDepth) throw new SchemaFrameError('Invalid Protobuf message index depth');
    if (indexes.length === 1 && indexes[0] === 0) {
      prefix.push(0);
    } else {
      writeIndex(prefix, indexes.length);
      for (const index of indexes) writeIndex(prefix, index);
    }
  }
  const result = new Uint8Array(5 + prefix.length + payload.length);
  new DataView(result.buffer).setUint32(1, schemaId);
  result.set(prefix, 5);
  result.set(payload, 5 + prefix.length);
  return result;
}

export function decodeConfluentFrame(bytes: Uint8Array, protobuf = false): {
  schemaId: number;
  payload: Uint8Array;
  indexes?: readonly number[];
} {
  const schemaId = readConfluentSchemaId(bytes);
  const body = bytes.subarray(5);
  if (!protobuf) return { schemaId, payload: body };
  const { indexes, bodyOffset } = decodeProtobufMessageIndexes(body);
  return { schemaId, indexes, payload: body.subarray(bodyOffset) };
}
