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

function writeIndex(value: number): number[] {
  if (!Number.isSafeInteger(value) || value < 0 || value > 0x7fff_ffff) {
    throw new SchemaFrameError('Invalid Protobuf message index');
  }
  let remaining = BigInt(value) * 2n;
  const result: number[] = [];
  do {
    const byte = Number(remaining & 0x7fn);
    remaining >>= 7n;
    result.push(byte | (remaining ? 0x80 : 0));
  } while (remaining);
  return result;
}

function readIndex(bytes: Uint8Array, start: number): { value: number; next: number } {
  let value = 0n;
  for (let index = 0; index < 5; index += 1) {
    const byte = bytes[start + index];
    if (byte === undefined) throw new SchemaFrameError('Confluent Protobuf message index is truncated');
    value |= BigInt(byte & 0x7f) << BigInt(index * 7);
    if (!(byte & 0x80)) {
      const signed = (value >> 1n) ^ -(value & 1n);
      if (signed > 0x7fff_ffffn || signed < -0x8000_0000n) {
        throw new SchemaFrameError('Confluent Protobuf message index is too large');
      }
      return { value: Number(signed), next: start + index + 1 };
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
  let prefix: number[] = [];
  if (indexes) {
    if (!indexes.length || indexes.length > maxIndexDepth) throw new SchemaFrameError('Invalid Protobuf message index depth');
    prefix = indexes.length === 1 && indexes[0] === 0
      ? [0]
      : [...writeIndex(indexes.length), ...indexes.flatMap(writeIndex)];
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
