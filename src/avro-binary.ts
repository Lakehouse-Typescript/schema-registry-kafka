import { isUtf8 } from 'node:buffer';
import avsc from 'avsc';

const { types } = avsc;

export class AvroDatumError extends Error {
  override readonly name = 'AvroDatumError';
}

// avsc calls these methods on both plain types and resolving readers.
interface DatumReader {
  buf: Buffer;
  pos: number;
  readLong(): number;
  skipLong(): void;
  readString(): string | undefined;
  readBytes(): Buffer | undefined;
}

interface Reader<T = unknown> {
  _read(reader: DatumReader): T;
}

interface Skipper {
  _skip(reader: DatumReader): void;
}

const minimumLong = -(1n << 63n);
const maximumLong = (1n << 63n) - 1n;

// Keep the encoded varint until its width is checked. For a signed 64-bit
// value the tenth byte has a single usable bit. Split at four 7-bit groups
// so both halves remain exact even when the value exceeds 53 bits.
function checkLong(bytes: Buffer, start: number, end: number): void {
  const length = end - start;
  if (!length || length > 10 || end > bytes.length || (length === 10 && bytes[end - 1]! > 1)) {
    throw new AvroDatumError('Invalid Avro long');
  }
}

function decodeLong(bytes: Buffer): bigint {
  checkLong(bytes, 0, bytes.length);
  let low = 0;
  for (let i = 0; i < 4 && i < bytes.length; i++) {low |= (bytes[i]! & 127) << (7 * i);}
  if (bytes.length <= 4) {return BigInt((low >>> 1) ^ -(low & 1));}
  let high = 0;
  for (let i = bytes.length - 1; i >= 4; i--) {high = high * 128 + (bytes[i]! & 127);}
  const magnitude = (BigInt(high) << 27n) | BigInt(low >>> 1);
  return (low & 1) ? ~magnitude : magnitude;
}

function encodeLong(input: bigint | number): Buffer {
  const value = BigInt(input);
  const unsigned = (value << 1n) ^ (value >> 63n);
  const bytes = Buffer.allocUnsafe(10);
  let low = Number(unsigned & 0xfff_ffffn);
  let high = Number(unsigned >> 28n);
  let n = 0;
  while (n < 4) {
    const next = low & 127;
    low >>>= 7;
    if (!low && !high) {
      bytes[n++] = next;
      return bytes.subarray(0, n);
    }
    bytes[n++] = next | 128;
  }
  while (high >= 128) {
    bytes[n++] = (high & 127) | 128;
    high = Math.floor(high / 128);
  }
  bytes[n++] = high;
  return bytes.subarray(0, n);
}

export function avroLong() {
  const type = types.LongType.__with({
    fromBuffer: decodeLong,
    toBuffer: encodeLong,
    fromJSON: (value: bigint | number | string): bigint => BigInt(value),
    toJSON: (value: bigint | number): string => String(value),
    isValid: (value: unknown): boolean =>
      (typeof value === 'bigint' || typeof value === 'number' && Number.isSafeInteger(value)) &&
      BigInt(value) >= minimumLong && BigInt(value) <= maximumLong,
    compare: (left: bigint | number, right: bigint | number): number => left < right ? -1 : left > right ? 1 : 0,
  }, true);
  // avsc freezes the custom long. Give skipped fields the same width check
  // without changing the shared type or materializing a discarded bigint.
  return Object.freeze(Object.create(type, { _skip: { value(reader: DatumReader) {
    const start = reader.pos;
    reader.skipLong();
    checkLong(reader.buf, start, reader.pos);
  } } })) as avsc.types.LongType;
}

export class DatumBooleanType extends types.BooleanType {
  _skip(reader: DatumReader): void {this._read(reader);}

  _read(reader: DatumReader): boolean {
    const byte = reader.buf[reader.pos++];
    if (byte !== 0 && byte !== 1) {throw new AvroDatumError('Invalid Avro boolean');}
    return byte === 1;
  }
}

export class DatumIntType extends types.IntType {
  _skip(reader: DatumReader): void {this._read(reader);}

  _read(reader: DatumReader): number {
    const start = reader.pos;
    const value = reader.readLong();
    if (reader.pos - start > 5 || (value | 0) !== value) {throw new AvroDatumError('Invalid Avro int');}
    return value;
  }
}

export class DatumEnumType extends types.EnumType {
  _skip(reader: DatumReader): void {
    const index = reader.readLong();
    if (this.symbols[index] === undefined) {throw new AvroDatumError('Invalid Avro enum index');}
  }
}

function asFloat(value: bigint | number): number {
  if (typeof value === 'number' || Number.isSafeInteger(Number(value))) {return Math.fround(Number(value));}
  // Rounding a wide long to double first can move it onto a float midpoint.
  // Retain 24 significant bits and round the original remainder to nearest even.
  const magnitude = value < 0n ? -value : value;
  const shift = BigInt(40 - Math.clz32(Number(magnitude >> 32n)));
  const half = 1n << (shift - 1n);
  const even = (magnitude >> shift) & 1n;
  const rounded = Number(((magnitude + half - 1n + even) >> shift) << shift);
  return value < 0n ? -rounded : rounded;
}

type NumericWriter = avsc.Type & Reader<bigint | number>;

export class DatumFloatType extends types.FloatType {
  _update(resolver: Reader<number>, writer: NumericWriter): void {
    if (writer instanceof types.IntType || writer instanceof types.LongType) {
      resolver._read = reader => asFloat(writer._read(reader));
    } else if (writer instanceof types.FloatType) {
      resolver._read = reader => Number(writer._read(reader));
    }
  }
}

export class DatumDoubleType extends types.DoubleType {
  _update(resolver: Reader<number>, writer: NumericWriter): void {
    if (writer instanceof types.IntType || writer instanceof types.LongType ||
      writer instanceof types.FloatType || writer instanceof types.DoubleType) {
      resolver._read = reader => Number(writer._read(reader));
    }
  }
}

export function wellFormed(value: string): string {
  // With Unicode matching, a valid pair is a single code point outside this range.
  if (/[\uD800-\uDFFF]/u.test(value)) {throw new AvroDatumError('Unpaired surrogate in Avro text');}
  return value;
}

function readText(reader: DatumReader): string {
  const start = reader.pos;
  const text = reader.readString();
  if (text === undefined) {throw new AvroDatumError('Truncated Avro text');}
  // The default reader substitutes U+FFFD for malformed bytes. Only revisit
  // that field when the decoded text could contain such a substitution.
  if (text.includes('\uFFFD')) {
    reader.pos = start;
    const bytes = reader.readBytes();
    if (!bytes || !isUtf8(bytes)) {throw new AvroDatumError('Invalid UTF-8 in Avro text');}
  }
  return text;
}

// Validate dropped fields directly in the input, including sized collection
// blocks. A schema projection can discard text without allocating a string.
function skipText(reader: DatumReader): void {
  const length = reader.readLong();
  const start = reader.pos;
  const end = start + length;
  if (length < 0 || end > reader.buf.length || !Number.isSafeInteger(end)) {
    throw new AvroDatumError('Invalid Avro text length');
  }
  if (!isUtf8(reader.buf.subarray(start, end))) {throw new AvroDatumError('Invalid UTF-8 in Avro text');}
  reader.pos = end;
}

export class DatumStringType extends types.StringType {
  _skip(reader: DatumReader): void {skipText(reader);}

  _read(reader: DatumReader): string {return readText(reader);}

  _copy(value: unknown): string {
    if (typeof value !== 'string') {throw new AvroDatumError('Expected an Avro string');}
    return wellFormed(value);
  }
}

export class DatumBytesType extends types.BytesType {
  _update(resolver: Reader, writer: avsc.Type): void {
    if (writer instanceof types.BytesType) {resolver._read = reader => reader.readBytes();}
    if (writer instanceof types.StringType) {
      resolver._read = reader => {
        const bytes = reader.readBytes();
        if (!bytes || !isUtf8(bytes)) {throw new AvroDatumError('Invalid UTF-8 in Avro text');}
        return bytes;
      };
    }
  }
}

function readBlocks(reader: DatumReader, consume: (count: number) => void) {
  for (let count = reader.readLong(); count !== 0; count = reader.readLong()) {
    if (!Number.isSafeInteger(count)) {throw new AvroDatumError('Invalid Avro block count');}
    if (count > 0) {
      consume(count);
      continue;
    }
    const size = reader.readLong();
    const end = reader.pos + size;
    if (!Number.isSafeInteger(size) || size < 0 || end > reader.buf.length) {
      throw new AvroDatumError('Invalid Avro block size');
    }
    consume(-count);
    if (reader.pos !== end) {throw new AvroDatumError('Avro block size differs from its contents');}
  }
}

export class DatumArrayType extends types.ArrayType {
  _skip(reader: DatumReader): void {
    const items = this.itemsType as unknown as Skipper;
    readBlocks(reader, count => {
      for (let i = 0; i < count; i++) {
        const start = reader.pos;
        items._skip(reader);
        if (reader.pos > reader.buf.length) {throw new AvroDatumError('Truncated Avro array');}
        // Null or empty record items have a fixed width of zero.
        if (reader.pos === start) {break;}
      }
    });
  }

  _read(reader: DatumReader): unknown[] {
    const items = this.itemsType as unknown as Reader;
    const result: unknown[] = [];
    readBlocks(reader, count => {
      if (count > 0xffff_ffff - result.length) {throw new AvroDatumError('Invalid Avro array length');}
      for (let i = 0; i < count; i++) {
        result.push(items._read(reader));
        if (reader.pos > reader.buf.length) {throw new AvroDatumError('Truncated Avro array');}
      }
    });
    return result;
  }
}

// avsc fills ordinary objects by assignment when reading maps and copying
// defaults. Use own keys throughout so a literal "__proto__" survives both.
export class DatumMapType extends types.MapType {
  _skip(reader: DatumReader): void {
    const values = this.valuesType as Skipper;
    readBlocks(reader, count => {
      for (let i = 0; i < count; i++) {
        skipText(reader);
        values._skip(reader);
      }
    });
  }

  _read(reader: DatumReader): Record<string, unknown> {
    const result = Object.create(null) as Record<string, unknown>;
    const values = this.valuesType as Reader;
    readBlocks(reader, count => {
      for (let i = 0; i < count; i++) {
        const key = readText(reader);
        result[key] = values._read(reader);
      }
    });
    return result;
  }

  _copy(value: unknown, options?: unknown): Record<string, unknown> {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
      throw new AvroDatumError('Expected an Avro map');
    }
    const values = this.valuesType as { _copy(entry: unknown, options?: unknown): unknown };
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [wellFormed(key), values._copy(entry, options)]));
  }
}
