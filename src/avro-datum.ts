import avsc from 'avsc';
import { logicalConflict, logicalName } from './avro-logical-reader.js';

const { Type, types } = avsc;

export interface AvroDatum {
  readonly type: InstanceType<typeof Type>;
  readonly logicalTypes: ReadonlyMap<avsc.Type, string>;
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array, writer?: AvroDatum): unknown;
}

export class AvroDatumError extends Error {
  override readonly name = 'AvroDatumError';
}

export function assertAvroLogicalReader(writer: AvroDatum, reader: AvroDatum): void {
  const conflict = logicalConflict(writer, reader);
  if (conflict) throw new AvroDatumError('Incompatible Avro logical types: ' + conflict);
}

const minimumLong = -(1n << 63n);
const maximumLong = (1n << 63n) - 1n;

const longMethods = {
  fromBuffer: (bytes: Buffer): bigint => bytes.readBigInt64LE(),
  toBuffer: (value: bigint | number): Buffer => {
    const bytes = Buffer.allocUnsafe(8);
    bytes.writeBigInt64LE(BigInt(value));
    return bytes;
  },
  fromJSON: (value: bigint | number | string): bigint => BigInt(value),
  toJSON: (value: bigint | number): string => String(value),
  isValid: (value: unknown): boolean =>
    (typeof value === 'bigint' || typeof value === 'number' && Number.isSafeInteger(value)) &&
    BigInt(value) >= minimumLong && BigInt(value) <= maximumLong,
  compare: (left: bigint | number, right: bigint | number): number => left < right ? -1 : left > right ? 1 : 0,
};
const longType = types.LongType.__with(longMethods);

// avsc fills ordinary objects by assignment when reading maps and copying
// defaults. Use own keys throughout so a literal "__proto__" survives both.
interface MapReader {
  readLong(): number;
  skipLong(): void;
  readString(): string | undefined;
}

class DatumMapType extends types.MapType {
  _read(reader: MapReader): Record<string, unknown> {
    const result = Object.create(null) as Record<string, unknown>;
    const values = this.valuesType as { _read(reader: MapReader): unknown };
    for (let count = reader.readLong(); count !== 0; count = reader.readLong()) {
      if (!Number.isSafeInteger(count)) {throw new AvroDatumError('Invalid Avro map count');}
      if (count < 0) {
        count = -count;
        reader.skipLong(); // Sized blocks carry the byte length after the count.
      }
      for (let i = 0; i < count; i++) {
        const key = reader.readString();
        if (key === undefined) {throw new AvroDatumError('Truncated Avro map key');}
        result[key] = values._read(reader);
      }
    }
    return result;
  }

  _copy(value: unknown, options?: unknown): Record<string, unknown> {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
      throw new AvroDatumError('Expected an Avro map');
    }
    const values = this.valuesType as { _copy(entry: unknown, options?: unknown): unknown };
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, values._copy(entry, options)]));
  }
}

function toAvroValue(value: unknown, active = new Set<object>()): unknown {
  if (value instanceof Uint8Array) {return Buffer.from(value);}
  if (typeof value !== 'object' || value === null) {return value;}
  if (active.has(value)) {throw new AvroDatumError('Avro values cannot contain cycles');}
  active.add(value);
  try {
    if (Array.isArray(value)) {return value.map((entry) => toAvroValue(entry, active));}
    if (value instanceof Map) {
      return new Map([...value].map(([key, entry]: [unknown, unknown]) => {
        if (typeof key !== 'string') {throw new AvroDatumError('Avro map keys must be strings');}
        return [key, toAvroValue(entry, active)];
      }));
    }
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, toAvroValue(entry, active)]));
  } finally {
    active.delete(value);
  }
}

function prepareUnions(type: InstanceType<typeof Type>, value: unknown): unknown {
  if (type instanceof types.WrappedUnionType || type instanceof types.UnwrappedUnionType) {
    if (value === null || value === undefined) {return value;}
    let rejected: unknown = {};
    if (type instanceof types.WrappedUnionType && typeof value === 'object' && value !== null) {
      const keys = Object.keys(value);
      const branch = keys.length === 1 ? type.types.find((entry) => entry.branchName === keys[0]) : undefined;
      if (branch) {
        const child = prepareUnions(branch, (value as Record<string, unknown>)[keys[0]!]);
        const wrapped = { [keys[0]!]: child };
        if (validBranch(branch, child)) {return wrapped;}
        rejected = wrapped;
      }
    }
    for (const branch of type.types) {
      const child = prepareUnions(branch, value);
      if (!validBranch(branch, child)) {continue;}
      return type instanceof types.WrappedUnionType && branch.branchName !== 'null'
        ? { [branch.branchName!]: child } : child;
    }
    return rejected;
  }
  // avsc treats undefined as a request for a field default. Null fails the
  // int check cleanly and still lets a later long branch accept a bigint.
  if (type.typeName === 'int' && value !== undefined && typeof value !== 'number') {return null;}
  if (type instanceof types.ArrayType && Array.isArray(value)) {
    return value.map((entry) => prepareUnions(type.itemsType, entry));
  }
  if (type instanceof types.MapType && typeof value === 'object' && value !== null) {
    if (value instanceof Uint8Array || Array.isArray(value)) {return null;}
    const entries = value instanceof Map ? [...value] : Object.entries(value);
    return Object.fromEntries(entries.map(([key, entry]) => [key, prepareUnions(type.valuesType as InstanceType<typeof Type>, entry)]));
  }
  if (type instanceof types.RecordType && typeof value === 'object' && value !== null) {
    if (value instanceof Uint8Array || value instanceof Map || Array.isArray(value)) {return null;}
    const fields = new Map(type.fields.map((field) => [field.name, field.type]));
    const entries = Object.entries(value);
    if (entries.some(([key]) => !fields.has(key))) {return null;}
    return Object.fromEntries(entries.map(([key, entry]) => [key, prepareUnions(fields.get(key)!, entry)]));
  }
  return value;
}

function validBranch(type: InstanceType<typeof Type>, value: unknown): boolean {
  try {return type.isValid(value, { noUndeclaredFields: true });}
  catch {return false;}
}

function plainAvroValue(type: InstanceType<typeof Type>, value: unknown): unknown {
  if (type instanceof types.WrappedUnionType && value !== null && typeof value === 'object') {
    const key = Object.keys(value)[0];
    const branch = type.types.find((entry) => entry.branchName === key);
    if (branch && key !== undefined) {return plainAvroValue(branch, (value as Record<string, unknown>)[key]);}
  }
  if (type instanceof types.UnwrappedUnionType) {
    const branch = type.types.find((entry) => validBranch(entry, value));
    if (branch) {return plainAvroValue(branch, value);}
  }
  if (type instanceof types.ArrayType && Array.isArray(value)) {
    return value.map((entry) => plainAvroValue(type.itemsType, entry));
  }
  if (type instanceof types.MapType && typeof value === 'object' && value !== null) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, plainAvroValue(type.valuesType as InstanceType<typeof Type>, entry)]));
  }
  if (type instanceof types.RecordType && typeof value === 'object' && value !== null) {
    const fields = new Map(type.fields.map((field) => [field.name, field.type]));
    return Object.fromEntries(Object.entries(value).map(([key, entry]) =>
      [key, fields.has(key) ? plainAvroValue(fields.get(key)!, entry) : entry]));
  }
  if (value instanceof Uint8Array) {return new Uint8Array(value);}
  return value;
}

export function compileAvroDatum(schema: unknown): AvroDatum {
  const logicalTypes = new Map<avsc.Type, string>();
  const type = Type.forSchema(schema as Parameters<typeof Type.forSchema>[0], {
    registry: { long: longType },
    typeHook: (input, options) => {
      if (typeof input !== 'object' || Array.isArray(input) || !('type' in input)) {return undefined;}
      if ('logicalType' in input) {
        const annotation = logicalName(input);
        if (annotation) {
          // Give each annotation its own physical type, including bigint longs.
          const { logicalType: _, ...physical } = input;
          const leaf = input.type === 'long' ? types.LongType.__with(longMethods) : Type.forSchema(physical, options);
          logicalTypes.set(leaf, annotation);
          return leaf;
        }
      }
      if (input.type === 'long') {return longType;}
      if (input.type === 'map') {return new DatumMapType(input, options);}
      return undefined;
    },
    wrapUnions: 'always',
    omitRecordMethods: true,
  });
  // A resolver holds both schemas. Let it expire with either compiled datum.
  const resolvers = new WeakMap<AvroDatum, ReturnType<typeof type.createResolver>>();
  return {
    type, logicalTypes,
    encode(value: unknown): Uint8Array {
      const converted = prepareUnions(type, toAvroValue(value));
      let invalidPath: string[] | undefined;
      if (!type.isValid(converted, { noUndeclaredFields: true, errorHook: (path) => {invalidPath ??= path;} })) {
        const location = invalidPath?.length ? invalidPath.join('.') : 'root';
        throw new AvroDatumError(`Invalid Avro value at ${location}`);
      }
      try {return type.toBuffer(converted);}
      catch (cause) {throw new AvroDatumError('Unable to encode Avro value', { cause });}
    },
    decode(bytes: Uint8Array, writer?: AvroDatum): unknown {
      let resolver;
      if (writer && writer.type !== type) {
        resolver = resolvers.get(writer);
        if (!resolver) {
          assertAvroLogicalReader(writer, this);
          try {
            resolver = type.createResolver(writer.type);
            resolvers.set(writer, resolver);
          } catch (cause) {
            throw new AvroDatumError('Incompatible Avro reader schema', { cause });
          }
        }
      }
      try {
        const input = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        return plainAvroValue(type, type.fromBuffer(input, resolver));
      } catch (cause) {
        throw new AvroDatumError('Unable to decode Avro value', { cause });
      }
    },
  };
}
