import avsc from 'avsc';

const { Type, types } = avsc;

export interface AvroDatum {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

export class AvroDatumError extends Error {
  override readonly name = 'AvroDatumError';
}

const minimumLong = -(1n << 63n);
const maximumLong = (1n << 63n) - 1n;

const longType = types.LongType.__with({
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
});

function toAvroValue(value: unknown, active = new Set<object>()): unknown {
  if (value instanceof Uint8Array) {return Buffer.from(value);}
  if (typeof value !== 'object' || value === null) {return value;}
  if (active.has(value)) {throw new AvroDatumError('Avro values cannot contain cycles');}
  active.add(value);
  try {
    if (Array.isArray(value)) {return value.map((entry) => toAvroValue(entry, active));}
    if (value instanceof Map) {
      return Object.fromEntries([...value].map(([key, entry]: [unknown, unknown]) => {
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
    if (value === null) {return value;}
    if (type instanceof types.WrappedUnionType && typeof value === 'object' && value !== null) {
      const keys = Object.keys(value);
      const branch = keys.length === 1 ? type.types.find((entry) => entry.branchName === keys[0]) : undefined;
      if (branch) {
        const child = prepareUnions(branch, (value as Record<string, unknown>)[keys[0]!]);
        if (validBranch(branch, child)) {return { [keys[0]!]: child };}
      }
    }
    for (const branch of type.types) {
      const child = prepareUnions(branch, value);
      if (!validBranch(branch, child)) {continue;}
      return type instanceof types.WrappedUnionType && branch.branchName !== 'null'
        ? { [branch.branchName!]: child } : child;
    }
    return value;
  }
  if (type.typeName === 'int' && (typeof value === 'bigint' || typeof value === 'symbol')) {return undefined;}
  if (type instanceof types.ArrayType && Array.isArray(value)) {
    return value.map((entry) => prepareUnions(type.itemsType, entry));
  }
  if (type instanceof types.MapType && typeof value === 'object' && value !== null && !Array.isArray(value)) {
    return Object.fromEntries(Object.entries(value).map(([key, entry]) => [key, prepareUnions(type.valuesType as InstanceType<typeof Type>, entry)]));
  }
  if (type instanceof types.RecordType && typeof value === 'object' && value !== null && !Array.isArray(value)) {
    const fields = new Map(type.fields.map((field) => [field.name, field.type]));
    return Object.fromEntries(Object.entries(value).map(([key, entry]) =>
      [key, fields.has(key) ? prepareUnions(fields.get(key)!, entry) : entry]));
  }
  return value;
}

function validBranch(type: InstanceType<typeof Type>, value: unknown): boolean {
  try {return type.isValid(value);}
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
  const type = Type.forSchema(schema as Parameters<typeof Type.forSchema>[0], {
    registry: { long: longType },
    typeHook: (input) => typeof input === 'object' && !Array.isArray(input) && 'type' in input &&
      input.type === 'long' ? longType : undefined,
    wrapUnions: 'always',
    omitRecordMethods: true,
  });
  return {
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
    decode(bytes: Uint8Array): unknown {
      try {
        return plainAvroValue(type, type.fromBuffer(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)));
      } catch (cause) {
        throw new AvroDatumError('Unable to decode Avro value', { cause });
      }
    },
  };
}
