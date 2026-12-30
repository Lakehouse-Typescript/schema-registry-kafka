import {
  avroLong, AvroDatumError, DatumArrayType, DatumBooleanType, DatumBytesType, DatumDoubleType, DatumEnumType,
  DatumFloatType, DatumIntType, DatumMapType, DatumStringType, wellFormed,
} from './avro-binary.js';
import avsc from 'avsc';
import { logicalConflict, logicalName } from './avro-logical-reader.js';
import { fieldName, fieldPath, internalRecord, LiteralRecord, literalRecord } from './avro-record.js';

const { Type, types } = avsc;

export interface AvroDatum {
  readonly type: InstanceType<typeof Type>;
  readonly logicalTypes: ReadonlyMap<avsc.Type, string>;
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array, writer?: AvroDatum): unknown;
}

export { AvroDatumError };

export function assertAvroLogicalReader(writer: AvroDatum, reader: AvroDatum): void {
  const conflict = logicalConflict(writer, reader);
  if (conflict) throw new AvroDatumError('Incompatible Avro logical types: ' + conflict);
}

const longType = avroLong();

function toAvroValue(value: unknown, active?: Set<object>): unknown {
  if (typeof value === 'string') {return wellFormed(value);}
  if (value instanceof Uint8Array) {return Buffer.from(value);}
  if (typeof value !== 'object' || value === null) {return value;}
  active ??= new Set<object>();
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

// Keep the schema lookup with the compiled record, including recursive and union branches.
const fieldsByRecord = new WeakMap<avsc.types.RecordType, ReadonlyMap<string, avsc.Type>>();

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
    return Object.fromEntries(entries.map(([key, entry]) => [wellFormed(key), prepareUnions(type.valuesType as InstanceType<typeof Type>, entry)]));
  }
  if (type instanceof types.RecordType && typeof value === 'object' && value !== null) {
    if (value instanceof Uint8Array || value instanceof Map || Array.isArray(value)) {return null;}
    let fields = fieldsByRecord.get(type);
    if (!fields) {
      fields = new Map(type.fields.map((field) => [field.name, field.type]));
      fieldsByRecord.set(type, fields);
    }
    const record = type instanceof LiteralRecord ? internalRecord(value) : { ...value } as Record<string, unknown>;
    for (const key of Object.keys(record)) {
      const field = fields.get(key);
      if (!field) {return null;}
      record[key] = prepareUnions(field, record[key]);
    }
    return record;
  }
  return value;
}

function validBranch(type: InstanceType<typeof Type>, value: unknown): boolean {
  try {return type.isValid(value, { noUndeclaredFields: true });}
  catch {return false;}
}

function plainAvroValue(type: InstanceType<typeof Type>, value: unknown): unknown {
  if (value === null || typeof value !== 'object') {return value;}
  if (type instanceof types.WrappedUnionType) {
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
    const record = { ...value } as Record<string, unknown>;
    if (type instanceof LiteralRecord) {
      return Object.fromEntries(type.fields.map(field =>
        [fieldName(field.name), plainAvroValue(field.type, record[field.name])]));
    }
    for (const field of type.fields) {
      if (Object.hasOwn(record, field.name)) {record[field.name] = plainAvroValue(field.type, record[field.name]);}
    }
    return record;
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
          const leaf = input.type === 'long' ? avroLong() : Type.forSchema(physical, options);
          logicalTypes.set(leaf, annotation);
          return leaf;
        }
      }
      if (input.type === 'long') {return longType;}
      if (input.type === 'boolean') {return new DatumBooleanType();}
      if (input.type === 'int') {return new DatumIntType();}
      if (input.type === 'enum') {return new DatumEnumType(input, options);}
      if (input.type === 'float') {return new DatumFloatType();}
      if (input.type === 'double') {return new DatumDoubleType();}
      if (input.type === 'bytes') {return new DatumBytesType();}
      if (input.type === 'array') {return new DatumArrayType(input, options);}
      if (input.type === 'string') {return new DatumStringType();}
      if (input.type === 'map') {return new DatumMapType(input, options);}
      if (input.type === 'record' || input.type === 'error') {return literalRecord(input, options);}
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
        const location = invalidPath?.length ? fieldPath(type, invalidPath) : 'root';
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
        const detail = cause instanceof AvroDatumError ? ': ' + cause.message : '';
        throw new AvroDatumError('Unable to decode Avro value' + detail, { cause });
      }
    },
  };
}
