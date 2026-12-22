import { createRequire } from 'node:module';
import { Ajv, type ValidateFunction } from 'ajv';
import { Ajv2019 } from 'ajv/dist/2019.js';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import type { AvroSchema } from 'avro-type';
import { compileProtoFiles, includeWellKnownImports, parseProto } from 'buffers-protocol/compiler';
import { decodeMessage, encodeMessage, ExtensionSet } from 'buffers-protocol/runtime';
import type { ProtoFile, ProtoMessage, SchemaDescriptor } from 'buffers-protocol';
import { compileAvroDatum, type AvroDatum } from './avro-datum.js';
import { expandAvroReferences, type AvroReferenceDefinition } from './avro-references.js';
import { protobufSourceToText } from './protobuf-source.js';
import {
  decodeConfluentFrame, encodeConfluentFrame, readConfluentSchemaId, SchemaFrameError,
} from './frame.js';
import type { SchemaRegistryClient, SchemaLookupResponse } from './schema-registry/client.js';
import type { RegisterSchemaRequest, SchemaReference, SchemaType } from './schema-registry/domain/types.js';

export * from './frame.js';
export { expandAvroReferences, type AvroReferenceDefinition } from './avro-references.js';
export { protobufSourceToText } from './protobuf-source.js';

const require = createRequire(import.meta.url);
const draft04 = require('ajv-draft-04') as {
  default: new (options: ConstructorParameters<typeof Ajv>[0]) => Ajv;
};
const draft06 = require('ajv/dist/refs/json-schema-draft-06.json') as object;
const avroCache = new Map<string, AvroDatum>();
const protoCache = new Map<string, CompiledProto>();
const jsonCache = new Map<string, ValidateFunction>();

function cached<T>(cache: Map<string, T>, key: string, create: () => T): T {
  const previous = cache.get(key);
  if (previous !== undefined) return previous;
  const value = create();
  if (cache.size >= 256) cache.delete(cache.keys().next().value!);
  cache.set(key, value);
  return value;
}

function avroDatum(schema: string): AvroDatum {
  return cached(avroCache, schema, () => compileAvroDatum(JSON.parse(schema) as AvroSchema));
}

export function validateAvroSchema(schema: string): void {
  avroDatum(schema);
}

export function encodeAvroDatum(schema: string, value: unknown): Uint8Array {
  return avroDatum(schema).encode(value);
}

export function decodeAvroDatum(schema: string, bytes: Uint8Array): unknown {
  return avroDatum(schema).decode(bytes);
}

interface ProtoMessageInfo {
  readonly name: string;
  readonly indexes: readonly number[];
}

interface CompiledProto {
  readonly schema: SchemaDescriptor;
  readonly messages: readonly ProtoMessageInfo[];
}

function compileProtobuf(source: string, references: Readonly<Record<string, string>>): CompiledProto {
  const key = JSON.stringify([source, Object.entries(references).sort(([a], [b]) => a.localeCompare(b))]);
  return cached(protoCache, key, () => {
    const root = parseProto(protobufSourceToText(source), 'schema.proto');
    const files: ProtoFile[] = [root];
    for (const [name, text] of Object.entries(references)) files.push(parseProto(protobufSourceToText(text), name));
    const schema = compileProtoFiles(includeWellKnownImports(files));
    const messages: ProtoMessageInfo[] = [];
    const collect = (declarations: readonly ProtoMessage[], prefix: string, parents: readonly number[]): void => {
      declarations.forEach((message, index) => {
        const name = prefix ? prefix + '.' + message.name : message.name;
        const indexes = [...parents, index];
        messages.push({ name, indexes });
        collect(message.messages, name, indexes);
      });
    };
    collect(root.declarations.filter((item): item is ProtoMessage => item.kind === 'message'), root.packageName ?? '', []);
    if (!messages.length) throw new Error('Protobuf schema must declare a message');
    return { schema, messages };
  });
}

export function encodeProtobufDatum(
  source: string, value: Record<string, unknown>, messageName?: string, references: Readonly<Record<string, string>> = {},
): { payload: Uint8Array; indexes: readonly number[] } {
  const compiled = compileProtobuf(source, references);
  const message = messageName
    ? compiled.messages.find((item) => item.name === messageName.replace(/^\./u, ''))
    : compiled.messages[0];
  if (!message) throw new Error('Protobuf message not found: ' + String(messageName));
  return { payload: encodeMessage(compiled.schema, message.name, value), indexes: message.indexes };
}

export function decodeProtobufDatum(
  source: string, bytes: Uint8Array, indexes: readonly number[], references: Readonly<Record<string, string>> = {},
): { value: Record<string, unknown>; messageName: string } {
  const compiled = compileProtobuf(source, references);
  const message = compiled.messages.find((item) =>
    item.indexes.length === indexes.length && item.indexes.every((value, index) => value === indexes[index]));
  if (!message) throw new SchemaFrameError('Protobuf message indexes do not match the schema');
  return {
    value: plainProtobufValue(decodeMessage(compiled.schema, message.name, bytes)) as Record<string, unknown>,
    messageName: message.name,
  };
}

function plainProtobufValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(plainProtobufValue);
  if (typeof value !== 'object' || value === null) return value;
  const prototype = Object.getPrototypeOf(value) as unknown;
  if (prototype !== null && prototype !== Object.prototype) return value;
  return Object.fromEntries(Object.entries(value).flatMap(([key, entry]) =>
    key === '$extensions' && entry instanceof ExtensionSet && entry.size === 0
      ? [] : [[key, plainProtobufValue(entry)]],
  ));
}

function jsonValidator(source: string, references: Readonly<Record<string, string>>): ValidateFunction {
  const key = JSON.stringify([source, Object.entries(references).sort(([a], [b]) => a.localeCompare(b))]);
  return cached(jsonCache, key, () => {
    const schema = JSON.parse(source) as boolean | Record<string, unknown>;
    const dialect = typeof schema === 'object' && typeof schema['$schema'] === 'string' ? schema['$schema'] : '';
    const options = { allErrors: true, strict: false };
    const validator = dialect.includes('draft-04') || dialect.includes('draft/04')
      ? new draft04.default(options)
      : dialect.includes('2019-09') ? new Ajv2019(options)
      : dialect.includes('2020-12') ? new Ajv2020(options) : new Ajv(options);
    if (dialect.includes('draft-06') || dialect.includes('draft/06')) validator.addMetaSchema(draft06);
    (addFormats as unknown as (instance: Ajv) => void)(validator);
    for (const [name, text] of Object.entries(references)) validator.addSchema(JSON.parse(text) as object, name);
    return validator.compile(schema);
  });
}

function validateJson(source: string, value: unknown, references: Readonly<Record<string, string>>): void {
  const validate = jsonValidator(source, references);
  if (!validate(value)) throw new Error('JSON Schema validation failed: ' + JSON.stringify(validate.errors));
}

export function encodeJsonDatum(source: string, value: unknown, references: Readonly<Record<string, string>> = {}): Uint8Array {
  validateJson(source, value, references);
  const text = JSON.stringify(value);
  if (text === undefined) throw new Error('Value cannot be serialized as JSON');
  return new TextEncoder().encode(text);
}

export function decodeJsonDatum(source: string, bytes: Uint8Array, references: Readonly<Record<string, string>> = {}): unknown {
  const value: unknown = JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(bytes));
  validateJson(source, value, references);
  return value;
}

type RegistryAccess = Pick<SchemaRegistryClient, 'registerSchema' | 'getSchemaById' | 'getVersion'>;
interface LoadedSchema {
  readonly type: SchemaType;
  readonly source: string;
  readonly references: Readonly<Record<string, string>>;
  readonly rawBytes: boolean;
}

/** Register and decode Confluent framed messages using the schema ID in each message. */
export class SchemaRegistrySerde {
  private readonly registrations = new Map<string, Promise<number>>();
  private readonly schemas = new Map<number, Promise<LoadedSchema>>();

  constructor(private readonly client: RegistryAccess) {}

  async encode(
    subject: string, request: RegisterSchemaRequest, value: unknown, options: { messageName?: string } = {},
  ): Promise<Uint8Array | null> {
    if (value === null) return null;
    const key = JSON.stringify([subject, request]);
    let registration = this.registrations.get(key);
    if (!registration) {
      registration = this.client.registerSchema(subject, request).then(({ id }) => id);
      if (this.registrations.size >= 256) this.registrations.delete(this.registrations.keys().next().value!);
      this.registrations.set(key, registration);
      void registration.catch(() => this.registrations.delete(key));
    }
    const id = await registration;
    const schema = await this.load(id);
    if (schema.rawBytes) {
      if (!(value instanceof Uint8Array)) throw new Error('Avro bytes must be a Uint8Array');
      return encodeConfluentFrame(id, value);
    }
    if (schema.type === 'PROTOBUF') {
      if (typeof value !== 'object' || Array.isArray(value)) throw new Error('Protobuf value must be an object');
      const { payload, indexes } = encodeProtobufDatum(
        schema.source, value as Record<string, unknown>, options.messageName, schema.references,
      );
      return encodeConfluentFrame(id, payload, indexes);
    }
    const payload = schema.type === 'JSON'
      ? encodeJsonDatum(schema.source, value, schema.references)
      : encodeAvroDatum(schema.source, value);
    return encodeConfluentFrame(id, payload);
  }

  async decode(bytes: Uint8Array | null): Promise<{
    schemaId: number; schemaType: SchemaType; value: unknown; messageName?: string;
  } | null> {
    if (bytes === null) return null;
    const id = readConfluentSchemaId(bytes);
    const schema = await this.load(id);
    const frame = decodeConfluentFrame(bytes, schema.type === 'PROTOBUF');
    if (schema.rawBytes) return { schemaId: id, schemaType: schema.type, value: frame.payload };
    if (schema.type === 'PROTOBUF') {
      const decoded = decodeProtobufDatum(schema.source, frame.payload, frame.indexes!, schema.references);
      return { schemaId: id, schemaType: schema.type, ...decoded };
    }
    const value = schema.type === 'JSON'
      ? decodeJsonDatum(schema.source, frame.payload, schema.references)
      : decodeAvroDatum(schema.source, frame.payload);
    return { schemaId: id, schemaType: schema.type, value };
  }

  private load(id: number): Promise<LoadedSchema> {
    let pending = this.schemas.get(id);
    if (!pending) {
      pending = this.client.getSchemaById(id).then((response) => this.resolve(response));
      if (this.schemas.size >= 256) this.schemas.delete(this.schemas.keys().next().value!);
      this.schemas.set(id, pending);
      void pending.catch(() => this.schemas.delete(id));
    }
    return pending;
  }

  private async resolve(response: SchemaLookupResponse): Promise<LoadedSchema> {
    const type = response.schemaType ?? 'AVRO';
    const references: Record<string, string> = Object.create(null) as Record<string, string>;
    const seen = new Set<string>();
    const definitions: AvroReferenceDefinition[] = [];
    const visit = async (entries: readonly SchemaReference[]): Promise<void> => {
      for (const reference of entries) {
        const key = JSON.stringify([reference.name, reference.subject, reference.version]);
        if (seen.has(key)) continue;
        seen.add(key);
        const resolved = await this.client.getVersion(reference.subject, reference.version);
        if ((resolved.schemaType ?? 'AVRO') !== type) throw new Error('Schema reference type differs: ' + reference.name);
        references[reference.name] = resolved.schema;
        if (type === 'AVRO') definitions.push({ name: reference.name, schema: JSON.parse(resolved.schema) as unknown });
        await visit(resolved.references ?? []);
      }
    };
    await visit(response.references ?? []);
    const source = type === 'AVRO' && definitions.length
      ? JSON.stringify(expandAvroReferences(JSON.parse(response.schema) as unknown, definitions))
      : response.schema;
    const avroSchema: unknown = type === 'AVRO' ? JSON.parse(source) : undefined;
    const rawBytes = avroSchema === 'bytes' ||
      (typeof avroSchema === 'object' && avroSchema !== null && 'type' in avroSchema && avroSchema.type === 'bytes');
    return { type, source, references, rawBytes };
  }
}
