import { createRequire } from 'node:module';
import { isNumberObject } from 'node:util/types';
import { Ajv, type ValidateFunction } from 'ajv';
import { Ajv2019 } from 'ajv/dist/2019.js';
import { Ajv2020 } from 'ajv/dist/2020.js';
import addFormats from 'ajv-formats';
import { includeWellKnownImports } from 'buffers-protocol/compiler';
import { parseRegistryProto as parseProto } from './protobuf-dialect.js';
import { decodeMessage, encodeMessage, ExtensionSet, resolveMessageDescriptor, unknownFieldsSymbol } from 'buffers-protocol/runtime';
import type { ProtoFile, ProtoMessage, SchemaDescriptor } from 'buffers-protocol';
import { assertAvroLogicalReader, compileAvroDatum, type AvroDatum } from './avro-datum.js';
import { expandAvroReferences, type AvroReferenceDefinition } from './avro-references.js';
import { protobufSourceToText } from './protobuf-source.js';
import { compileRegistryProto, includeLogicalProtoImports } from './protobuf-imports.js';
import { checkProtobufReader } from './protobuf-reader.js';
import { normalizeProtobufValue } from './protobuf-value.js';
import { parseSchemaJson, stringifySchemaJson } from './schema-registry/schema/schema-json.js';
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
const compiledSchemaCacheSize = 1024;

function cached<T>(cache: Map<string, T>, key: string, create: () => T): T {
  const previous = cache.get(key);
  if (previous !== undefined) {
    cache.delete(key);
    cache.set(key, previous);
    return previous;
  }
  const value = create();
  if (cache.size >= compiledSchemaCacheSize) cache.delete(cache.keys().next().value!);
  cache.set(key, value);
  return value;
}

function avroDatum(schema: string): AvroDatum {
  return cached(avroCache, schema, () => compileAvroDatum(parseSchemaJson(schema)));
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
    const included = includeWellKnownImports(includeLogicalProtoImports(files));
    const schema = compileRegistryProto(included);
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
  const descriptor = resolveMessageDescriptor(compiled.schema, message.name);
  const normalized = normalizeProtobufValue(compiled.schema, descriptor, value);
  return { payload: encodeMessage(compiled.schema, descriptor, normalized), indexes: message.indexes };
}

export function decodeProtobufDatum(
  source: string, bytes: Uint8Array, indexes: readonly number[], references: Readonly<Record<string, string>> = {},
): { value: Record<string, unknown>; messageName: string } {
  const writer = compileProtobuf(source, references);
  return readProtobuf(writer, writer, bytes, indexes);
}

function readProtobuf(writer: CompiledProto, reader: CompiledProto, bytes: Uint8Array, indexes: readonly number[]) {
  const message = writer.messages.find((item) =>
    item.indexes.length === indexes.length && item.indexes.every((value, index) => value === indexes[index]));
  if (!message) throw new SchemaFrameError('Protobuf message indexes do not match the schema');
  if (reader !== writer) {
    if (!reader.messages.some(item => item.name === message.name)) {
      throw new SchemaFrameError('Protobuf reader lacks message ' + message.name);
    }
    checkProtobufReader(writer.schema, reader.schema, message.name);
    // Dropped fields become opaque bytes to the reader. Check the original contract first.
    decodeMessage(writer.schema, message.name, bytes);
  }
  return {
    value: plainProtobufValue(decodeMessage(reader.schema, message.name, bytes)) as Record<string, unknown>,
    messageName: message.name,
  };
}

function plainProtobufValue(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(plainProtobufValue);
  if (typeof value !== 'object' || value === null) return value;
  const prototype = Object.getPrototypeOf(value) as unknown;
  if (prototype !== null && prototype !== Object.prototype) return value;
  const result = Object.fromEntries(Object.entries(value).flatMap(([key, entry]) =>
    key === '$extensions' && entry instanceof ExtensionSet && entry.size === 0
      ? [] : [[key, plainProtobufValue(entry)]],
  ));
  const unknown = (value as { [unknownFieldsSymbol]?: readonly Uint8Array[] })[unknownFieldsSymbol];
  if (unknown) {Object.defineProperty(result, unknownFieldsSymbol, { value: unknown });}
  return result;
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

// The parser has checked the syntax. Shift the decimal point by the exponent
// and inspect only the digits that belong to the mathematical fraction.
function hasFractionalDigits(source: string): boolean {
  if (!/[.eE]/u.test(source)) return false;
  const [coefficient, exponent = '0'] = source.split(/[eE]/u);
  const [whole, fraction = ''] = coefficient!.split('.');
  const places = fraction.length - Number(exponent);
  return places > 0 && /[1-9]/u.test((whole! + fraction).slice(-places));
}

function checkJsonNumber(_key: string, value: unknown, context?: { source: string }): unknown {
  // JSON.stringify normally unboxes Number objects after the replacer runs.
  if (typeof value === 'object' && isNumberObject(value)) value = Number(value);
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) throw new RangeError('JSON numbers must be finite');
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new RangeError('JSON integer exceeds the safe integer range. Use a string for exact IDs.');
    }
    if (Number.isInteger(value) && context && hasFractionalDigits(context.source)) {
      throw new RangeError('JSON fraction would round to an integer. Use a string for the exact value.');
    }
  }
  return value;
}

function parseJsonDatum(source: string, text: string, references: Readonly<Record<string, string>>): unknown {
  const value: unknown = JSON.parse(text, checkJsonNumber);
  const validate = jsonValidator(source, references);
  if (!validate(value)) throw new Error('JSON Schema validation failed: ' + JSON.stringify(validate.errors));
  return value;
}

export function encodeJsonDatum(source: string, value: unknown, references: Readonly<Record<string, string>> = {}): Uint8Array {
  // Check numbers before stringify turns infinities and NaN into null. Validate
  // the resulting document so getters and toJSON run once, before validation.
  const text = JSON.stringify(value, checkJsonNumber);
  if (text === undefined) throw new Error('Value cannot be serialized as JSON');
  parseJsonDatum(source, text, references);
  return new TextEncoder().encode(text);
}

export function decodeJsonDatum(source: string, bytes: Uint8Array, references: Readonly<Record<string, string>> = {}): unknown {
  return parseJsonDatum(source, new TextDecoder('utf-8', { fatal: true }).decode(bytes), references);
}

/** Registry operations needed to encode and decode records with schema references. */
export type RegistryAccess = Pick<SchemaRegistryClient, 'registerSchema' | 'getSchemaById' | 'getVersion'>;
interface LoadedSchema {
  readonly type: SchemaType;
  readonly source: string;
  readonly references: Readonly<Record<string, string>>;
  readonly rawBytes: boolean;
}

export interface SchemaRegistrySerdeOptions {
  cacheSize?: number;
}

export interface SchemaVersionSelection {
  readonly subject: string;
  readonly version: number;
}

export interface SchemaDecodeOptions {
  /** Subject used to resolve the writer ID within its registry context. */
  readonly subject?: string;
  /** Resolve every event against this fixed reader version. */
  readonly reader?: SchemaVersionSelection;
}

interface PinnedSchema {
  readonly id: number;
  readonly schema: LoadedSchema;
}

function checkVersion(subject: string, version: number): void {
  if (typeof subject !== 'string' || !subject.trim()) throw new TypeError('Expected a schema subject');
  if (!Number.isInteger(version) || version < 1 || version > 0x7fff_ffff) {
    throw new RangeError('Expected a positive schema version');
  }
}

function loadCached<T>(
  entries: Map<string, Promise<T>>, key: string, limit: number, load: () => Promise<T>,
): Promise<T> {
  const hit = entries.get(key);
  if (hit) {
    entries.delete(key);
    entries.set(key, hit);
    return hit;
  }
  const pending = load();
  if (entries.size >= limit) entries.delete(entries.keys().next().value!);
  entries.set(key, pending);
  void pending.catch(() => { if (entries.get(key) === pending) entries.delete(key); });
  return pending;
}

export interface DecodedMessage<T = unknown> {
  schemaId: number;
  schemaType: SchemaType;
  value: T;
  messageName?: string;
  reader?: SchemaVersionSelection & { readonly id: number };
}

/** Register and decode Confluent framed messages using the schema ID in each message. */
export class SchemaRegistrySerde {
  private readonly registrations = new Map<string, Promise<number>>();
  private readonly schemas = new Map<string, Promise<LoadedSchema>>();
  private readonly versions = new Map<string, Promise<PinnedSchema>>();
  private readonly cacheSize: number;

  constructor(private readonly client: RegistryAccess, options: SchemaRegistrySerdeOptions = {}) {
    this.cacheSize = options.cacheSize ?? 1024;
    if (!Number.isSafeInteger(this.cacheSize) || this.cacheSize < 1) {
      throw new RangeError('Serde cacheSize must be a positive integer');
    }
  }

  async encode(
    subject: string, request: RegisterSchemaRequest, value: unknown, options: { messageName?: string } = {},
  ): Promise<Uint8Array | null> {
    if (value === null) return null;
    const key = JSON.stringify([subject, request]);
    const id = await loadCached(this.registrations, key, this.cacheSize,
      () => this.client.registerSchema(subject, request).then(({ id }) => id));
    return this.write(id, await this.load(id, subject), value, options.messageName);
  }

  /** Encode against an already registered version without registering another schema. */
  async encodeVersion(
    subject: string, version: number, value: unknown, options: { messageName?: string } = {},
  ): Promise<Uint8Array | null> {
    if (value === null) return null;
    const { messageName } = options;
    const { id, schema } = await this.version(subject, version);
    return this.write(id, schema, value, messageName);
  }

  private write(id: number, schema: LoadedSchema, value: unknown, messageName?: string): Uint8Array {
    if (schema.rawBytes) {
      if (!(value instanceof Uint8Array)) throw new Error('Avro bytes must be a Uint8Array');
      return encodeConfluentFrame(id, value);
    }
    if (schema.type === 'PROTOBUF') {
      if (typeof value !== 'object' || Array.isArray(value)) throw new Error('Protobuf value must be an object');
      const { payload, indexes } = encodeProtobufDatum(
        schema.source, value as Record<string, unknown>, messageName, schema.references,
      );
      return encodeConfluentFrame(id, payload, indexes);
    }
    const payload = schema.type === 'JSON'
      ? encodeJsonDatum(schema.source, value, schema.references)
      : encodeAvroDatum(schema.source, value);
    return encodeConfluentFrame(id, payload);
  }

  decode<T>(bytes: Uint8Array | null, options: SchemaDecodeOptions & {
    validate: (value: unknown) => T;
  }): Promise<DecodedMessage<Awaited<T>> | null>;
  decode(bytes: Uint8Array | null, options?: SchemaDecodeOptions): Promise<DecodedMessage | null>;
  async decode(bytes: Uint8Array | null, options: SchemaDecodeOptions & {
    validate?: (value: unknown) => unknown;
  } = {}): Promise<DecodedMessage | null> {
    if (bytes === null) return null;
    const { validate, reader: selected, subject = selected?.subject } = options;
    const id = readConfluentSchemaId(bytes);
    const selection = selected === undefined ? undefined : { subject: selected.subject, version: selected.version };
    const pinned = selection && await this.version(selection.subject, selection.version);
    const writer = pinned && pinned.id === id && subject === selection?.subject
      ? pinned.schema : await this.load(id, subject);
    const reader = pinned?.schema ?? writer;
    if (writer.type !== reader.type) throw new SchemaFrameError('Reader and writer schema types differ');
    const frame = decodeConfluentFrame(bytes, writer.type === 'PROTOBUF');
    if (frame.schemaId !== id) throw new SchemaFrameError('Schema ID changed while loading the frame');
    const message: DecodedMessage = { schemaId: id, schemaType: writer.type, value: undefined };
    if (selection && pinned) message.reader = { ...selection, id: pinned.id };
    if (writer.type === 'PROTOBUF') {
      const compiled = compileProtobuf(writer.source, writer.references);
      const decoded = readProtobuf(compiled, writer === reader ? compiled : compileProtobuf(reader.source, reader.references),
        frame.payload, frame.indexes!);
      message.value = decoded.value;
      message.messageName = decoded.messageName;
    } else if (writer.type === 'JSON') {
      message.value = decodeJsonDatum(writer.source, frame.payload, writer.references);
      if (reader !== writer) {
        const check = jsonValidator(reader.source, reader.references);
        if (!check(message.value)) throw new Error('JSON reader schema validation failed: ' + JSON.stringify(check.errors));
      }
    } else if (writer.rawBytes && reader.rawBytes) {
      if (writer.source !== reader.source) assertAvroLogicalReader(avroDatum(writer.source), avroDatum(reader.source));
      message.value = new Uint8Array(frame.payload);
    } else if (reader === writer) {
      message.value = decodeAvroDatum(writer.source, frame.payload);
    } else {
      const original = avroDatum(writer.source);
      // Confluent top-level bytes omit the Avro length prefix.
      message.value = avroDatum(reader.source).decode(writer.rawBytes ? original.encode(frame.payload) : frame.payload, original);
    }
    if (validate) message.value = await validate(message.value);
    return message;
  }

  private version(subject: string, version: number): Promise<PinnedSchema> {
    checkVersion(subject, version);
    return loadCached(this.versions, JSON.stringify([subject, version]), this.cacheSize, async () => {
      const response = await this.client.getVersion(subject, version);
      if (response.version !== version || !Number.isInteger(response.id) || response.id < 0 || response.id > 0x7fff_ffff) {
        throw new SchemaFrameError('Unexpected version or schema ID from registry');
      }
      return { id: response.id, schema: await this.resolve(response, subject) };
    });
  }

  private load(id: number, subject?: string): Promise<LoadedSchema> {
    const context = subject?.match(/^:([^:]*):/u)?.[1] ?? '.';
    const key = JSON.stringify([context === '' ? '.' : context, id]);
    return loadCached(this.schemas, key, this.cacheSize, () =>
      this.client.getSchemaById(id, subject === undefined ? {} : { subject })
        .then((response) => this.resolve(response, subject)));
  }

  private async resolve(response: SchemaLookupResponse, subject?: string): Promise<LoadedSchema> {
    const type = response.schemaType ?? 'AVRO';
    const references: Record<string, string> = Object.create(null) as Record<string, string>;
    const seen = new Set<string>();
    const definitions: AvroReferenceDefinition[] = [];
    const visit = async (entries: readonly SchemaReference[], parent?: string): Promise<void> => {
      for (const reference of entries) {
        const context = parent?.match(/^:([^:]+):/u)?.[1];
        const qualified = context && context !== '.' && !reference.subject.startsWith(':')
          ? `:${context}:${reference.subject}` : reference.subject;
        const key = JSON.stringify([reference.name, qualified, reference.version]);
        if (seen.has(key)) continue;
        seen.add(key);
        const resolved = await this.client.getVersion(qualified, reference.version);
        if ((resolved.schemaType ?? 'AVRO') !== type) throw new Error('Schema reference type differs: ' + reference.name);
        references[reference.name] = resolved.schema;
        if (type === 'AVRO') definitions.push({ name: reference.name, schema: parseSchemaJson(resolved.schema) });
        await visit(resolved.references ?? [], qualified);
      }
    };
    await visit(response.references ?? [], subject);
    const source = type === 'AVRO' && definitions.length
      ? stringifySchemaJson(expandAvroReferences(parseSchemaJson(response.schema), definitions))
      : response.schema;
    const avroSchema: unknown = type === 'AVRO' ? JSON.parse(source) : undefined;
    const rawBytes = avroSchema === 'bytes' ||
      (typeof avroSchema === 'object' && avroSchema !== null && 'type' in avroSchema && avroSchema.type === 'bytes');
    return { type, source, references, rawBytes };
  }
}
