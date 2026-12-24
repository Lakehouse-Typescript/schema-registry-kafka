import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryClient } from '../dist/client.js';
import { createRegistryState, InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';
import {
  decodeAvroDatum, decodeProtobufDatum, encodeAvroDatum, encodeConfluentFrame, encodeProtobufDatum, SchemaRegistrySerde,
} from '../dist/serde.js';
import { AvroSchemaProvider, JsonSchemaProvider, ProtobufSchemaProvider } from '../dist/schema-registry/index.js';
import { applyRegistryRecord, diffRegistryState, recordsForRegistryState } from '../dist/schema-registry/storage/kafka-format.js';

const record = (name, fields) => JSON.stringify({ type: 'record', name, fields });

async function registry(t) {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await service.close();});
  const url = 'http://127.0.0.1:' + server.server.address().port;
  return { service, url, client: new SchemaRegistryClient({ baseUrl: url }) };
}

test('serde resolves colliding IDs and relative references in their subject context', async (t) => {
  const { client } = await registry(t);
  const serde = new SchemaRegistrySerde(client);
  const alpha = record('Alpha', [{ name: 'account', type: 'string' }]);
  const beta = record('Beta', [{ name: 'count', type: 'int' }]);
  const first = await serde.encode(':alpha:orders', { schema: alpha }, { account: 'A' });
  const second = await serde.encode(':beta:orders', { schema: beta }, { count: 7 });
  const a = await serde.decode(first, { subject: ':alpha:orders' });
  const b = await serde.decode(second, { subject: ':beta:orders' });
  assert.equal(a.schemaId, b.schemaId);
  assert.deepEqual(a.value, { account: 'A' });
  assert.deepEqual(b.value, { count: 7 });

  await client.registerSchema(':alpha:detail', { schema: record('Detail', [{ name: 'id', type: 'string' }]) });
  const schema = record('Order', [{ name: 'detail', type: 'Detail' }]);
  const frame = await serde.encode(':alpha:with-reference', {
    schema, references: [{ name: 'Detail', subject: 'detail', version: 1 }],
  }, { detail: { id: 'D' } });
  assert.deepEqual((await serde.decode(frame, { subject: ':alpha:with-reference' })).value, { detail: { id: 'D' } });
});

test('raw bytes are copied and the default cache retains more than 256 IDs', async () => {
  let calls = 0;
  const serde = new SchemaRegistrySerde({
    async getSchemaById() {calls += 1; return { schema: '"bytes"' };},
    async registerSchema() {throw new Error('unexpected registration');},
    async getVersion() {throw new Error('unexpected reference');},
  });
  const frame = encodeConfluentFrame(1, Uint8Array.of(1, 2, 3));
  const decoded = await serde.decode(frame);
  frame[5] = 99;
  assert.deepEqual([...decoded.value], [1, 2, 3]);
  for (let id = 2; id <= 257; id += 1) {await serde.decode(encodeConfluentFrame(id, Uint8Array.of(1)));}
  await serde.decode(encodeConfluentFrame(1, Uint8Array.of(1)));
  assert.equal(calls, 257);
});

test('Avro handles numeric longs, maps, ambiguous unions and field errors', () => {
  const schema = record('Order', [
    { name: 'count', type: 'long' },
    { name: 'values', type: { type: 'map', values: 'long' } },
    { name: 'choice', type: ['int', 'long'] },
  ]);
  const bytes = encodeAvroDatum(schema, { count: 42, values: new Map([['x', 9223372036854775807n]]), choice: 9n });
  assert.deepEqual(decodeAvroDatum(schema, bytes), { count: 42n, values: { x: 9223372036854775807n }, choice: 9n });
  assert.throws(() => encodeAvroDatum(schema, { count: 'bad', values: {}, choice: 1 }),
    (error) => error.name === 'AvroDatumError' && error.message.includes('count'));
  assert.throws(() => encodeAvroDatum(schema, { count: 1, values: {}, choice: 1, typo: true }));
  const provider = new AvroSchemaProvider();
  const duplicate = '{"type":"record","name":"R","fields":[{"name":"a","type":{"type":"record","name":"D","fields":[]}},' +
    '{"name":"b","type":{"type":"record","name":"D","fields":[]}}]}';
  assert.throws(() => provider.parse(duplicate), /Duplicate Avro name/u);
  const before = provider.parse('{"type":"record","name":"R","namespace":"old","fields":[]}');
  const after = provider.parse('{"type":"record","name":"R","namespace":"new","fields":[]}');
  assert.equal(provider.checkCompatibility(before, after).isCompatible, true);
});

test('Protobuf preserves field aliases, oneofs, logical imports and proto3 options', () => {
  const source = `syntax = "proto3";
    import "google/protobuf/descriptor.proto";
    import "google/type/date.proto";
    import "confluent/type/decimal.proto";
    extend google.protobuf.FieldOptions { string label = 50001; }
    message Order {
      string my_field = 1 [(label) = "customer"];
      oneof choice { int32 x = 2; string y = 3; }
      google.type.Date date = 4;
      confluent.type.Decimal amount = 5;
    }`;
  assert.doesNotThrow(() => new ProtobufSchemaProvider().parse(source));
  const encoded = encodeProtobufDatum(source, {
    my_field: 'value', x: 7, date: { year: 2026 }, amount: { value: Uint8Array.of(12) },
  });
  const result = decodeProtobufDatum(source, encoded.payload, encoded.indexes).value;
  assert.equal(result.myField, 'value');
  assert.deepEqual(result.choice, { case: 'x', value: 7 });
  assert.equal(result.date.year, 2026);
  assert.deepEqual([...result.amount.value], [12]);
  assert.throws(() => encodeProtobufDatum(source, { x: 7, y: 'both' }), /Multiple values/u);
  assert.throws(() => encodeProtobufDatum(source, { typo: 1 }), /Unknown Protobuf field/u);
  assert.doesNotThrow(() => encodeProtobufDatum(source, { choice: { case: 'x', value: 7 } }));
  const nested = 'syntax="proto3"; import "google/protobuf/descriptor.proto"; ' +
    'message Outer { extend google.protobuf.FieldOptions { string label = 50002; } ' +
    'string id = 1 [(Outer.label)="x"]; }';
  assert.doesNotThrow(() => new ProtobufSchemaProvider().parse(nested));
});

test('JSON Schema compatibility preserves large numbers and handles widening and closed objects', () => {
  const provider = new JsonSchemaProvider();
  const compare = (a, b) => provider.checkCompatibility(provider.parse(JSON.stringify(a)), provider.parse(JSON.stringify(b)));
  assert.equal(compare({ type: 'integer' }, { type: 'number' }).isCompatible, true);
  assert.equal(compare({ oneOf: [{ type: 'string' }] },
    { oneOf: [{ type: 'string' }, { type: 'integer' }] }).isCompatible, true);
  assert.equal(compare({ type: 'string' }, { type: 'string', deprecated: true, 'x-owner': 'team' }).isCompatible, true);
  assert.equal(compare({ type: 'object', additionalProperties: false, properties: { id: { type: 'string' } } },
    { type: 'object', additionalProperties: false }).isCompatible, false);
  const source = '{"type":"integer","maximum":9223372036854775807}';
  assert.match(provider.parse(source, true).canonical, /9223372036854775807/u);
  assert.equal(provider.checkCompatibility(provider.parse(source),
    provider.parse(source.replace('5807', '5806'))).isCompatible, false);
});

test('shared JSON Schema references remain usable through compatibility checks', () => {
  const definitions = { T0: { type: 'string' } };
  for (let index = 1; index <= 14; index += 1) {
    const ref = { $ref: '#/$defs/T' + (index - 1) };
    definitions['T' + index] = { type: 'object', properties: { left: ref, right: ref } };
  }
  const provider = new JsonSchemaProvider();
  const parsed = provider.parse(JSON.stringify({ $defs: definitions, $ref: '#/$defs/T14' }));
  assert.equal(provider.checkCompatibility(parsed, parsed).isCompatible, true);
});

test('JSON Schema compatibility follows Confluent composition and inferred types', () => {
  const provider = new JsonSchemaProvider();
  const compare = (writer, reader) => provider.checkCompatibility(
    provider.parse(JSON.stringify(writer)), provider.parse(JSON.stringify(reader)),
  ).isCompatible;
  assert.equal(compare({ minimum: 0 }, { type: 'number' }), true);
  assert.equal(compare({ const: 'a' }, { enum: ['a', 'b'] }), false);
  assert.equal(compare({ enum: ['a'] }, { const: 'a' }), false);
  const intersection = { allOf: [{ type: 'number' }, { minimum: 0 }] };
  const number = { type: 'number', minimum: 0 };
  assert.equal(compare(intersection, number), true);
  assert.equal(compare(number, intersection), false);
  assert.equal(compare({ oneOf: [{ type: 'number' }, { type: 'null' }] },
    { anyOf: [{ type: 'number' }, { type: 'null' }] }), true);
  const nullable = { type: ['string', 'null'] };
  const constrained = { ...nullable, minLength: 2 };
  assert.equal(compare(constrained, nullable), true);
  assert.equal(compare(nullable, constrained), false);
});

test('JSON Schema compatibility checks typed additional and patterned properties', () => {
  const provider = new JsonSchemaProvider();
  const compare = (writer, reader) => provider.checkCompatibility(
    provider.parse(JSON.stringify(writer)), provider.parse(JSON.stringify(reader)),
  ).isCompatible;
  const named = { type: 'object', properties: { id: { type: 'string' } } };
  assert.equal(compare({ type: 'object' }, { type: 'object', additionalProperties: { type: 'string' } }), false);
  const closed = { ...named, additionalProperties: false };
  assert.equal(compare(named, { type: 'object', additionalProperties: { type: 'string' } }), false);
  assert.equal(compare(closed, { type: 'object', additionalProperties: { type: 'string' } }), true);
  assert.equal(compare(closed, { type: 'object', additionalProperties: { type: 'number' } }), false);
  assert.equal(compare({ type: 'object', patternProperties: { '^id': { type: 'string' } } }, named), true);
});

test('NONE permits a schema type change', async (t) => {
  const { service } = await registry(t);
  await service.register('orders', { schema: '"string"' });
  await service.putConfig({ compatibilityLevel: 'NONE' }, 'orders');
  const changed = await service.register('orders', { schemaType: 'JSON', schema: '{"type":"object"}' });
  assert.equal(changed.version, 2);
});

test('context-independent subject names and imported IDs survive record replay', async (t) => {
  const { service } = await registry(t);
  const schema = { schema: '"string"' };
  for (const subject of ['__proto__', 'constructor', 'toString']) {
    const registered = await service.register(subject, schema);
    assert.equal((await service.getVersion(subject, 1)).id, registered.id);
    await service.putConfig({ compatibilityLevel: 'NONE' }, subject);
  }
  await service.putMode('IMPORT', 'migrated');
  const imported = await service.register('migrated', { ...schema, id: 77, version: 1 });
  assert.equal(imported.id, 77);
  assert.equal((await service.getSchema(77, 'migrated')).schema, '"string"');
  const original = await service.store.read((state) => state);
  const replay = createRegistryState();
  for (const { key, value } of recordsForRegistryState(original)) {
    applyRegistryRecord(replay, key, value ?? undefined, undefined, { strict: true });
  }
  for (const subject of ['__proto__', 'constructor', 'toString', 'migrated']) {
    assert.equal(replay.subjects[subject][0].id, original.subjects[subject][0].id);
  }
  const changed = structuredClone(original);
  changed.subjects.constructor[0].deleted = true;
  const records = diffRegistryState(original, changed);
  assert.equal(records.length, 1);
  assert.equal(JSON.parse(records[0].key).subject, 'constructor');
});

test('REST configuration and schema text match Confluent response shapes', async (t) => {
  const { client, url } = await registry(t);
  assert.deepEqual(await client.putConfig({ compatibilityLevel: 'FULL' }, 'orders'), { compatibilityLevel: 'FULL' });
  const put = await fetch(url + '/config/orders', {
    method: 'PUT', headers: { 'content-type': 'application/json' }, body: '{"compatibility":"BACKWARD"}',
  });
  assert.deepEqual(await put.json(), { compatibility: 'BACKWARD' });
  const registered = await client.registerSchema('orders', { schema: '"string"' });
  const raw = await fetch(url + '/schemas/ids/' + registered.id + '/schema');
  assert.equal(await raw.text(), '"string"');
  assert.equal(await client.getSchemaStringById(registered.id), '"string"');
  assert.equal(await client.getSchemaByVersion('orders', 1), '"string"');
  assert.equal(await client.deleteConfig('orders'), 'BACKWARD');
});
