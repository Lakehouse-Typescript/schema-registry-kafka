import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeAvroDatum, decodeConfluentFrame, decodeJsonDatum, decodeProtobufDatum,
  encodeAvroDatum, encodeConfluentFrame, encodeJsonDatum, encodeProtobufDatum,
  hasConfluentFrame, SchemaFrameError, SchemaRegistrySerde,
} from '../dist/serde.js';
import { SchemaRegistryClient } from '../dist/client.js';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/server.js';

const avro = JSON.stringify({
  type: 'record', name: 'Order', fields: [{ name: 'id', type: 'string' }],
});
const avroV2 = JSON.stringify({
  type: 'record', name: 'Order',
  fields: [{ name: 'id', type: 'string' }, { name: 'note', type: ['null', 'string'], default: null }],
});
const json = JSON.stringify({
  type: 'object', properties: { id: { type: 'string', format: 'email' } }, required: ['id'],
});
const proto = 'syntax = "proto3"; package example; message First { string id = 1; message Inner { int32 count = 1; } } message Second { string name = 1; }';

test('frames schema IDs and Protobuf message indexes', () => {
  const payload = Uint8Array.of(7, 8);
  for (const indexes of [[0], [1], [0, 1], [130, 2]]) {
    const bytes = encodeConfluentFrame(1234, payload, indexes);
    assert.equal(hasConfluentFrame(bytes), true);
    assert.deepEqual(decodeConfluentFrame(bytes, true), { schemaId: 1234, indexes, payload });
  }
  assert.deepEqual([...encodeConfluentFrame(42, payload, [0])], [0, 0, 0, 0, 42, 0, 7, 8]);
  assert.deepEqual(decodeConfluentFrame(encodeConfluentFrame(9, payload)), { schemaId: 9, payload });
  assert.equal(hasConfluentFrame(Uint8Array.of(0, 1)), false);
  for (const invalid of [Uint8Array.of(), Uint8Array.of(1, 0, 0, 0, 1)]) {
    assert.throws(() => decodeConfluentFrame(invalid), SchemaFrameError);
  }
  for (const prefix of [[], [1], [2], [2, 1], [255, 255, 255, 255, 255]]) {
    const bytes = Uint8Array.from([0, 0, 0, 0, 1, ...prefix]);
    assert.throws(() => decodeConfluentFrame(bytes, true), SchemaFrameError);
  }
  assert.throws(() => encodeConfluentFrame(-1, payload), SchemaFrameError);
  assert.throws(() => encodeConfluentFrame(1, payload, []), SchemaFrameError);
});

test('encodes and decodes Avro, JSON Schema and Protobuf datums', () => {
  assert.equal(decodeAvroDatum(avro, encodeAvroDatum(avro, { id: 'one' })).id, 'one');
  assert.deepEqual(decodeJsonDatum(json, encodeJsonDatum(json, { id: 'a@example.com' })), { id: 'a@example.com' });
  assert.throws(() => encodeJsonDatum(json, { id: 'invalid' }), /validation failed/u);
  assert.throws(() => decodeJsonDatum(json, new TextEncoder().encode('{"id":2}')), /validation failed/u);
  for (const [name, value, indexes] of [
    ['example.First', { id: 'one' }, [0]],
    ['example.First.Inner', { count: 42 }, [0, 0]],
    ['example.Second', { name: 'two' }, [1]],
  ]) {
    const encoded = encodeProtobufDatum(proto, value, name);
    assert.deepEqual(encoded.indexes, indexes);
    assert.deepEqual(decodeProtobufDatum(proto, encoded.payload, indexes), { value, messageName: name });
  }
  assert.throws(() => decodeProtobufDatum(proto, new Uint8Array(), [8]), SchemaFrameError);
  assert.throws(() => encodeProtobufDatum(proto, {}, 'missing'));
});

test('validates JSON Schema dialects and registered references', () => {
  for (const dialect of [
    'http://json-schema.org/draft-04/schema#',
    'http://json-schema.org/draft-06/schema#',
    'http://json-schema.org/draft-07/schema#',
    'https://json-schema.org/draft/2019-09/schema',
    'https://json-schema.org/draft/2020-12/schema',
  ]) {
    const schema = JSON.stringify({ $schema: dialect, $ref: 'item.json' });
    const references = { 'item.json': '{"type":"integer"}' };
    assert.equal(decodeJsonDatum(schema, encodeJsonDatum(schema, 42, references), references), 42);
    assert.throws(() => encodeJsonDatum(schema, 'bad', references), /validation failed/u);
  }
});

test('uses the ID in each record across schema evolution and handles tombstones', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => { await server.close(); await store.close(); });
  const address = server.server.address();
  assert.ok(address && typeof address !== 'string');
  const client = new SchemaRegistryClient({ baseUrl: 'http://127.0.0.1:' + address.port });
  const serde = new SchemaRegistrySerde(client);
  const first = await serde.encode('orders-value', { schema: avro }, { id: 'old' });
  const second = await serde.encode('orders-value', { schema: avroV2 }, { id: 'new', note: 'added' });
  const oldRecord = await serde.decode(first);
  const newRecord = await serde.decode(second);
  assert.notEqual(oldRecord.schemaId, newRecord.schemaId);
  assert.equal(oldRecord.value.id, 'old');
  assert.equal(newRecord.value.note, 'added');
  assert.equal(await serde.encode('orders-value', { schema: avro }, null), null);
  assert.equal(await serde.decode(null), null);
  const reject = { validate() { throw new Error('unexpected value'); } };
  assert.equal(await serde.decode(null, reject), null);
  await assert.rejects(serde.decode(first, reject), /unexpected value/u);
  const raw = await serde.encode('bytes-value', { schema: '"bytes"' }, Uint8Array.of(0, 255, 12));
  assert.deepEqual([...raw.subarray(5)], [0, 255, 12]);
  assert.deepEqual([...(await serde.decode(raw)).value], [0, 255, 12]);
  const jsonBytes = await serde.encode('emails-value', { schemaType: 'JSON', schema: json }, { id: 'a@example.com' });
  assert.deepEqual((await serde.decode(jsonBytes)).value, { id: 'a@example.com' });
  const protoBytes = await serde.encode('proto-value', { schemaType: 'PROTOBUF', schema: proto }, { name: 'two' }, {
    messageName: 'example.Second',
  });
  assert.deepEqual((await serde.decode(protoBytes)).value, { name: 'two' });
  assert.equal((await serde.decode(protoBytes)).messageName, 'example.Second');
  const checked = await serde.decode(protoBytes, { validate: async (row) => row.name.toUpperCase() });
  assert.equal(checked.messageName, 'example.Second');
  assert.equal(checked.value, 'TWO');
});

test('resolves Avro references and shares concurrent requests', async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => { await server.close(); await store.close(); });
  const address = server.server.address();
  assert.ok(address && typeof address !== 'string');
  const client = new SchemaRegistryClient({ baseUrl: 'http://127.0.0.1:' + address.port });
  await client.registerSchema('details', {
    schema: '{"type":"record","name":"Detail","namespace":"example","fields":[{"name":"id","type":"string"}]}',
  });
  const request = {
    schema: '{"type":"record","name":"Order","namespace":"example","fields":[{"name":"detail","type":"example.Detail"}]}',
    references: [{ name: 'example.Detail', subject: 'details', version: 1 }],
  };
  const register = t.mock.method(client, 'registerSchema');
  const serde = new SchemaRegistrySerde(client);
  const [first, second] = await Promise.all([
    serde.encode('orders-value', request, { detail: { id: 'a' } }),
    serde.encode('orders-value', request, { detail: { id: 'b' } }),
  ]);
  assert.equal(register.mock.callCount(), 1);
  assert.equal((await serde.decode(first)).value.detail.id, 'a');
  assert.equal((await serde.decode(second)).value.detail.id, 'b');
});
