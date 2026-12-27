import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeProtobufDatum, encodeAvroDatum, encodeConfluentFrame, encodeJsonDatum, encodeProtobufDatum,
  SchemaRegistrySerde } from '../dist/serde.js';

test('serializers preserve nested Protobuf arrays, bytes and explicit message names', () => {
  const source = 'syntax = "proto3"; message Order { repeated bytes values = 1; int64 count = 2; }';
  const encoded = encodeProtobufDatum(source, { values: [Uint8Array.of(1, 2)], count: 123n }, '.Order');
  const decoded = decodeProtobufDatum(source, encoded.payload, encoded.indexes);
  assert.equal(decoded.messageName, 'Order');
  assert.deepEqual([...decoded.value.values[0]], [1, 2]);
  assert.equal(decoded.value.count, 123n);
  assert.throws(() => encodeProtobufDatum('syntax = "proto3"; enum State { UNKNOWN = 0; }', {}), /declare a message/u);
  assert.throws(() => encodeJsonDatum('true', undefined), /cannot be serialized/u);
});

test('serializer caches evict old entries and retry failed registry requests', async () => {
  const requests = new Map();
  let failRegister = true;
  let failLookup = true;
  let next = 1;
  const lookups = [];
  const client = {
    async registerSchema(subject) {
      if (failRegister) { failRegister = false; throw new Error('registration failed'); }
      if (!requests.has(subject)) requests.set(subject, next++);
      return { id: requests.get(subject) };
    },
    async getSchemaById(id) {
      lookups.push(id);
      if (failLookup) { failLookup = false; throw new Error('lookup failed'); }
      return { schema: '"string"' };
    },
    async getVersion() { throw new Error('unexpected reference'); },
  };
  const serde = new SchemaRegistrySerde(client, { cacheSize: 256 });
  const request = { schema: '"string"' };
  await assert.rejects(serde.encode('first', request, 'a'), /registration failed/u);
  await assert.rejects(serde.encode('first', request, 'a'), /lookup failed/u);
  assert.equal((await serde.decode(await serde.encode('first', request, 'a'))).value, 'a');
  for (let index = 0; index < 256; index += 1) {
    await serde.encode(`subject-${index}`, request, 'value');
    encodeAvroDatum('"string"' + ' '.repeat(index + 1), 'value');
  }
  await serde.encode('first', request, 'a');
  assert.equal(lookups.filter((id) => id === 1).length, 3);
});

test('a late registration failure preserves a newer cache entry for the same subject', async () => {
  let calls = 0;
  let rejectFirst;
  const serde = new SchemaRegistrySerde({
    async registerSchema() {
      calls++;
      if (calls === 1) return new Promise((_, reject) => { rejectFirst = reject; });
      return { id: calls };
    },
    async getSchemaById() { return { schema: '"string"' }; },
  }, { cacheSize: 1 });
  const request = { schema: '"string"' };
  const first = serde.encode('orders', request, 'a');
  await serde.encode('other', request, 'b');
  const replacement = await serde.encode('orders', request, 'c');
  rejectFirst(new Error('late failure'));
  await assert.rejects(first, /late failure/u);
  assert.deepEqual(await serde.encode('orders', request, 'c'), replacement);
  assert.equal(calls, 3);
});

test('serializer rejects mismatched references and invalid values', async () => {
  const schemas = new Map([
    [1, { schemaType: 'AVRO', schema: '"bytes"' }],
    [2, { schemaType: 'PROTOBUF', schema: 'syntax = "proto3"; message Order { string id = 1; }' }],
    [3, { schemaType: 'JSON', schema: '{}', references: [{ name: 'dep', subject: 'dep', version: 1 }] }],
    [4, { schemaType: 'JSON', schema: '{"$ref":"dep"}', references: [
      { name: 'dep', subject: 'dep', version: 2 }, { name: 'dep', subject: 'dep', version: 2 },
    ] }],
  ]);
  let calls = 0;
  const serde = new SchemaRegistrySerde({
    async registerSchema(subject) { return { id: Number(subject) }; },
    async getSchemaById(id) { return schemas.get(id); },
    async getVersion(subject, version) {
      calls += 1;
      return version === 1 ? { schemaType: 'AVRO', schema: '"string"' } : { schemaType: 'JSON', schema: '{"type":"string"}' };
    },
  });
  await assert.rejects(serde.encode('1', {}, 'not bytes'), /Uint8Array/u);
  for (const value of ['text', [], 1]) await assert.rejects(serde.encode('2', {}, value), /must be an object/u);
  await assert.rejects(serde.decode(encodeConfluentFrame(3, new Uint8Array())), /reference type differs/u);
  const frame = await serde.encode('4', {}, 'value');
  assert.equal((await serde.decode(frame)).value, 'value');
  assert.equal(calls, 2);
});
