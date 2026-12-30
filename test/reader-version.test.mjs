import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryClient } from '../dist/client.js';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/server.js';
import { SchemaRegistrySerde, encodeConfluentFrame } from '../dist/serde.js';

const record = (fields, name = 'Order') => JSON.stringify({ type: 'record', name, fields });
const legacy = record([
  { name: 'buyer', type: 'string' }, { name: 'id', type: 'long' },
  { name: 'count', type: 'int' }, { name: 'obsolete', type: 'bytes' },
]);
const current = record([
  { name: 'id', type: 'long' }, { name: 'customer', aliases: ['buyer'], type: 'string' },
  { name: 'count', type: 'long' }, { name: 'currency', type: 'string', default: 'EUR' },
  { name: 'notes', type: ['null', 'string'], default: null },
]);
const old = { id: 9007199254740993n, buyer: 'Zürich', count: 3, obsolete: new Uint8Array([7]) };
const expected = { id: old.id, customer: old.buyer, count: 3n, currency: 'EUR', notes: null };
const reader = { subject: 'orders', version: 2 };

function fixtures(type, schemas) {
  const versions = schemas.map((schema, i) => ({ schemaType: type, schema, version: i + 1, id: i + 101 }));
  const client = {
    async registerSchema() { assert.fail('a pinned version requires only read access'); },
    async getVersion(_subject, version) { return versions[version - 1]; },
    async getSchemaById(id) { return versions[id - 101]; },
  };
  return { client, versions, serde: new SchemaRegistrySerde(client) };
}

test('normalize mixed Avro writer versions through the HTTP registry', async t => {
  const store = new InMemoryRegistryStore();
  const server = new SchemaRegistryHttpServer({ service: new SchemaRegistryService({ store }) });
  await server.listen(0, '127.0.0.1');
  t.after(async () => { await server.close(); await store.close(); });
  const client = new SchemaRegistryClient({ baseUrl: 'http://127.0.0.1:' + server.server.address().port });
  const first = await client.registerSchema('orders', { schema: legacy });
  const second = await client.registerSchema('orders', { schema: current });
  const serde = new SchemaRegistrySerde(client);
  const oldFrame = await serde.encodeVersion('orders', 1, old);
  const newFrame = await serde.encodeVersion('orders', 2, expected);
  assert.deepEqual((await serde.decode(oldFrame)).value, old);
  for (const [frame, id] of [[oldFrame, first.id], [newFrame, second.id]]) {
    assert.deepEqual(await serde.decode(frame, { reader }), {
      schemaId: id, schemaType: 'AVRO', value: expected, reader: { ...reader, id: second.id },
    });
    assert.equal((await serde.decode(frame, { reader, validate: async row => row.customer })).value, old.buyer);
  }
  assert.deepEqual(await client.listVersions('orders'), [1, 2]);
  await assert.rejects(serde.decode(oldFrame.subarray(0, -1), { reader }), /decode Avro/);
});

test('references inherit context, map keys and exact defaults survive resolution', async () => {
  const before = record([{ name: 'item', type: 'Item' }]);
  const after = record([{ name: 'item', type: 'Item' }, { name: 'extra', type: 'long', default: 0 }])
    .replace('"default":0', '"default":9007199254740993');
  const refs = [1, 2].map(version => ({ name: 'Item', subject: 'items', version }));
  const lookups = [];
  const client = {
    async getSchemaById(id, options) {
      assert.equal(options.subject, ':.shop:orders');
      return { id, schema: before, references: [refs[0]] };
    },
    async getVersion(subject, version) {
      lookups.push([subject, version]);
      if (subject === ':.shop:items') {
        return { schema: record([{ name: 'tags', type: { type: 'map', values: version === 1 ? 'int' : 'long' } }], 'Item') };
      }
      return { id: version, version, schema: version === 1 ? before : after, references: [refs[version - 1]] };
    },
  };
  const serde = new SchemaRegistrySerde(client);
  const input = await serde.encodeVersion(':.shop:orders', 1, { item: { tags: { ['__proto__']: 4 } } });
  const result = await serde.decode(input, { reader: { subject: ':.shop:orders', version: 2 } });
  assert.deepEqual(result.value, { item: { tags: { ['__proto__']: 4n } }, extra: 9007199254740993n });
  assert.ok(lookups.some(([subject, version]) => subject === ':.shop:items' && version === 2));
});

test('promotes raw Confluent bytes to text and resolves a reader union', async () => {
  const { serde } = fixtures('AVRO', ['"bytes"', '"string"', '["bytes","null"]', '"boolean"']);
  const input = await serde.encodeVersion('orders', 1, new TextEncoder().encode('café'));
  assert.equal((await serde.decode(input, { reader })).value, 'café');
  assert.deepEqual((await serde.decode(input, { reader: { ...reader, version: 3 } })).value, input.slice(5));
  await assert.rejects(serde.decode(input, { reader: { ...reader, version: 4 } }), /Incompatible Avro/);
});

test('pinned Avro readers resolve literal field names, aliases and nested defaults independently', async () => {
  const writerFields = [
    { name: '__proto__', type: 'int' },
    { name: '__avro_field___proto__', type: 'string' },
    { name: 'constructor', type: 'int' },
    { name: 'toString', type: 'string' },
    { name: 'old', type: 'string' },
    { name: 'hasOwnProperty', type: 'boolean' },
  ];
  const nested = { type: 'record', name: 'DefaultRow', fields: [
    { name: '__proto__', type: 'string' }, { name: 'constructor', type: 'int', default: 9 },
  ] };
  const after = record([
    { name: 'label', aliases: ['toString'], type: 'string' },
    { name: 'valueOf', aliases: ['old'], type: 'string' },
    { name: 'constructor', type: 'long' },
    { name: '__avro_field___proto__', type: 'string' },
    { name: 'original', aliases: ['__proto__'], type: 'long' },
    { name: 'meta', type: nested, default: { ['__proto__']: 'initial' } },
    { name: 'tags', type: { type: 'map', values: 'DefaultRow' },
      default: { ['__proto__']: { ['__proto__']: 'tag' } } },
  ]);
  const { serde } = fixtures('AVRO', [record(writerFields), after]);
  const data = { ['__proto__']: 11, __avro_field___proto__: 'separate', constructor: 42,
    toString: 'cold', old: 'shipment', hasOwnProperty: true };
  const frame = await serde.encodeVersion('orders', 1, data);
  assert.deepEqual((await serde.decode(frame)).value, data);
  const expected = { label: 'cold', valueOf: 'shipment', constructor: 42n, __avro_field___proto__: 'separate',
    original: 11n, meta: { ['__proto__']: 'initial', constructor: 9 },
    tags: { ['__proto__']: { ['__proto__']: 'tag', constructor: 9 } } };
  const first = (await serde.decode(frame, { reader })).value;
  assert.deepEqual(first, expected);
  first.meta.__proto__ = 'changed';
  first.tags.__proto__.constructor = 7;
  assert.deepEqual((await serde.decode(frame, { reader })).value, expected);
  const next = await serde.encodeVersion('orders', 2, expected);
  assert.deepEqual((await serde.decode(next)).value, expected);
});

test('Protobuf resolves writer indexes by full name and keeps unknown fields on edits', async () => {
  const { serde } = fixtures('PROTOBUF', [
    'syntax="proto3"; package shop; message Order {message Line {int32 old_price=1; string comment=2;}}',
    'syntax="proto3"; package shop; message Noise {} message Order {message Empty {} message Line {int32 price=1;}}',
    'syntax="proto3"; package shop; message Other {message Line {int32 price=1;}}',
    'syntax="proto3"; package shop; message Order {message Line {string price=1;}}',
    'syntax="proto3"; package shop; message Order {message Line {int64 price=1;}}',
  ]);
  const messageName = 'shop.Order.Line';
  const frame = await serde.encodeVersion('orders', 1, { oldPrice: 10, comment: 'retain' }, { messageName });
  const projected = await serde.decode(frame, { reader });
  assert.equal(projected.messageName, messageName);
  assert.deepEqual(projected.value, { price: 10 });
  projected.value.price = 11;
  const rewritten = await serde.encodeVersion('orders', 2, projected.value, { messageName });
  const readAs = (bytes, version) => serde.decode(bytes, { reader: { ...reader, version } });
  assert.deepEqual((await readAs(rewritten, 1)).value, { oldPrice: 11, comment: 'retain' });
  await assert.rejects(readAs(frame, 3), /lacks message/);
  await assert.rejects(readAs(frame, 4), /Incompatible Protobuf/);
  assert.deepEqual((await readAs(frame, 5)).value, { price: 10n });
});

test('JSON validates both versions before the application callback', async () => {
  const { serde, versions } = fixtures('JSON', ['{"type":"integer"}', '{"type":"number","minimum":5}', '{}']);
  const good = await serde.encodeVersion('orders', 1, 6);
  const bad = await serde.encodeVersion('orders', 1, 1);
  assert.equal((await serde.decode(good, { reader, validate: value => value + 1 })).value, 7);
  await assert.rejects(serde.decode(bad, { reader, validate: () => assert.fail('wrong order') }), /reader schema/);
  await assert.rejects(serde.decode(encodeConfluentFrame(101, Buffer.from('5.5')), { reader }), /Schema validation/);
  versions[2].schemaType = 'AVRO';
  await assert.rejects(serde.decode(good, { reader: { ...reader, version: 3 } }), /schema types differ/);
});

test('version cache coalesces requests, retries failures, captures options and skips tombstones', async () => {
  const { client } = fixtures('AVRO', [legacy, current]);
  let calls = 0;
  const load = client.getVersion;
  client.getVersion = async (...args) => {
    if (++calls === 1) throw new Error('retry lookup');
    return load(...args);
  };
  const serde = new SchemaRegistrySerde(client, { cacheSize: 1 });
  assert.equal(await serde.encodeVersion('orders', 1, null), null);
  assert.equal(await serde.decode(null, { reader }), null);
  for (const version of ['latest', 0, 0.5, 2147483648]) {
    await assert.rejects(serde.encodeVersion('orders', version, old), /positive schema version/);
  }
  assert.equal(calls, 0);
  await assert.rejects(serde.encodeVersion('orders', 1, old), /retry lookup/);
  const frames = await Promise.all(Array.from({ length: 10 }, () => serde.encodeVersion('orders', 1, old)));
  assert.equal(calls, 2);
  const mutable = { ...reader };
  const pending = Promise.all(frames.map(bytes => serde.decode(bytes, { reader: mutable })));
  mutable.version = 1;
  for (const decoded of await pending) {
    assert.deepEqual(decoded.value, expected);
    assert.equal(decoded.reader.version, 2);
  }
  assert.equal(calls, 3);
  await serde.encodeVersion('orders', 1, old);
  assert.equal(calls, 4);
});

test('a Protobuf projection enforces required writer fields even when it drops them', async () => {
  const { serde } = fixtures('PROTOBUF', [
    'syntax="proto2"; message Order { required int32 id = 1; }',
    'syntax="proto2"; message Order { optional string note = 2; }',
  ]);
  const missing = encodeConfluentFrame(101, new Uint8Array(), [0]);
  await assert.rejects(serde.decode(missing), /required/i);
  await assert.rejects(serde.decode(missing, { reader }), /required/i);
  const valid = await serde.encodeVersion(reader.subject, 1, { id: 42 });
  const edited = await serde.decode(valid, { reader });
  assert.deepEqual(edited.value, {});
});

test('the registry and the binary codec accept identical imports and scoped proto3 options', async () => {
  const schema = `syntax = "proto3"; package shop;
    import "google/protobuf/descriptor.proto";
    import "google/protobuf/descriptor.proto";
    message Outer {
      extend google.protobuf.FieldOptions { string label = 50002; }
      string id = 1 [(Outer.label)="order"];
    }`;
  const { serde } = fixtures('PROTOBUF', [schema]);
  const frame = await serde.encodeVersion('orders', 1, { id: 'A' });
  assert.deepEqual((await serde.decode(frame)).value, { id: 'A' });
  const invalid = fixtures('PROTOBUF', [schema.replace('string id', 'Missing id')]);
  await assert.rejects(invalid.serde.encodeVersion('orders', 1, { id: 'A' }), /Missing/);
});

test('numeric promotion preserves negative long signs and rounds directly to a binary32 reader', async () => {
  const schema = type => record([{ name: 'metrics', type: { type: 'array', items: ['null', type] } }]);
  const { serde } = fixtures('AVRO', ['long', 'float', 'double', 'int'].map(schema));
  const base = 1n << 62n;
  const half = 1n << 38n;
  const input = [-(1n << 63n), -9007199254740993n, null, -base - half - 1n,
    base + half, base + half + 1n, base + 3n * half, (1n << 63n) - 1n];
  const encoded = await serde.encodeVersion('orders', 1, { metrics: input });
  const f32 = await serde.decode(encoded, { reader });
  assert.deepEqual(f32.value.metrics, [
    -(2 ** 63), -(2 ** 53), null, Number(-base - 2n * half),
    Number(base), Number(base + 2n * half), Number(base + 4n * half), 2 ** 63,
  ]);
  const f64 = await serde.decode(encoded, { reader: { ...reader, version: 3 } });
  assert.deepEqual(f64.value.metrics, input.map(value => value === null ? null : Number(value)));
  const ints = await serde.encodeVersion('orders', 4, { metrics: [16777217, -16777217, 2147483647] });
  assert.deepEqual((await serde.decode(ints, { reader })).value.metrics, [16777216, -16777216, 2147483648]);
});

test('string writers require valid UTF-8 when a pinned reader requests binary data', async () => {
  const { serde } = fixtures('AVRO', ['"string"', '"bytes"']);
  const value = '\uFEFF🧊\u0000\uFFFD';
  const frame = await serde.encodeVersion('orders', 1, value);
  assert.deepEqual((await serde.decode(frame, { reader })).value, new Uint8Array(Buffer.from(value)));
  await assert.rejects(serde.decode(encodeConfluentFrame(101, Uint8Array.of(2, 255)), { reader }), /UTF-8/);
});

test('a projected Avro writer field still validates its encoding before and after retained fields', async () => {
  const id = { name: 'id', type: 'long' };
  for (const [type, bytes, expected] of [
    ['boolean', [2], /Invalid Avro boolean/],
    ['int', [128, 128, 128, 128, 16], /Invalid Avro int/],
    ['long', [...Array(9).fill(128), 2], /Invalid Avro long/],
    [{ type: 'enum', name: 'Priority', symbols: ['LOW', 'HIGH'] }, [4], /Invalid Avro enum/],
    ['string', [2, 255], /UTF-8/],
    ['string', [1], /text length/],
    [['null', 'string'], [2, 2, 255], /UTF-8/],
    [{ type: 'map', values: 'long' }, [2, 2, 255, 0, 0], /UTF-8/],
    [{ type: 'map', values: 'string' }, [1, 8, 2, 65, 2, 255, 0], /UTF-8/],
    [{ type: 'array', items: 'string' }, [1, 4, 2, 255, 0], /UTF-8/],
    [{ type: 'array', items: 'int' }, [1, 0, 2, 0], /block size/],
  ]) {
    const dropped = { name: 'old', type };
    for (const first of [true, false]) {
      const fields = first ? [dropped, id] : [id, dropped];
      const raw = first ? [...bytes, 2] : [2, ...bytes];
      const { serde } = fixtures('AVRO', [record(fields), record([id])]);
      const frame = encodeConfluentFrame(101, Uint8Array.from(raw));
      await assert.rejects(serde.decode(frame, { reader }), expected);
    }
  }
});

test('projected Avro collections preserve alignment across sized, ordinary and zero-width blocks', async () => {
  const id = { name: 'id', type: 'long' };
  const { serde } = fixtures('AVRO', [record([
    { name: 'empty', type: { type: 'array', items: 'null' } },
    { name: 'details', type: { type: 'map', values: { type: 'array', items: ['null', 'string'] } } },
    { name: 'extra', type: 'long' },
    id,
  ]), record([id])]);
  const frame = await serde.encodeVersion('orders', 1, {
    empty: [null, null, null], details: { '\uFEFFa': [null, '\u0000', '🧊\uFFFD'] },
    extra: -(1n << 63n), id: 9007199254740993n,
  });
  assert.deepEqual((await serde.decode(frame, { reader })).value, { id: 9007199254740993n });
  const blocks = Uint8Array.of(5, 0, 2, 0, 1, 6, 2, 65, 0, 2, 2, 66, 0, 0, 2, 4);
  assert.deepEqual((await serde.decode(encodeConfluentFrame(101, blocks), { reader })).value, { id: 2n });
});
