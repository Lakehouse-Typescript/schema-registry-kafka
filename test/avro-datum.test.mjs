import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeAvroDatum, encodeAvroDatum, SchemaRegistrySerde, validateAvroSchema } from '../dist/serde.js';

test('Avro datums match the binary format and respect byte offsets', () => {
  const schema = JSON.stringify({
    type: 'record', name: 'Order', fields: [
      { name: 'id', type: 'int' },
      { name: 'name', type: 'string' },
      { name: 'note', type: ['null', 'string'] },
      { name: 'tags', type: { type: 'array', items: 'string' } },
    ],
  });
  const value = { id: -42, name: 'A', note: 'x', tags: ['a', 'b'] };
  const encoded = encodeAvroDatum(schema, value);
  assert.equal(Buffer.from(encoded).toString('hex'), '530241020278040261026200');
  const padded = Uint8Array.of(255, ...encoded, 255);
  assert.deepEqual({ ...decodeAvroDatum(schema, padded.subarray(1, -1)) }, value);
  assert.doesNotThrow(() => validateAvroSchema(schema));
  assert.throws(() => decodeAvroDatum(schema, encoded.subarray(0, 2)));
});

test('Avro int defaults apply to missing fields and reject supplied bigint and symbol values', () => {
  const schema = JSON.stringify({ type: 'record', name: 'Order', fields: [
    { name: 'id', type: 'int', default: 0 },
    { name: 'sequence', type: ['int', 'long'], default: 1 },
  ] });
  assert.deepEqual(decodeAvroDatum(schema, encodeAvroDatum(schema, {})), { id: 0, sequence: 1 });
  const value = { id: 42, sequence: 9223372036854775807n };
  assert.deepEqual(decodeAvroDatum(schema, encodeAvroDatum(schema, value)), value);
  for (const id of [1n, 12345678999n, Symbol('id')]) {
    assert.throws(() => encodeAvroDatum(schema, { id }), { name: 'AvroDatumError', message: /at id$/u });
    assert.throws(() => encodeAvroDatum(schema, { sequence: { int: id } }),
      { name: 'AvroDatumError', message: /at sequence.int$/u });
  }
});

test('Avro selects the first union record that accepts every field, including inside arrays', () => {
  const id = { name: 'id', type: 'int' };
  const choices = [
    { type: 'record', name: 'Identified', fields: [id] },
    { type: 'record', name: 'Order', fields: [id, { name: 'total', type: 'int' }] },
  ];
  const schema = JSON.stringify(choices);
  const order = { id: 1, total: 300 };
  assert.deepEqual([...encodeAvroDatum(schema, order)], [2, 2, 216, 4]);
  assert.deepEqual(encodeAvroDatum(schema, { Order: order }), encodeAvroDatum(schema, order));
  const array = JSON.stringify({ type: 'array', items: choices });
  const rows = [{ id: 2 }, order];
  assert.deepEqual(decodeAvroDatum(array, encodeAvroDatum(array, rows)), rows);
  assert.throws(() => encodeAvroDatum(schema, { ...order, typo: 0 }), /Invalid Avro value/u);
});

test('Avro preserves binary and map choices even when earlier union branches accept their fields', () => {
  const map = { type: 'map', values: 'int' };
  const schema = JSON.stringify([{ type: 'record', name: 'Empty', fields: [] }, map, 'bytes']);
  for (const bytes of [new Uint8Array(), Uint8Array.of(1, 2, 3)]) {
    const encoded = encodeAvroDatum(schema, bytes);
    assert.equal(encoded[0], 4);
    assert.deepEqual(decodeAvroDatum(schema, encoded), bytes);
  }
  assert.deepEqual([...encodeAvroDatum(schema, new Map())], [2, 0]);
  assert.deepEqual([...encodeAvroDatum(schema, new Map([['x', 1]]))], [2, 2, 2, 120, 2, 0]);
  assert.deepEqual([...encodeAvroDatum(schema, { constructor: 1 })].slice(0, 2), [2, 2]);
  assert.throws(() => encodeAvroDatum(JSON.stringify(map), Uint8Array.of(1)), /Invalid Avro value/u);
});

test('framed Avro preserves every map key in supplied values and defaults', async () => {
  const input = new Map([['__proto__', 9n], ['constructor', 10n], ['toString', 11n]]);
  const schema = JSON.stringify({ type: 'record', name: 'Event', fields: [
    { name: 'counts', type: { type: 'map', values: 'long' }, default: { ['__proto__']: 7 } },
  ] });
  const serde = new SchemaRegistrySerde({
    async registerSchema() {return { id: 42 };},
    async getSchemaById() {return { schema };},
  });
  for (const [value, expected] of [[{ counts: input }, Object.fromEntries(input)], [{}, { ['__proto__']: 7n }]]) {
    const frame = await serde.encode('events-value', { schema }, value);
    const { counts } = (await serde.decode(frame)).value;
    assert.deepEqual(counts, expected);
    assert.equal(Object.getPrototypeOf(counts), Object.prototype);
  }
});

test('Avro reads maps across sized and ordinary blocks from another writer', () => {
  const schema = JSON.stringify({ type: 'map', values: 'int' });
  const bytes = Uint8Array.of(1, 22, 18, ...Buffer.from('__proto__'), 14, 2, 2, 120, 4, 0);
  assert.deepEqual(decodeAvroDatum(schema, bytes), { ['__proto__']: 7, x: 2 });
  assert.throws(() => decodeAvroDatum(schema, bytes.subarray(0, 10)), /Unable to decode Avro value/u);
});
