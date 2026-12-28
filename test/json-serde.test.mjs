import assert from 'node:assert/strict';
import test from 'node:test';
import {
  decodeJsonDatum, encodeConfluentFrame, encodeJsonDatum, SchemaRegistrySerde,
} from '../dist/serde.js';

const bytes = (text) => new TextEncoder().encode(text);

test('JSON Schema checks the exact document produced by getters, dates and toJSON', () => {
  const schema = JSON.stringify({
    type: 'object', required: ['id', 'created'], additionalProperties: false,
    properties: { id: { type: 'integer' }, created: { type: 'string', format: 'date-time' } },
  });
  const created = new Date('2026-01-02T03:04:05Z');
  let reads = 0;
  let conversions = 0;
  const value = {
    get id() { return ++reads; },
    created: { toJSON() { conversions++; return created.toISOString(); } },
    optional: undefined,
  };
  assert.deepEqual(decodeJsonDatum(schema, encodeJsonDatum(schema, value)), { id: 1, created: created.toISOString() });
  assert.equal(reads, 1);
  assert.equal(conversions, 1);
  assert.deepEqual(decodeJsonDatum(schema, encodeJsonDatum(schema, { id: 2, created })), {
    id: 2, created: created.toISOString(),
  });
  assert.throws(() => encodeJsonDatum('{"type":"object"}', created), /validation failed/u);
  assert.throws(() => encodeJsonDatum('{"type":"array","items":{"type":"integer"}}', [undefined]), /validation failed/u);
  assert.throws(() => encodeJsonDatum('{"type":"integer"}', { toJSON: () => '1' }), /validation failed/u);
});

test('JSON numbers stay finite and integers stay within the safe range', () => {
  for (const value of [NaN, Infinity, -Infinity]) {
    assert.throws(() => encodeJsonDatum('true', { price: value }), /finite/u);
    assert.throws(() => encodeJsonDatum('true', { price: Object(value) }), /finite/u);
    assert.throws(() => encodeJsonDatum('true', { toJSON: () => [value] }), /finite/u);
  }
  assert.equal(decodeJsonDatum('true', encodeJsonDatum('true', Object(42))), 42);
  for (const token of ['1e400', '-1e400']) {
    assert.throws(() => decodeJsonDatum('true', bytes(token)), /finite/u);
  }
  for (const token of ['9007199254740992', '9007199254740993', '-9007199254740993', '9223372036854775807', '1e20']) {
    assert.throws(() => decodeJsonDatum('true', bytes(`{"orders":[{"id":${token}}]}`)), /safe integer range/u);
    assert.throws(() => encodeJsonDatum('true', { id: Number(token) }), /safe integer range/u);
    assert.throws(() => encodeJsonDatum('true', JSON.rawJSON(token)), /safe integer range/u);
  }
  const values = [Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, 0.01, 2e-10, '9223372036854775807'];
  assert.deepEqual(decodeJsonDatum('true', encodeJsonDatum('true', values)), values);
});

test('fractional tokens retain their distinction from exact integers', () => {
  const schema = '{"type":"integer"}';
  for (const token of [
    '9007199254740991.1', '-9007199254740991.1', '1.00000000000000001', '1e-400', '-1E-400',
    '100000000000000001e-17', '0.100000000000000001E+1',
  ]) {
    assert.throws(() => decodeJsonDatum(schema, bytes(token)), /fraction would round to an integer/u);
    assert.throws(() => encodeJsonDatum('true', { id: JSON.rawJSON(token) }), /fraction would round to an integer/u);
  }
  for (const token of ['1.0', '10e-1', '0e999', '-0.0e-999', '1.23e2', '90071992547409910e-1', '-30.00E-1']) {
    assert.equal(decodeJsonDatum(schema, bytes(token)), Number(token));
  }
  for (const token of ['0.1234567890123456789', '1e-300', '5e-324']) {
    assert.equal(decodeJsonDatum('{"type":"number"}', bytes(token)), Number(token));
  }
});

test('framed JSON records apply referenced schemas to the wire value before application validation', async () => {
  const request = {
    schemaType: 'JSON', schema: '{"$ref":"order.json"}',
    references: [{ name: 'order.json', subject: 'order', version: 1 }],
  };
  const serde = new SchemaRegistrySerde({
    async registerSchema() { return { id: 17 }; },
    async getSchemaById() { return request; },
    async getVersion(subject, version) {
      assert.equal(subject, 'order');
      assert.equal(version, 1);
      return {
        schemaType: 'JSON',
        schema: JSON.stringify({
          type: 'object', required: ['id', 'price'],
          properties: { id: { type: 'string' }, price: { type: 'number' } },
        }),
      };
    },
  });
  const order = { id: '9007199254740993', price: 4.25 };
  const encode = (value) => serde.encode('orders-value', request, value);
  const frame = await encode({ toJSON: () => order });
  assert.deepEqual(await serde.decode(frame), { schemaId: 17, schemaType: 'JSON', value: order });
  await assert.rejects(encode({ ...order, price: NaN }), /finite/u);
  await assert.rejects(encode({ ...order, toJSON: () => ({ ...order, id: 10 }) }), /validation failed/u);
  await assert.rejects(encode({ ...order, id: 9007199254740992 }), /safe integer range/u);
  const rounded = encodeConfluentFrame(17, bytes('{"id":9007199254740993,"price":4.25}'));
  await assert.rejects(serde.decode(rounded, { validate: () => assert.fail('unexpected validation') }), /safe integer range/u);
  const underflow = encodeConfluentFrame(17, bytes('{"id":"42","price":1e-400}'));
  await assert.rejects(serde.decode(underflow), /fraction would round to an integer/u);
  assert.equal(await encode(null), null);
});
