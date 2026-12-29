import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistrySerde } from '../dist/serde.js';

const subject = 'orders';
const decimal = (precision, scale) => ({ type: 'bytes', logicalType: 'decimal', precision, scale });
const time = (logicalType) => ({ type: logicalType === 'time-millis' ? 'int' : 'long', logicalType });
const record = (...fields) => ({ type: 'record', name: 'Order', fields });

function versions(...schemas) {
  const entries = schemas.map((schema, i) => ({
    subject, version: i + 1, id: i + 1, schema: JSON.stringify(schema),
  }));
  const serde = new SchemaRegistrySerde({
    async getVersion(_subject, version) { return entries[version - 1]; },
    async getSchemaById(id) { return entries[id - 1]; },
  });
  return {
    encode: value => serde.encodeVersion(subject, 1, value),
    read: async (bytes, version) => (await serde.decode(bytes, { reader: { subject, version } })).value,
  };
}

test('top-level decimal bytes require matching scale and precision, including default zero scale', async () => {
  const { encode, read } = versions(decimal(8), decimal(8, 0), decimal(8, 2), decimal(9, 0),
    { type: 'bytes', logicalType: 'big-decimal' }, 'bytes');
  const raw = Uint8Array.of(123);
  const frame = await encode(raw);
  assert.deepEqual(frame.slice(5), raw);
  assert.deepEqual(await read(frame, 2), raw);
  for (const version of [3, 4, 5]) await assert.rejects(read(frame, version), /Incompatible Avro logical types/);
  assert.deepEqual(await read(frame, 6), raw);
});

test('nested aliases and nullable arrays of maps check the decimal attached to each leaf', async () => {
  const entries = scale => ({ type: 'array', items: { type: 'map', values: ['null', decimal(12, scale)] } });
  const after = scale => record({ name: 'lines', aliases: ['items'], type: entries(scale) });
  const { encode, read } = versions(record({ name: 'items', type: entries(2) }), after(2), after(4));
  const items = [{ a: Uint8Array.of(123), b: null }];
  const frame = await encode({ items });
  assert.deepEqual(await read(frame, 2), { lines: items });
  await assert.rejects(read(frame, 3), /decimal\(12,2\) to decimal\(12,4\)/);
  assert.deepEqual(await read(frame, 2), { lines: items });
});

test('fixed decimal references survive definition changes and recursive readers', async () => {
  const fixed = scale => ({ ...decimal(8, scale), type: 'fixed', name: 'Amount', size: 4 });
  const writer = record({ name: 'unused', type: fixed(2) }, { name: 'amount', type: 'Amount' },
    { name: 'parent', type: ['null', 'Order'] });
  const after = scale => record({ name: 'parent', type: ['null', 'Order'] }, { name: 'amount', type: fixed(scale) });
  const { encode, read } = versions(writer, after(2), after(3));
  const amount = Uint8Array.of(0, 0, 0, 123);
  const frame = await encode({ amount, unused: amount, parent: null });
  assert.deepEqual(await read(frame, 2), { amount, parent: null });
  await assert.rejects(read(frame, 3), /decimal\(8,2\) to decimal\(8,3\)/);
});

test('logical time units are checked through field aliases and physical integer promotion', async () => {
  for (const [before, after] of [
    ['time-millis', 'time-micros'],
    ['timestamp-millis', 'timestamp-micros'],
    ['timestamp-micros', 'local-timestamp-micros'],
    ['local-timestamp-nanos', 'local-timestamp-millis'],
  ]) {
    const previous = record({ name: 'created', type: time(before) }, { name: 'id', type: 'long' });
    const current = unit => record({ name: 'id', type: 'long' },
      { name: 'ts', aliases: ['created'], type: time(unit) });
    const { encode, read } = versions(previous, current(before), current(after));
    const created = before === 'time-millis' ? 123 : 1700000000123456789n;
    const id = 9007199254740993n;
    const frame = await encode({ created, id });
    assert.deepEqual(await read(frame, 2), { id, ts: created });
    await assert.rejects(read(frame, 3), /Incompatible Avro logical types/);
  }
});

test('physical, unknown and invalid annotations retain their wire representation', async () => {
  const { encode, read } = versions('long', time('timestamp-micros'));
  assert.equal(await read(await encode(123n), 2), 123n);
  const raw = Uint8Array.of(1);
  for (const writer of [decimal(3, 5), decimal(0, 0), { type: 'bytes', logicalType: 'custom' }]) {
    const pair = versions(writer, decimal(8, 2));
    assert.deepEqual(await pair.read(await pair.encode(raw), 2), raw);
  }
});

test('projected-away annotations and reader defaults do not conflict across fields', async () => {
  const { encode, read } = versions(
    record({ name: 'retired', type: time('timestamp-millis') }, { name: 'id', type: 'long' }),
    record({ name: 'added', type: time('timestamp-micros'), default: 123 }, { name: 'id', type: 'long' }),
  );
  assert.deepEqual(await read(await encode({ retired: 456n, id: 1n }), 2), { added: 123n, id: 1n });
});

test('fixed decimals respect their physical capacity and other fixed logical types', async () => {
  const fixed = { type: 'fixed', name: 'Amount', size: 1, logicalType: 'decimal' };
  const pair = versions({ ...fixed, precision: 3 }, { ...fixed, precision: 2 });
  const raw = Uint8Array.of(7);
  assert.deepEqual(await pair.read(await pair.encode(raw), 2), raw);
  for (const [logicalType, size] of [['uuid', 16], ['duration', 12]]) {
    const named = { ...fixed, size, logicalType };
    const { encode, read } = versions(named, { ...fixed, size, precision: 9 });
    await assert.rejects(read(await encode(new Uint8Array(size)), 2), /Incompatible Avro logical types/);
  }
});

test('Avro resolves physical incompatibilities when the reader union has no matching branch', async () => {
  const { encode, read } = versions(time('timestamp-micros'), ['null', decimal(8, 2)]);
  await assert.rejects(read(await encode(123n), 2), /Incompatible Avro reader schema/);
});
