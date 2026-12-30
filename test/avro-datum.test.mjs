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

test('ordinary, union and logical Avro strings preserve text and reject malformed Unicode', () => {
  const text = '\ufeff\u0000🧊e\u0301東京\ufffd';
  for (const type of ['string', { type: 'string' }, { type: 'string', logicalType: 'uuid' }, ['null', 'string']]) {
    const schema = JSON.stringify(type);
    const datum = encodeAvroDatum(schema, text);
    const padded = Uint8Array.of(0xff, ...datum, 0xff);
    assert.equal(decodeAvroDatum(schema, padded.subarray(1, -1)), text);
    for (const bad of ['\ud800', '\udfff', 'x\ud800y', '🧊\ud800']) {
      assert.throws(() => encodeAvroDatum(schema, bad), /unpaired surrogate/iu);
    }
    for (const bad of [[0xff], [0xc0, 0x80], [0xed, 0xa0, 0x80], [0xe2, 0x82], [0xef, 0xbf, 0xbd, 0xff]]) {
      const bytes = Uint8Array.of(0, ...(Array.isArray(type) ? [2] : []), bad.length * 2, ...bad, 0);
      assert.throws(() => decodeAvroDatum(schema, bytes.subarray(1, -1)), /UTF-8/u);
    }
  }
  const withDefault = JSON.stringify({ type: 'record', name: 'Reading',
    fields: [{ name: 'note', type: 'string', default: '\ud800' }] });
  assert.throws(() => validateAvroSchema(withDefault), /unpaired surrogate/iu);
});

test('Avro map keys stay distinct through arrays and optional values', () => {
  const map = { type: 'map', values: ['null', 'string'] };
  const schema = JSON.stringify({ type: 'array', items: map });
  const data = [{ '': null, '\ufeffice': '🧊', ice: '\ufffd', '\ufffd': '\0', ['__proto__']: 'keep' }];
  assert.deepEqual(decodeAvroDatum(schema, encodeAvroDatum(schema, data)), data);
  const invalid = { '\ud800': 'first', '\ud801': 'second' };
  for (const keys of [invalid, new Map(Object.entries(invalid))]) {
    assert.throws(() => encodeAvroDatum(schema, [keys]), /unpaired surrogate/iu);
  }
  // One array item, one map key, a null value, then the two collection terminators.
  assert.throws(() => decodeAvroDatum(schema, Uint8Array.of(2, 2, 2, 0xff, 0, 0, 0)), /UTF-8/u);
  assert.throws(() => decodeAvroDatum(schema, Uint8Array.of(2, 2, 2, 65, 2, 2, 0xff, 0, 0)), /UTF-8/u);
});

test('Avro fields retain their literal names, own values and binary position', () => {
  const names = [
    '__proto__', 'constructor', 'toString', 'valueOf', 'hasOwnProperty',
    '__avro_field___proto__', '__avro_field___avro_field___proto__', '__avro_field_constructor',
  ];
  const schema = JSON.stringify({ type: 'record', name: 'Literal',
    fields: names.map(name => ({ name, type: 'int' })) });
  const data = Object.fromEntries(names.map((name, i) => [name, i + 1]));
  const bytes = Uint8Array.from(names, (_, i) => 2 * (i + 1));
  assert.deepEqual([...encodeAvroDatum(schema, data)], [...bytes]);
  const result = decodeAvroDatum(schema, bytes);
  assert.deepEqual(result, data);
  assert.equal(Object.getPrototypeOf(result), Object.prototype);
  assert.equal(names.every(name => Object.hasOwn(result, name)), true);
  assert.throws(() => encodeAvroDatum(schema, { ...data, ['__proto__']: 'bad' }), /at __proto__$/u);
  assert.throws(() => encodeAvroDatum(schema, Object.create(data)), /at __proto__$/u);
  assert.throws(() => encodeAvroDatum(schema, { ...data, unexpected: 1 }), /Invalid Avro value/u);
});

test('recursive records and maps keep distinct field names, keys and validation paths', () => {
  const schema = JSON.stringify({ type: 'record', name: 'Node', fields: [
    { name: 'constructor', type: 'int', default: 4 },
    { name: '__proto__', type: { type: 'map', values: 'Node' }, default: {} },
  ] });
  const row = { ['__proto__']: new Map([['__avro_field_x', { constructor: 2 }], ['__proto__', {}]]) };
  const value = decodeAvroDatum(schema, encodeAvroDatum(schema, row));
  assert.deepEqual(value, { constructor: 4, ['__proto__']: {
    __avro_field_x: { constructor: 2, ['__proto__']: {} },
    ['__proto__']: { constructor: 4, ['__proto__']: {} },
  } });
  row.__proto__.set('__avro_field_x', { constructor: 'bad' });
  assert.throws(() => encodeAvroDatum(schema, row), /at __proto__\.__avro_field_x\.constructor$/u);
});

test('pinned readers check bytes promoted to text and preserve binary values as bytes', async () => {
  const serde = new SchemaRegistrySerde({
    async getSchemaById() {return { schema: '"bytes"' };},
    async getVersion() {return { schema: '"string"', id: 2, version: 2 };},
  });
  const reader = { subject: 'readings-value', version: 2 };
  const invalid = Uint8Array.of(0, 0, 0, 0, 1, 0xff, 0x80);
  assert.deepEqual((await serde.decode(invalid)).value, Uint8Array.of(0xff, 0x80));
  await assert.rejects(serde.decode(invalid, { reader }), /UTF-8/u);
  const text = '\ufeffice\ufffd';
  const valid = Uint8Array.of(0, 0, 0, 0, 1, ...Buffer.from(text));
  assert.equal((await serde.decode(valid, { reader })).value, text);
});

test('nested record branches use the matching field types across repeated encodes and reads', () => {
  const schema = JSON.stringify({ type: 'record', name: 'Node', fields: [
    { name: 'id', type: 'long' }, { name: 'child', type: ['null', 'Node'], default: null },
  ] });
  for (const id of [0n, 9007199254740993n, -9223372036854775808n]) {
    const value = { id, child: { id: id + 1n, child: null } };
    assert.deepEqual(decodeAvroDatum(schema, encodeAvroDatum(schema, value)), value);
    assert.throws(() => encodeAvroDatum(schema, { ...value, constructor: id }), /Invalid Avro value/u);
  }
});

test('signed Avro long boundaries match zigzag byte sequences through every width', () => {
  const values = new Set([-(1n << 63n), (1n << 63n) - 1n, -1n, 0n, 1n]);
  for (let bit = 1n; bit < 63n; bit++) {
    for (const delta of [-1n, 0n, 1n]) {
      const n = (1n << bit) + delta;
      values.add(n);
      values.add(-n);
    }
  }
  for (const value of values) {
    let n = value >= 0n ? 2n * value : -2n * value - 1n;
    const expected = [];
    while (n >= 128n) {
      expected.push(Number(n % 128n) + 128);
      n /= 128n;
    }
    expected.push(Number(n));
    const schema = '{"type":"long","logicalType":"timestamp-micros"}';
    assert.deepEqual([...encodeAvroDatum(schema, value)], expected);
    assert.equal(decodeAvroDatum(schema, Uint8Array.of(0, ...expected, 0).subarray(1, -1)), value);
  }
});

test('invalid boolean, int and long fields fail before an overflowing value reaches the reader', () => {
  for (const [type, bytes] of [
    ['boolean', [2]], ['boolean', [255]],
    ['int', [128, 128, 128, 128, 16]], ['int', [255, 255, 255, 255, 31]],
    ['int', [128, 128, 128, 128, 128, 0]],
    ['long', [...Array(9).fill(128), 2]], ['long', [...Array(10).fill(128), 1]],
  ]) {
    const schema = JSON.stringify({ type: 'record', name: 'Reading', fields: [
      { name: 'value', type: ['null', type] },
    ] });
    assert.throws(() => decodeAvroDatum(schema, Uint8Array.of(2, ...bytes)), /Invalid Avro (boolean|int|long)/u);
  }
});

test('sized array and map blocks match their byte counts before reading the next block', () => {
  const array = JSON.stringify({ type: 'array', items: 'int' });
  const map = JSON.stringify({ type: 'map', values: 'int' });
  assert.deepEqual(decodeAvroDatum(array, Uint8Array.of(3, 4, 2, 4, 2, 6, 0)), [1, 2, 3]);
  assert.deepEqual(decodeAvroDatum(map, Uint8Array.of(1, 6, 2, 65, 2, 2, 2, 66, 4, 0)), { A: 1, B: 2 });
  for (const size of [0, 1, 2, 8, 100]) {
    assert.throws(() => decodeAvroDatum(array, Uint8Array.of(3, size, 2, 4, 2, 6, 0)), /block size/u);
    assert.throws(() => decodeAvroDatum(map, Uint8Array.of(1, size, 2, 65, 2, 2, 2, 66, 4, 0)), /block size/u);
  }
});

test('Avro arrays reject lengths beyond the JavaScript array limit before allocating items', () => {
  const schema = JSON.stringify({ type: 'array', items: 'null' });
  const count = encodeAvroDatum('"long"', 1n << 32n);
  assert.throws(() => decodeAvroDatum(schema, Uint8Array.of(...count, 0)), /array length/u);
  const last = encodeAvroDatum('"long"', (1n << 32n) - 1n);
  assert.throws(() => decodeAvroDatum(schema, Uint8Array.of(2, ...last, 0)), /array length/u);
});
