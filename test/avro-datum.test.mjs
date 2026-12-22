import assert from 'node:assert/strict';
import { test } from 'node:test';
import { decodeAvroDatum, encodeAvroDatum, validateAvroSchema } from '../dist/serde.js';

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
