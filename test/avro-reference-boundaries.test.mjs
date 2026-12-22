import assert from 'node:assert/strict';
import test from 'node:test';
import { expandAvroReferences } from '../dist/avro-references.js';

test('Avro expansion keeps ambiguous short names and resolves qualified names', () => {
  const first = { name: 'east.Item', schema: { type: 'record', name: 'east.Item', fields: [] } };
  const second = { name: 'west.Item', schema: { type: 'record', name: 'Item', namespace: 'west', fields: [] } };
  const schema = { type: 'record', name: 'Root', fields: [
    { name: 'short', type: 'Item' }, { name: 'east', type: 'east.Item' },
    { name: 'west', type: 'west.Item' }, { name: 'again', type: 'east.Item' },
  ] };
  const result = expandAvroReferences(schema, [first, second]);
  assert.equal(result.fields[0].type, 'Item');
  assert.deepEqual(result.fields[1].type, first.schema);
  assert.deepEqual(result.fields[2].type, second.schema);
  assert.equal(result.fields[3].type, 'east.Item');
  assert.equal(schema.fields[1].type, 'east.Item');
});

test('Avro expansion retains inherited and empty namespaces', () => {
  const schema = { type: 'record', name: 'Root', namespace: 'shop', fields: [
    { name: 'child', type: 'Child' }, { name: 'again', type: 'shop.Child' },
  ] };
  const child = { name: 'shop.Child', schema: { type: 'record', name: 'Child', fields: [
    { name: 'item', type: 'Item' },
  ] } };
  const item = { name: 'shop.Item', schema: { type: 'record', name: 'Item', namespace: 'shop', fields: [] } };
  const result = expandAvroReferences(schema, [child, item]);
  assert.deepEqual(result.fields[0].type.fields[0].type, item.schema);
  assert.equal(result.fields[1].type, 'shop.Child');
  assert.deepEqual(expandAvroReferences({ type: 'record', name: 'Root', namespace: '', fields: [] }, []),
    { type: 'record', name: 'Root', namespace: '', fields: [] });
});

test('Avro expansion preserves unnamed schemas, nested types and literal data', () => {
  const reference = { name: 'List', schema: { type: 'array', items: 'string' } };
  const schema = { type: 'record', name: 'Root', fields: [
    { name: 'list', type: 'List', default: ['List'] },
    { name: 'map', type: { type: 'map', values: 'List' } },
  ] };
  const result = expandAvroReferences(schema, [reference]);
  assert.deepEqual(result.fields[0].type, reference.schema);
  assert.deepEqual(result.fields[0].default, ['List']);
  assert.equal(result.fields[1].type.values, 'List');
});
