import assert from 'node:assert/strict';
import test from 'node:test';
import {
  assertLogicalSchemaDepth, logicalSchemaToDdl, LogicalSchemaTooDeepError,
} from '../dist/schema-registry/schema/logical.js';

test('DDL renders defaults for omitted logical type parameters', () => {
  const fields = [
    ['mapping', { type: 'MAP' }], ['list', { type: 'ARRAY' }], ['bag', { type: 'MULTISET' }],
    ['choice', { type: 'UNION' }], ['state', { type: 'ENUM', symbols: ['OPEN', 'CLOSED'] }],
    ['reference', { type: 'NAMED_TYPE_REF', name: 'Item' }], ['amount', { type: 'DECIMAL' }],
    ['raw', { type: 'BINARY' }], ['text', { type: 'VARCHAR' }], ['clock', { type: 'TIME' }],
  ].map(([name, schema]) => ({ name, schema }));
  const ddl = logicalSchemaToDdl({ root: { type: 'STRUCT', fields } }, 'AVRO');
  assert.match(ddl, /`mapping` MAP<VARIANT, VARIANT>/u);
  assert.match(ddl, /`list` ARRAY<VARIANT>, `bag` MULTISET<VARIANT>/u);
  assert.match(ddl, /`choice` UNION\(\), `state` ENUM\('OPEN', 'CLOSED'\)/u);
  assert.match(ddl, /`reference` `Item`, `amount` DECIMAL\(38, 0\)/u);
  assert.match(ddl, /`raw` BINARY, `text` STRING, `clock` TIME/u);
});

test('depth checks include the full depth of previously measured named types', () => {
  const ref = { type: 'NAMED_TYPE_REF', ref: 'Item' };
  const namedTypes = { Item: { type: 'STRUCT', fields: [
    { name: 'items', schema: { type: 'ARRAY', element: { type: 'INT' } } },
  ] } };
  let deep = ref;
  for (let index = 0; index < 97; index += 1) deep = { type: 'ARRAY', element: deep };
  const root = { type: 'STRUCT', fields: [{ name: 'first', schema: ref }, { name: 'deep', schema: deep }] };
  assert.throws(() => assertLogicalSchemaDepth({ root, namedTypes }), LogicalSchemaTooDeepError);
  assert.doesNotThrow(() => assertLogicalSchemaDepth({ root: ref, namedTypes }));
});
