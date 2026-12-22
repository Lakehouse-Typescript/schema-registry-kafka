import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { logicalCheckRule } from '../dist/schema-registry/schema/logical-check.js';
import { collectionItemNullTest, emitCall, expressionNullTest } from '../dist/schema-registry/schema/logical-check-expressions.js';

const avro = new AvroSchemaProvider();
const json = new JsonSchemaProvider();
const reference = (schemaType, schema, version = 1) => ({ name: 'dep', subject: 'dep', version, schemaType, schema, references: [] });
const parsed = (schemaType, value, resolvedReferences = []) => ({ schemaType, value, source: '', canonical: '', resolvedReferences });

test('providers validate reference contents and preserve duplicate references', () => {
  for (const [provider, source, type] of [[avro, '"string"', 'AVRO'], [json, '{}', 'JSON']]) {
    for (const invalid of ['{', 'null', '1']) {
      assert.throws(() => provider.parse(source, false, [reference(type, invalid)]), /reference/u);
    }
    const valid = reference(type, type === 'AVRO' ? '"string"' : '{"type":"string"}');
    assert.doesNotThrow(() => provider.parse(source, false, [valid, valid]));
    assert.doesNotThrow(() => provider.parse(source, false, [reference('PROTOBUF', 'not JSON')]));
  }
  assert.throws(() => json.parse('{}', false, [reference('JSON', '{"type":"string"}'),
    reference('JSON', '{"type":"number"}', 2)]), /Conflicting JSON Schema references/u);
  const conflicting = parsed('JSON', { $ref: 'dep' }, [reference('JSON', '{"type":"string"}'),
    reference('JSON', '{"type":"number"}', 2)]);
  assert.throws(() => json.toLogicalSchema(conflicting), /Conflicting JSON Schema references/u);
});

test('Avro handles incomplete parsed values and invalid defaults defensively', () => {
  const record = { type: 'record', name: 'Order', fields: [{ name: 'missing' }, null, { type: 'string' }] };
  const tree = avro.locationTree(parsed('AVRO', record));
  assert.deepEqual(tree.children.map(({ name, kind }) => [name, kind]),
    [['missing', 'SCALAR'], [null, 'SCALAR'], [null, 'SCALAR']]);
  assert.equal(avro.toLogicalSchema(parsed('AVRO', { type: 42 })).root.type, 'VARIANT');
  assert.equal(avro.toLogicalSchema(parsed('AVRO', { type: 'unknown' })).root.type, 'VARIANT');
  assert.equal(avro.checkCompatibility(parsed('AVRO', { type: 'unknown' }),
    parsed('AVRO', { type: 'unknown' })).isCompatible, false);
  assert.equal(avro.checkCompatibility(parsed('AVRO', 'enum'), parsed('AVRO', 'enum')).isCompatible, false);
  assert.throws(() => avro.parse('{"type":"record","name":"Bad","fields":[{"name":"x","type":"int","order":"wrong"}]}'), /order/u);
  for (const bad of [
    { type: 'record', name: 'Bad', fields: [null] },
    { type: 'record', name: 'Bad', fields: [{ name: 'x', type: null }] },
    { type: 'record', name: 'Bad', fields: [{ name: 'x', type: 'Missing' }] },
  ]) {
    const root = { type: 'record', name: 'Root', fields: [
      { name: 'bad', type: 'Bad', default: {} }, { name: 'declaration', type: bad },
    ] };
    assert.throws(() => avro.parse(JSON.stringify(root)), /Invalid.*default|Unknown Avro name/u);
  }
});

test('JSON Schema converts unions, recursive references and composed schemas', () => {
  const schemas = [
    { anyOf: [{ type: ['string', 'integer'] }, { const: true }] },
    { $defs: { Node: { type: 'object', properties: { next: { $ref: '#/$defs/Node' } } } }, $ref: '#/$defs/Node' },
    { $defs: { Item: { type: 'string' } }, $ref: '#/$defs/Item', minLength: 1 },
    { allOf: [false, { type: 'string' }] },
    { allOf: [true, { type: 'object', properties: { a: { type: 'string' } } },
      { type: 'object', properties: { a: { minLength: 1 }, b: { type: 'integer' } }, required: ['b'] }] },
    { allOf: [{ type: 'number' }, { minimum: 0 }] },
    { allOf: [true] },
  ];
  for (const schema of schemas) {
    const value = json.parse(JSON.stringify(schema));
    assert.ok(json.locationTree(value));
    assert.ok(json.toLogicalSchema(value, 'V2').root);
  }
  assert.deepEqual(json.locationTree(parsed('JSON', null)), { name: null, kind: 'SCALAR' });
  assert.equal(json.checkCompatibility(parsed('JSON', null), json.parse('{}')).isCompatible, false);
});

test('CHECK expressions handle dynamic fields, intervals and invalid calls', () => {
  const columns = new Map([
    ['payload', { type: 'VARIANT', nullable: true }],
    ['labels', { type: 'MAP', key: { type: 'INT' }, value: { type: 'STRING' } }],
    ['tags', { type: 'MULTISET', element: { type: 'INT' } }],
  ]);
  const check = (sql) => logicalCheckRule(sql, undefined, undefined, 'table', columns);
  assert.ok(check('payload.city IS NULL').expr);
  assert.ok(check("INTERVAL '2' SECOND > INTERVAL '1' SECOND").expr);
  assert.throws(() => check('1.city IS NULL'), /CHECK|select/u);
  assert.throws(() => check('UNKNOWN_FUNCTION(TRUE)'), /Unknown function/u);
  assert.throws(() => check('EVERY(1, x, TRUE)'), /array or multiset/u);
  assert.throws(() => check('EVERY(payload, x, TRUE)'), /array or multiset/u);
  assert.throws(() => check('1 = INTERVAL \'1\' MONTH'), /INTERVAL/u);
  assert.throws(() => emitCall({ kind: 'call', name: 'UNSUPPORTED', args: [], valueKind: 'unknown' }), /not supported/u);
  assert.equal(expressionNullTest({ kind: 'call', name: 'UNSUPPORTED', args: [], valueKind: 'unknown' }), undefined);
  const list = { kind: 'identifier', name: 'x', valueKind: 'collection' };
  assert.equal(collectionItemNullTest({ type: 'MAP', key: { type: 'INT' } }, list, 'unknown'), undefined);
  assert.equal(collectionItemNullTest({ type: 'MULTISET', element: { type: 'INT' } }, list, 'unknown'), undefined);
  assert.equal(collectionItemNullTest(undefined, list, 'unknown'), 'unknown');
});
