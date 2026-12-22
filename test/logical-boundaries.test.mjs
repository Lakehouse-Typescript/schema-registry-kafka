import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalCheckRule } from '../dist/schema-registry/schema/logical-check.js';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import { compareLogicalSchemas, validateLogicalSchema } from '../dist/schema-registry/schema/logical.js';
import { computeSchemaProvenance } from '../dist/schema-registry/schema/provenance.js';

const type = (type, extra = {}) => ({ type, ...extra });
const field = (name, schema, extra = {}) => ({ name, schema, ...extra });
const struct = (...fields) => ({ root: type('STRUCT', { fields }) });

test('logical validation visits each shared named type once and detects cycles', () => {
  const ref = (ref) => type('NAMED_TYPE_REF', { ref });
  const value = { ...struct(field('first', ref('Node')), field('second', ref('Node'))), namedTypes: {
    Node: type('STRUCT', { fields: [field('next', ref('Node')), field('empty', type('STRUCT', { fields: [] }))] }),
  } };
  const findings = validateLogicalSchema(value, ['ICEBERG_V2']);
  assert.ok(findings.some(({ rule, path }) => rule === 'CYCLIC_TYPE' && path === 'first.next'));
  assert.ok(findings.some(({ rule, path }) => rule === 'EMPTY_STRUCT' && path === 'first.empty'));
  assert.equal(findings.some(({ path }) => path.startsWith('second.')), false);
});

test('logical comparisons explain reused Protobuf names and oneof identities', () => {
  const scalar = type('INT');
  const before = struct(field('id', scalar, { fieldNumber: 1 }));
  for (const after of [
    struct(field('renamed', scalar, { fieldNumber: 1 }), field('id', scalar, { fieldNumber: 2 })),
    struct(field('renamed', scalar, { fieldNumber: 1 })),
  ]) {
    const findings = compareLogicalSchemas(before, after, 'PROTOBUF', ['ICEBERG_V2']);
    assert.ok(findings.some(({ rule, path }) => rule === 'FIELD_RENAMED' && path === 'renamed'));
  }
  const union = (...branches) => type('UNION', { branches });
  const branch = (name, number) => field(name, scalar, { fieldNumber: number });
  const old = struct(field('choice', union(branch('a', 1), branch('b', 2))));
  const updated = struct(field('renamed', union(branch('a', 1))), field('choice', union(branch('c', 3))));
  const finding = compareLogicalSchemas(old, updated, 'PROTOBUF', ['ICEBERG_V2'])
    .find(({ rule }) => rule === 'FIELD_RENAMED');
  assert.match(finding.message, /oneof holding 'a'/u);
});

test('provenance chooses the strongest previous oneof when merging', () => {
  const oneof = (name, memberNumbers) => ({ name, kind: 'UNION', memberNumbers });
  const root = (children) => ({ name: 'Order', kind: 'STRUCT', children });
  const versions = [
    { version: 1, id: 1, schemaType: 'PROTOBUF', location: root([oneof('small', [1]), oneof('large', [2, 3])]) },
    { version: 2, id: 2, schemaType: 'PROTOBUF', location: root([oneof('merged', [1, 2, 3])]) },
  ];
  const [before, after] = computeSchemaProvenance('orders', versions, { includeInterior: true }).versions;
  assert.equal(after.fields[0].pid, before.fields[1].pid);
});

test('CHECK reports selection and collection errors and handles signed intervals', () => {
  const columns = new Map([['age', type('INT')], ['payload', type('VARIANT')],
    ['profile', type('STRUCT', { fields: [field('city', type('VARCHAR'))] })]]);
  const check = (sql) => logicalCheckRule(sql, undefined, undefined, 'table', columns);
  assert.ok(check('(payload).city IS NULL').expr);
  assert.throws(() => check('(age).city IS NULL'), /Cannot select CHECK field/u);
  assert.throws(() => check('(profile).missing IS NULL'), /Unknown CHECK field/u);
  assert.throws(() => check('EVERY(age, x, TRUE)'), /requires an array or multiset/u);
  assert.ok(check("-INTERVAL '1' DAY < INTERVAL '0' SECOND").expr);
});

test('logical DDL preserves unresolved Protobuf names and reports invalid input', () => {
  assert.match(logicalDdlToNative('TYPE Unknown;', 'PROTOBUF', 'orders'), /Unknown value/u);
  assert.throws(() => logicalDdlToNative(null, 'AVRO', 'orders'), TypeError);
  assert.throws(() => logicalDdlToNative('USING TYPE X FOR TYPE X; TYPE X;', 'AVRO', 'orders'), /alias/u);
});
