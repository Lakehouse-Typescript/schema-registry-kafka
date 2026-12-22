import assert from 'node:assert/strict';
import test from 'node:test';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';

const provider = new JsonSchemaProvider();
const schemas = [
  true, false, {},
  { type: 'null' }, { type: 'boolean' }, { type: 'integer', minimum: 0, maximum: 100 },
  { type: 'number', exclusiveMinimum: 0, exclusiveMaximum: 10, multipleOf: 0.5 },
  { type: 'string', minLength: 2, maxLength: 10, pattern: '^[a-z]+$' },
  { type: 'string', 'connect.type': 'bytes', minLength: 4, maxLength: 4 },
  { type: 'string', 'connect.type': 'bytes', maxLength: 20 },
  { type: 'integer', 'connect.type': 'int32', title: 'org.apache.kafka.connect.data.Time' },
  { type: 'integer', 'connect.type': 'int64', 'flink.type': 'timestamp' },
  { type: 'number', 'connect.type': 'bytes', title: 'org.apache.kafka.connect.data.Decimal' },
  { type: 'number', 'connect.type': 'bytes', title: 'org.apache.kafka.connect.data.Decimal',
    'connect.parameters': { 'connect.decimal.precision': 18, scale: 4 } },
  { type: 'string', enum: ['OPEN', 'CLOSED'] }, { enum: [null, 1, '1', 'OPEN'] }, { const: 'OPEN' },
  { type: 'array', items: { type: 'integer' }, minItems: 1, uniqueItems: true },
  { type: 'array', items: [true, { type: 'string' }], additionalItems: false },
  { type: 'object', additionalProperties: { type: 'string' } },
  { type: 'object', properties: { id: { type: 'string' }, count: { type: 'integer', default: 0 } },
    required: ['id'], additionalProperties: false },
  { anyOf: [{ type: 'null' }, { type: 'string' }, { type: 'integer' }] },
  { oneOf: [
    { type: 'object', properties: { kind: { const: 'a' } }, required: ['kind'] },
    { type: 'object', properties: { kind: { const: 'b' } }, required: ['kind'] },
  ] },
  { allOf: [{ type: 'object', properties: { id: { type: 'string' } } },
    { type: 'object', properties: { count: { type: 'integer' } }, required: ['count'] }] },
];

test('JSON Schema conversion and compatibility retain supported shapes across a schema matrix', () => {
  const parsed = schemas.map((schema) => provider.parse(JSON.stringify(schema)));
  for (const schema of parsed) {
    assert.ok(provider.locationTree(schema).kind);
    for (const edition of ['V1', 'V2']) assert.ok(provider.toLogicalSchema(schema, edition).root.type);
    assert.equal(provider.checkCompatibility(schema, schema).isCompatible, true, schema.source);
    for (const reader of parsed) {
      const result = provider.checkCompatibility(schema, reader);
      assert.equal(result.isCompatible, result.messages.length === 0);
    }
  }
  assert.equal(provider.toLogicalSchema(parsed[8]).root.type, 'BINARY');
  assert.equal(provider.toLogicalSchema(parsed[9]).root.type, 'VARBINARY');
  assert.deepEqual(provider.toLogicalSchema(parsed[13]).root, { type: 'DECIMAL', nullable: false, precision: 18, scale: 4 });
  assert.equal(provider.checkCompatibility(parsed[5], parsed[6]).isCompatible, false);
});
