import assert from 'node:assert/strict';
import test from 'node:test';
import { parseProto } from 'buffers-protocol/compiler';
import { expandAvroReferences } from '../dist/avro-references.js';
import { AvroSchemaProvider } from '../dist/schema-registry/schema/avro.js';
import { JsonSchemaProvider } from '../dist/schema-registry/schema/json-schema.js';
import { compareLogicalSchemas } from '../dist/schema-registry/schema/logical.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';
import { decodeProtobufFileDescriptor, serializeProtobufDescriptor } from '../dist/schema-registry/schema/protobuf-descriptor.js';

const parsed = (schemaType, value, resolvedReferences = []) => ({
  schemaType, value, resolvedReferences, source: '', canonical: '',
});
const reference = (schemaType, name, schema) => ({
  schemaType, name, schema, subject: name, version: 1, references: [],
});

test('Avro reference expansion distinguishes namespaces and expands each definition once', () => {
  const first = { name: 'a.Address', type: 'record', fields: [{ name: 'street', type: 'string' }] };
  const second = { name: 'b.Address', type: 'record', fields: [] };
  const references = [{ name: 'first', schema: first }, { name: 'second', schema: second }];
  const source = { type: 'record', name: 'Root', namespace: 'a', fields: [
    { name: 'one', type: 'Address' }, { name: 'two', type: 'b.Address' },
    { name: 'again', type: 'a.Address' }, { name: 'many', type: { type: 'array', items: 'b.Address' } },
  ] };
  const expanded = expandAvroReferences(source, references);
  assert.deepEqual(expanded.fields[0].type, first);
  assert.deepEqual(expanded.fields[1].type, second);
  assert.equal(expanded.fields[2].type, 'a.Address');
  assert.equal(expanded.fields[3].type.items, 'b.Address');
  assert.equal(source.fields[0].type, 'Address');
  assert.equal(expandAvroReferences('Address', references), 'Address');
  assert.deepEqual(expandAvroReferences(['first', 'first', null], references), [first, 'first', null]);
  assert.deepEqual(expandAvroReferences({ type: { type: 'map', values: 'first' }, fields: [null, 3] }, references),
    { type: { type: 'map', values: first }, fields: [null, 3] });
});

test('Avro logical conversion handles unknown parsed shapes', () => {
  const provider = new AvroSchemaProvider();
  assert.deepEqual(provider.locationTree(parsed('AVRO', { type: 42 })), { name: null, kind: 'SCALAR' });
  assert.equal(provider.toLogicalSchema(parsed('AVRO', { type: 'fixed' })).root.length, 0);
  const recursive = provider.parse('{"type":"record","name":"Node","fields":[{"name":"next","type":"Node"}]}');
  assert.throws(() => provider.validate(recursive), /finite|recursive/u);
});

test('Avro validates defaults against forward declarations and finite named values', () => {
  const provider = new AvroSchemaProvider();
  for (const fieldType of [{ type: null }, { type: 'Missing' }]) {
    const schema = { type: 'record', name: 'Root', fields: [
      { name: 'bad', type: 'Bad', default: { x: 1 } },
      { name: 'declaration', type: { type: 'record', name: 'Bad', fields: [{ name: 'x', type: fieldType }] } },
    ] };
    assert.throws(() => provider.parse(JSON.stringify(schema)), /Invalid default for Avro field 'Root.bad.x'/u);
  }
  const state = reference('AVRO', 'State', '{"type":"enum","name":"State","symbols":["OPEN"]}');
  const named = provider.parse('"State"', false, [state]);
  assert.doesNotThrow(() => provider.validate(named));
  assert.doesNotThrow(() => provider.validate(parsed('AVRO', {
    type: 'record', name: 'Broken', fields: [{ name: 'x', type: { type: 42 } }],
  })));
});

test('JSON references report invalid documents and unresolved pointer paths', () => {
  const provider = new JsonSchemaProvider();
  for (const schema of ['{', 'null', '1']) {
    assert.throws(() => provider.toLogicalSchema(parsed('JSON', { $ref: 'dep' }, [reference('JSON', 'dep', schema)])), /reference/u);
  }
  const duplicateId = [
    reference('JSON', 'one', '{"$id":"https://example.test/shared","type":"string"}'),
    reference('JSON', 'two', '{"$id":"https://example.test/shared","type":"integer"}'),
  ];
  assert.throws(() => provider.parse('{}', false, duplicateId), /Invalid JSON Schema reference 'two'.*already exists/u);
  const missing = provider.toLogicalSchema(parsed('JSON', { $ref: '#/example/child', example: 'text' }));
  assert.equal(missing.root.type, 'NAMED_TYPE_REF');
  assert.equal(missing.root.ref, '$root#/example/child');
  assert.equal(provider.toLogicalSchema(parsed('JSON', { $ref: 'missing' })).root.ref, 'missing#');
  const invalidType = parsed('JSON', { type: 42 });
  assert.equal(provider.checkCompatibility(invalidType, provider.parse('{"type":"string"}')).isCompatible, true);
});

test('logical comparison follows named aliases and explains conflicting Avro aliases', () => {
  const ref = (name) => ({ type: 'NAMED_TYPE_REF', ref: name });
  const aliases = { A: ref('B'), B: { type: 'INT' } };
  assert.deepEqual(compareLogicalSchemas({ root: ref('A'), namedTypes: aliases },
    { root: { type: 'INT' } }, 'AVRO', ['ICEBERG_V2']), []);
  const struct = (...fields) => ({ root: { type: 'STRUCT', fields } });
  const field = (name, extra = {}) => ({ name, schema: { type: 'INT' }, ...extra });
  const findings = compareLogicalSchemas(struct(field('old')),
    struct(field('new', { aliases: ['old'] }), field('old')), 'AVRO', ['ICEBERG_V2']);
  assert.match(findings.find(({ rule }) => rule === 'FIELD_RENAMED').message, /Remove the alias/u);
});

test('Protobuf descriptors preserve unresolved names and logical conversion tolerates missing types', () => {
  const source = 'syntax = "proto3"; package shop; message Order { Missing item = 1; }';
  const file = parseProto(source, 'order.proto');
  const descriptor = decodeProtobufFileDescriptor(serializeProtobufDescriptor(file, source, new Set(), new Map(), new Map()));
  assert.equal(descriptor.messageType[0].field[0].typeName, '.Missing');
  const provider = new ProtobufSchemaProvider();
  const value = provider.parse('syntax = "proto3"; message Order { string item = 1; }');
  value.value.file.declarations[0].fields[0].type = 'Missing';
  assert.equal(provider.locationTree(value).children[0].kind, 'SCALAR');
});

test('Protobuf canonicalization and unused references handle optional values', () => {
  const provider = new ProtobufSchemaProvider();
  const value = provider.parse('syntax = "proto3"; message Order { string item = 1; }');
  value.value.file.options = [{ name: 'java_package', value: null }];
  assert.match(provider.formatSchema(value, 'ignore_extensions'), /java_package = null/u);
  const withReference = { ...value, resolvedReferences: [
    reference('PROTOBUF', 'common.proto', 'syntax = "proto3"; package common; enum State { UNKNOWN = 0; }'),
  ] };
  assert.equal(provider.toLogicalSchema(withReference).root.name, 'Order');
});
