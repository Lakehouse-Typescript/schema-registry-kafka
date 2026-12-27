import assert from 'node:assert/strict';
import test from 'node:test';
import { compileProtoFiles, includeWellKnownImports, parseProto } from 'buffers-protocol/compiler';
import { encodeMessage } from 'buffers-protocol/runtime';
import * as publicApi from '../dist/index.js';
import { expandAvroReferences } from '../dist/avro-references.js';
import { protobufSourceToText, isSerializedProtobufSchema } from '../dist/protobuf-source.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const descriptorSchema = compileProtoFiles(includeWellKnownImports([
  parseProto('syntax = "proto2"; import "google/protobuf/descriptor.proto";', 'descriptor-test.proto'),
]));

function descriptor(value) {
  return Buffer.from(encodeMessage(descriptorSchema, 'google.protobuf.FileDescriptorProto', value)).toString('base64');
}

function serialized(source) {
  return provider.formatSchema(provider.parse(source), 'serialized');
}

test('the public entry point exposes the registry and serializers', async () => {
  assert.equal(typeof publicApi.SchemaRegistryService, 'function');
  assert.equal(typeof publicApi.SchemaRegistrySerde, 'function');
  assert.doesNotThrow(() => publicApi.validateAvroSchema('"string"'));
  assert.deepEqual(Object.keys(await import('../dist/schema-registry/schema/provider.js')), []);
});

test('serialized Protobuf descriptors retain nested types, maps, oneofs, options and services', () => {
  const source = `syntax = "proto3"; package shop;
    import public "google/protobuf/timestamp.proto";
    message Order {
      string id = 1;
      optional int32 count = 2;
      map<string, int64> amounts = 3;
      oneof data { string text = 4; bool flag = 5; }
      enum State { option allow_alias = true; UNKNOWN = 0; OPEN = 1; OTHER = 1;
        reserved 2 to 5; reserved "old"; }
      message Inner { bytes value = 1; }
      reserved 8 to 10; reserved "previous";
      google.protobuf.Timestamp time = 11;
    }
    service Orders { rpc Watch (stream Order) returns (stream Order); rpc Get (Order) returns (Order); }`;
  const bytes = serialized(source);
  assert.equal(isSerializedProtobufSchema(bytes), true);
  const result = protobufSourceToText(`  ${bytes}\n`);
  for (const expected of [
    'syntax = "proto3"', 'package shop', 'import public "google/protobuf/timestamp.proto"',
    'message Inner', 'enum State', 'option allow_alias = true', 'reserved 2 to 5', 'reserved "old"',
    'optional int32 count', 'map<string, int64> amounts', 'oneof data', 'reserved 8 to 10',
    'reserved "previous"', '.google.protobuf.Timestamp time', 'rpc Watch(stream .shop.Order)',
    'rpc Get(.shop.Order) returns (.shop.Order)',
  ]) assert.ok(result.includes(expected), expected);
  assert.doesNotThrow(() => provider.parse(result));
  assert.equal(protobufSourceToText(source), source);
  assert.equal(isSerializedProtobufSchema('not base64!'), false);
  assert.equal(isSerializedProtobufSchema('abc'), false);
});

test('proto2 descriptors retain defaults, labels, extensions and field options', () => {
  const result = protobufSourceToText(serialized(`syntax = "proto2";
    message Item {
      required string id = 1 [default = "unknown", deprecated = true];
      optional bytes data = 2 [default = "abc"];
      repeated int32 numbers = 3 [packed = false];
      extensions 100 to 110;
      extend Item { optional string extra = 100; }
    }
    extend Item { repeated string labels = 101; optional int32 rank = 102; }`));
  for (const expected of [
    'syntax = "proto2"', 'required string id', 'default = "unknown"', 'deprecated = true',
    'optional bytes data', 'default = "abc"', 'repeated int32 numbers', 'packed = false',
    'extensions 100 to 110', 'extend .Item', 'repeated string labels', 'optional int32 rank',
  ]) assert.ok(result.includes(expected), expected);
});

test('descriptor conversion rejects invalid names, field types and map entries', () => {
  const invalid = [
    [{ name: 'file.proto', messageType: [{ name: 'bad-name' }] }, /descriptor name/u],
    [{ messageType: [{ name: 'Good' }] }, /serialized Protobuf descriptor/u],
    [{ name: 'file.proto', messageType: [{ name: 'Good', field: [{ name: 'x', number: 1, type: 99 }] }] }, /field type/u],
    [{ name: 'file.proto', messageType: [{ name: 'Good',
      field: [{ name: 'x', number: 1, type: 11, typeName: '.Good.Entry' }],
      nestedType: [{ name: 'Entry', options: { mapEntry: true }, field: [] }],
    }] }, /map descriptor/u],
  ];
  for (const [value, message] of invalid) {
    assert.throws(() => protobufSourceToText(descriptor(value)), message);
  }
  const weak = descriptor({ name: 'file.proto', syntax: 'proto3', dependency: ['a.proto', 'b.proto'],
    publicDependency: [0], weakDependency: [1], messageType: [{ name: 'Good',
      field: [{ name: 'x', number: 1, type: 11, typeName: 'Other' }],
    }] });
  assert.match(protobufSourceToText(weak), /import public "a.proto";\nimport weak "b.proto";/u);
  assert.match(protobufSourceToText(weak), /\.Other x/u);
  const requiredExtension = descriptor({ name: 'file.proto', messageType: [{ name: 'Good' }],
    extension: [{ name: 'extra', number: 100, type: 5, label: 2, extendee: '.Good' }] });
  assert.match(protobufSourceToText(requiredExtension), /required int32 extra/u);
});

test('Avro references expand in the surrounding namespace and retain recursive names', () => {
  const detail = { type: 'record', name: 'Detail', namespace: 'shop', fields: [
    { name: 'id', type: 'string' }, { name: 'next', type: ['null', 'Detail'] },
  ] };
  const root = { type: 'record', name: 'Order', namespace: 'shop', fields: [
    { name: 'details', type: { type: 'array', items: 'Detail' } },
    { name: 'byId', type: { type: 'map', values: 'shop.Detail' } },
    { name: 'wrapped', type: { type: ['null', 'Detail'] } },
    null, 'invalid field', [],
  ] };
  const expanded = expandAvroReferences(root, [{ name: 'shop.Detail', schema: detail }]);
  assert.deepEqual(expanded.fields[0].type.items, detail);
  assert.equal(expanded.fields[1].type.values, 'shop.Detail');
  assert.deepEqual(expanded.fields[2].type.type, ['null', 'Detail']);
  assert.deepEqual(expanded.fields.slice(3), [null, 'invalid field', []]);
  assert.equal(root.fields[0].type.items, 'Detail');
});

test('Avro reference names distinguish namespaces and leave ambiguous names alone', () => {
  const references = ['one', 'two'].map((namespace) => ({ name: `${namespace}.Item`,
    schema: { type: 'record', name: 'Item', namespace, fields: [] } }));
  assert.equal(expandAvroReferences('Item', references), 'Item');
  assert.deepEqual(expandAvroReferences('one.Item', references), references[0].schema);
  assert.deepEqual(expandAvroReferences(['two.Item', 'string', null, 1], references),
    [references[1].schema, 'string', null, 1]);
});

test('Confluent framing rejects invalid IDs, indexes and malformed varints', () => {
  const { encodeConfluentFrame, decodeConfluentFrame, decodeProtobufMessageIndexes, SchemaFrameError } = publicApi;
  const payload = Uint8Array.of(42);
  for (const id of [NaN, Infinity, 0.5, 0x8000_0000]) {
    assert.throws(() => encodeConfluentFrame(id, payload), SchemaFrameError);
  }
  for (const indexes of [[-1], [0.5], [0x8000_0000], Array(129).fill(1)]) {
    assert.throws(() => encodeConfluentFrame(1, payload, indexes), SchemaFrameError);
  }
  for (const bytes of [[], [1], [2, 1], [2, 128], [255, 255, 255, 255, 255],
    [130, 2], [255, 255, 255, 255, 127]]) {
    assert.throws(() => decodeProtobufMessageIndexes(Uint8Array.from(bytes)), SchemaFrameError);
  }
  const frame = encodeConfluentFrame(0x7fff_ffff, payload, [0x7fff_ffff, 128]);
  assert.deepEqual(decodeConfluentFrame(frame, true), { schemaId: 0x7fff_ffff, indexes: [0x7fff_ffff, 128], payload });
});

test('a missing Protobuf index cannot shift the payload into the index path', () => {
  const { encodeConfluentFrame, SchemaFrameError } = publicApi;
  const indexes = [4, , 1];
  assert.throws(() => encodeConfluentFrame(2, Uint8Array.of(2, 7), indexes), SchemaFrameError);
});

test('Protobuf index paths use unsigned varints across the full ZigZag range', () => {
  const { encodeConfluentFrame, decodeConfluentFrame, decodeProtobufMessageIndexes, SchemaFrameError } = publicApi;
  const indexes = [63, 64, 0x4000_0000, 0x7fff_ffff];
  const payload = Uint8Array.of(7);
  const frame = encodeConfluentFrame(42, payload, indexes);
  assert.deepEqual([...frame], [
    0, 0, 0, 0, 42, 8, 126, 128, 1, 128, 128, 128, 128, 8, 254, 255, 255, 255, 15, 7,
  ]);
  assert.deepEqual(decodeConfluentFrame(frame, true), { schemaId: 42, indexes, payload });
  assert.throws(() => decodeProtobufMessageIndexes(Uint8Array.of(2, 128, 128, 128, 128, 16)), SchemaFrameError);
});
