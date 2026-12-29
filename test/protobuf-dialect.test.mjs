import assert from 'node:assert/strict';
import test from 'node:test';
import { decodeProtobufDatum, encodeProtobufDatum } from '../dist/serde.js';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';

const provider = new ProtobufSchemaProvider();
const source = `syntax = "proto2";
  option java_package = "targets = [TARGET_TYPE_FIELD, TARGET_TYPE_MESSAGE]";
  message Order {
    optional int32 count = 1 [targets = [TARGET_TYPE_FIELD, /* note */ TARGET_TYPE_MESSAGE]];
    optional string note = 2;
  }`;

test('descriptor target lists work through registration, references and payloads', () => {
  const parsed = provider.parse(source);
  assert.equal(parsed.value.file.options[0].value, 'targets = [TARGET_TYPE_FIELD, TARGET_TYPE_MESSAGE]');
  const note = parsed.value.file.declarations[0].fields[1];
  assert.equal(note.span.start.line, 5);
  assert.equal(note.span.start.column, 5);
  const root = 'syntax = "proto2"; import "order.proto"; message Envelope { optional Order order = 1; }';
  const refs = { 'order.proto': source };
  const input = { order: { count: 7, note: 'paid' } };
  const { payload, indexes } = encodeProtobufDatum(root, input, undefined, refs);
  assert.deepEqual(decodeProtobufDatum(root, payload, indexes, refs).value, input);
});

test('registry descriptor syntax keeps malformed lists and unresolved types visible', () => {
  assert.throws(() => provider.parse(source.replace('/* note */', ',')), /Invalid Protocol Buffers schema/);
  assert.throws(() => provider.parse(source.replace('string note', 'Missing note')), /Missing/);
  const edition = `edition = "2023"; message Choice {
    oneof value { option features = { field_presence: EXPLICIT }; Missing bad = 1; }
  }`;
  assert.throws(() => provider.parse(edition), /Missing/);
});
