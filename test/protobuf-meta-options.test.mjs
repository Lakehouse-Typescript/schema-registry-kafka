import assert from 'node:assert/strict';
import test from 'node:test';
import { parseProto } from 'buffers-protocol/compiler';
import { encodeProtobufDatum, decodeProtobufDatum } from '../dist/serde.js';
import { withoutSchemaTagOptions } from '../dist/protobuf-imports.js';

test('the registry compiles dotted and named Confluent parameters for Protobuf messages', () => {
  const source = `syntax = "proto3";
    import "confluent/meta.proto";
    option (confluent.file_meta).params = { owner: "billing" };
    message Order {
      option (confluent.message_meta).doc = "Order";
      option (confluent.message_meta).params = { region: "eu" owner: "sales" };
      option (confluent.message_meta).params = { key: "state" value: "new" };
      string id = 1 [(confluent.field_meta) = { params: { team: "finance" } }];
    }`;
  const { payload, indexes } = encodeProtobufDatum(source, { id: 'A' });
  assert.deepEqual(decodeProtobufDatum(source, payload, indexes).value, { id: 'A' });
  const file = parseProto(source, 'orders.proto');
  const original = structuredClone(file);
  const compiled = withoutSchemaTagOptions(file);
  assert.deepEqual(file, original);
  const meta = compiled.declarations[0].options.find(entry => entry.name === '(confluent.message_meta)');
  assert.deepEqual(meta.value.entries.map(entry => entry.value.entries.map(({ value }) => value)),
    [['region', 'eu'], ['owner', 'sales'], ['state', 'new']]);
});

test('other options and malformed map entries stay visible to the compiler', () => {
  const source = `syntax = "proto3"; message Order {
    option (other.message_meta).params = { region: "uk" };
    option (confluent.message_meta) = {
      params: { key: "owner" unexpected: "sales" }
      params: { price: 42 }
      unknown_field: "still checked"
    };
  }`;
  const file = parseProto(source, 'orders.proto');
  assert.deepEqual(withoutSchemaTagOptions(file).declarations[0].options, file.declarations[0].options);
});
