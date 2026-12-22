import assert from 'node:assert/strict';
import test from 'node:test';
import { ProtobufSchemaProvider } from '../dist/schema-registry/schema/protobuf.js';
import { decodeProtobufFileDescriptor } from '../dist/schema-registry/schema/protobuf-descriptor.js';

const provider = new ProtobufSchemaProvider();
const reference = (name, schema, version = 1) => ({ name, subject: name, version, schemaType: 'PROTOBUF', schema, references: [] });

test('Protobuf preserves groups, editions and duplicate imports during normalization', () => {
  const group = provider.parse('syntax = "proto2"; message A { optional group Result = 1 { optional string id = 2; } }');
  assert.match(group.canonical, /optional group Result/u);
  assert.equal(decodeProtobufFileDescriptor(provider.formatSchema(group, 'serialized')).messageType[0].field[0].type, 10);
  const edition = provider.parse('edition = "2023"; message A { string id = 1; }');
  assert.match(edition.canonical, /edition = "2023"/u);
  assert.equal(decodeProtobufFileDescriptor(provider.formatSchema(edition, 'serialized')).edition, 1000);
  const duplicate = provider.parse(`syntax = "proto3";
    import "google/protobuf/timestamp.proto"; import "google/protobuf/timestamp.proto";
    message A { google.protobuf.Timestamp time = 1; }`, true);
  assert.equal((duplicate.canonical.match(/import "google\/protobuf\/timestamp.proto"/gu) ?? []).length, 1);
});

test('Protobuf formatting preserves empty declarations and streaming methods', () => {
  const source = `syntax = "proto2";
    package example;
    message Event {
      optional group Empty = 1 {}
      reserved 3;
      reserved 4 to 8;
      reserved 200 to max;
      extensions 100 to 120;
    }
    extend Event {}
    service EmptyService {}
    service Events {
      rpc Ping(Event) returns(Event);
      rpc Chat(stream Event) returns(stream Event) { option deprecated = true; };
    }`;
  const parsed = provider.parse(source, true);
  assert.match(parsed.canonical, /optional group Empty = 1 \{\};/u);
  assert.match(parsed.canonical, /reserved 3, 4 to 8, 200 to 536870911/u);
  assert.match(parsed.canonical, /extend \.example\.Event \{\}/u);
  assert.match(parsed.canonical, /service EmptyService \{\}/u);
  assert.match(parsed.canonical, /rpc Ping \(\.example\.Event\) returns \(\.example\.Event\);/u);
  assert.match(parsed.canonical, /rpc Chat \(stream \.example\.Event\) returns \(stream \.example\.Event\)/u);
  const stripped = provider.formatSchema(parsed, 'ignore_extensions');
  assert.doesNotMatch(stripped, /extensions 100|extend Event/u);
  assert.match(stripped, /option deprecated = true/u);
  assert.doesNotThrow(() => provider.parse(stripped));

  const oneof = provider.parse('syntax = "proto3"; message Event { oneof empty {} }');
  assert.match(oneof.canonical, /oneof empty \{\}/u);
});

test('Protobuf resolves enum references and reports malformed reference schemas', () => {
  const dependency = reference('common.proto', 'syntax = "proto3"; package common; enum State { UNKNOWN = 0; OPEN = 1; }');
  const source = 'syntax = "proto3"; import "common.proto"; message Order { common.State state = 1; }';
  const parsed = provider.parse(source, false, [dependency]);
  assert.equal(provider.toLogicalSchema(parsed).root.fields[0].schema.ref, 'common.State');
  assert.doesNotThrow(() => provider.parse(source, false, [dependency, dependency]));
  assert.throws(() => provider.parse(source, false, [dependency, { ...dependency, schema: 'message Other {}' }]), /Conflicting/u);
  assert.throws(() => provider.parse(source, false, [reference('common.proto', 'message {')]), /reference/u);
  const wrapper = provider.parse('syntax = "proto3"; import public "common.proto";', false, [dependency]);
  assert.throws(() => provider.toLogicalSchema(wrapper), /no top-level messages/u);
  const missing = { ...wrapper, value: { ...wrapper.value, files: [wrapper.value.file] } };
  assert.throws(() => provider.toLogicalSchema(missing), /Could not resolve/u);
});

test('Protobuf logical conversion handles metadata and damaged references', () => {
  const parsed = provider.parse('syntax = "proto3"; message Order { map<string, int32> counts = 1; }');
  const message = parsed.value.file.declarations[0];
  message.options = [{ name: '(confluent.message_meta)', value: {
    doc: 'Order', tags: ['public'], params: [{ key: { identifier: 'owner' }, value: 'sales' }],
  } }];
  const logical = provider.toLogicalSchema({ ...parsed, resolvedReferences: [reference('bad.proto', 'message {')] });
  assert.equal(logical.root.comment, 'Order');
  assert.deepEqual(logical.root.tags, ['public']);
  assert.equal(logical.root.params.owner, 'sales');
  message.fields[0].mapKeyType = 'unsupported';
  assert.equal(provider.toLogicalSchema(parsed).root.fields[0].schema.key.type, 'VARIANT');
});
