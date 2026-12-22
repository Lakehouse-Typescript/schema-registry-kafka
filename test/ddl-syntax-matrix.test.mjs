import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';

test('DDL handles nested angle brackets, enum metadata and quoted names across formats', () => {
  const ddl = `TYPE ROW<
    \`9id\` INT NOT NULL,
    labels STRING MULTISET NOT NULL,
    details STRUCT<ok BOOLEAN NOT NULL> NOT NULL,
    state ENUM('OPEN' COMMENT 'open', 'CLOSED' WITH ('label' = 'closed')) NOT NULL,
    choice UNION(left INT NOT NULL, right STRING NOT NULL) NOT NULL
  >;`;
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'events'));
  assert.deepEqual(json.required, ['9id', 'labels', 'details', 'state', 'choice']);
  assert.equal(json.properties.labels.uniqueItems, true);
  assert.equal(json.properties.details.properties.ok.type, 'boolean');
  assert.deepEqual(json.properties.state['confluent:enum'], [
    { name: 'OPEN', doc: 'open' }, { name: 'CLOSED', params: { label: 'closed' } },
  ]);
  assert.deepEqual(json.properties.choice.anyOf.map(({ type }) => type), ['integer', 'string']);

  const avro = JSON.parse(logicalDdlToNative(ddl, 'AVRO', 'events'));
  assert.equal(avro.fields[0].name, '_9id');
  assert.equal(avro.fields[1].type.logicalType, 'confluent:multiset');
  assert.deepEqual(avro.fields[4].type, ['int', 'string']);
  const proto = logicalDdlToNative(ddl, 'PROTOBUF', 'events');
  assert.match(proto, /int32 _9id = 1;/u);
  assert.match(proto, /oneof choice \{\s*int32 left = 5;\s*string right = 6;/u);
});

test('DDL applies scalar defaults and alternate SQL type spellings', () => {
  const ddl = `TYPE ROW (
    text CHARACTER VARYING, bytes BINARY VARYING(5), fixed CHAR, binary BINARY,
    amount DECIMAL, clock TIME, local TIMESTAMP WITHOUT TIME ZONE,
    utc TIMESTAMP WITH LOCAL TIME ZONE, scaled DECIMAL(12), zoned TIMESTAMP_LTZ(3)
  );`;
  const { properties } = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'events'));
  const scalar = (name) => properties[name].anyOf[0];
  assert.equal(scalar('text').type, 'string');
  assert.equal(scalar('bytes').contentEncoding, 'base64');
  assert.equal(scalar('fixed').maxLength, 1);
  assert.equal(scalar('binary').contentEncoding, 'base64');
  assert.deepEqual([scalar('amount').precision, scalar('amount').scale], [10, 0]);
  assert.equal(scalar('clock')['confluent:precision'], 0);
  assert.equal(scalar('local')['confluent:logicalType'], 'timestamp');
  assert.equal(scalar('utc')['confluent:logicalType'], 'timestamp_ltz');
  assert.deepEqual([scalar('scaled').precision, scalar('scaled').scale], [12, 0]);
  assert.equal(scalar('zoned')['confluent:precision'], 3);
});

test('DDL resolves local aliases and infers empty declarations', () => {
  const ddl = 'NAMESPACE shop; USING TYPE Alias FOR TYPE Item; STRUCT Item (); TYPE Alias;';
  const json = JSON.parse(logicalDdlToNative(ddl, 'JSON', 'events'));
  assert.equal(json.$ref, '#/$defs/shop.Item');
  assert.deepEqual(json.$defs['shop.Item'].properties, {});
  assert.deepEqual(JSON.parse(logicalDdlToNative(ddl, 'AVRO', 'events')).fields, []);
  assert.match(logicalDdlToNative(ddl, 'PROTOBUF', 'events'), /message Item \{/u);
});
