import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/index.js';
import { schemaGuid } from '../dist/schema-registry/schema/identity.js';
import { applyRegistryRecord, diffRegistryState, recordsForRegistryState } from '../dist/schema-registry/storage/kafka-format.js';

const apply = (state, key, value, timestamp) => applyRegistryRecord(state, JSON.stringify(key),
  value === undefined ? undefined : JSON.stringify(value), timestamp);
const schemaKey = (subject, version) => ({ keytype: 'SCHEMA', subject, version });

test('schema replay retains timestamps, metadata and generated IDs across older records', () => {
  const state = createRegistryState();
  const schema = '"string"';
  const first = schemaKey(':team:orders', 1);
  apply(state, first, { id: 8, schema, md5: 'invalid', createTs: 'invalid',
    metadata: { properties: { 'confluent:version': '1' }, sensitive: ['value'] } }, '2020-01-01T00:00:00Z');
  const version = state.subjects[':team:orders'][0];
  assert.equal(version.createdAt, '2020-01-01T00:00:00.000Z');
  assert.equal(version.metadata.properties['confluent:version'], '1');
  const key = JSON.stringify([':team:', 8]);
  assert.equal(state.schemas[key].guid, schemaGuid(schema, [], { properties: { 'confluent:version': '1' }, sensitive: ['value'] }));
  apply(state, first, { id: 8, schema, deleted: true }, 'not a date');
  assert.equal(state.subjects[':team:orders'][0].createdAt, version.createdAt);
  assert.equal(state.deletedSubjects[':team:orders'], true);
  apply(state, schemaKey('customers', 1), { id: 12, schema,
    metadata: { properties: { 'confluent:version': '1', owner: 'team' } },
    ruleSet: { domainRules: [{ name: 'check', type: 'CEL', expr: 'true' }] }, createTs: '1600000000000' });
  assert.equal(state.subjects.customers[0].metadata.properties['confluent:version'], '1');
  assert.equal(state.schemas[JSON.stringify(['.', 12])].metadata.properties.owner, 'team');
  assert.equal(state.nextSchemaId, 13);
  const restored = createRegistryState();
  for (const record of recordsForRegistryState(state)) {
    applyRegistryRecord(restored, record.key, record.value ?? undefined, undefined);
  }
  assert.deepEqual(restored.subjects, state.subjects);
  assert.deepEqual(restored.schemas, state.schemas);
});

test('record replay ignores malformed keys and values and handles context variants', () => {
  const state = createRegistryState();
  const before = structuredClone(state);
  for (const [key, value] of [
    [schemaKey('orders', 0), { id: 1, schema: '"string"' }],
    [schemaKey('orders', 1), { id: -1, schema: '"string"' }],
    [schemaKey('orders', 1), { id: 1 }],
    [{ keytype: 'CONFIG' }, 'invalid'],
    [{ keytype: 'ASSOC', subject: 'orders' }, {}],
    [{ keytype: 'CONTEXT' }, {}],
    [{ keytype: 'DELETE_SUBJECT' }, {}],
  ]) apply(state, key, value);
  assert.deepEqual(state, before);
  for (const context of ['', '.', 'default', ':team:', 'other']) {
    apply(state, { keytype: 'CONTEXT', context }, {});
  }
  assert.equal(state.contexts[':team:'], true);
  assert.equal(state.contexts[':other:'], true);
  apply(state, { keytype: 'MODE', subject: ':team:' }, { mode: 'bad' });
  assert.equal(state.contextModes[':team:'], 'READWRITE');
  apply(state, { keytype: 'MODE', subject: ':team:' });
  assert.equal(state.contextModes[':team:'], undefined);
  apply(state, { keytype: 'CONFIG', subject: 'orders' }, {});
  assert.deepEqual(state.subjectConfigs.orders, {});
  assert.equal(recordsForRegistryState(state).some(({ key }) => key.includes('"CONFIG"')), false);
  assert.ok(diffRegistryState(before, state).length > 0);
});

test('association replay uses key fields when older records omit them', () => {
  const state = createRegistryState();
  const key = { keytype: 'ASSOC', subject: 'orders', resourceName: 'orders', resourceNamespace: 'cluster',
    resourceType: 'topic', associationType: 'value' };
  apply(state, { ...key, tenant: 'other' }, { guid: 'guid', resourceId: 'id' });
  assert.equal(state.associations.length, 0);
  apply(state, key, { guid: 'guid', resourceId: 'id', lifecycle: 'WEAK' }, '2021-01-01T00:00:00Z');
  assert.equal(state.associations[0].subject, 'orders');
  assert.equal(state.associations[0].lifecycle, 'WEAK');
  const created = state.associations[0].createTs;
  apply(state, key, { guid: 'new', resourceId: 'id', associationType: 'value', frozen: true }, 'invalid');
  assert.equal(state.associations[0].createTs, created);
  assert.equal(state.associations[0].frozen, true);
  apply(state, key);
  assert.deepEqual(state.associations, []);
  apply(state, { ...key, associationType: 'invalid' }, { guid: 'guid', resourceId: 'id' });
  assert.deepEqual(state.associations, []);
});
