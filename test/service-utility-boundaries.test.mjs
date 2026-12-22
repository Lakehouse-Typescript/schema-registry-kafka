import assert from 'node:assert/strict';
import test from 'node:test';
import { createRegistryState } from '../dist/schema-registry/domain/types.js';
import {
  associationResponse, associationSubject, compareAssociations, displayContextName, normalizeConfigScopeSubject,
  normalizeContextName, qualifyAliasWithParent, qualifyAssociationSubject, removeRules, schemaStoreKey,
  toAssociation, toAssociationInfo, toResponse, versionsToCheck,
} from '../dist/schema-registry/service/registry-service-utils.js';

test('context and association utilities preserve explicit and default scopes', () => {
  assert.equal(normalizeConfigScopeSubject(':.:orders'), 'orders');
  assert.equal(normalizeConfigScopeSubject(':.:'), undefined);
  assert.equal(normalizeContextName(':team'), ':team:');
  assert.equal(normalizeContextName(':'), '.');
  assert.equal(displayContextName('team'), 'team');
  assert.equal(qualifyAliasWithParent(':team:orders', ':other:alias'), ':other:alias');
  assert.equal(qualifyAssociationSubject('orders', ':team:'), ':team:orders');
  assert.equal(qualifyAssociationSubject(':.team:orders', ':other:'), ':.team:orders');
  assert.equal(associationSubject('cluster', 'orders', 'value'), ':.cluster:orders-value');
  assert.deepEqual(associationResponse([]), { resourceName: '', resourceNamespace: '', resourceType: 'topic', associations: [] });
  const association = { subject: 'orders', resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id',
    resourceType: 'topic', associationType: 'value', lifecycle: 'WEAK', frozen: false, guid: 'guid', createTs: 1, updateTs: 2 };
  assert.equal(toAssociation(association).frozen, undefined);
  assert.equal(toAssociation({ ...association, frozen: true }).frozen, true);
  assert.equal(toAssociationInfo({ ...association, frozen: true }).frozen, true);
  assert.equal(associationResponse([association]).resourceId, 'id');
  assert.ok(compareAssociations(association, { ...association, subject: 'z' }) < 0);
});

test('version responses tolerate legacy timestamps and rule removal covers every group', () => {
  const state = createRegistryState();
  const schema = { id: 1, guid: 'guid', schemaType: 'AVRO', schema: '"string"', references: [], createdAt: 'invalid',
    metadata: { properties: { owner: 'team' } }, schemaTags: [] };
  const version = { subject: 'orders', context: '.', id: 1, version: 1, deleted: true, createdAt: 'invalid',
    metadata: { properties: { 'confluent:version': '1' } } };
  state.schemas[schemaStoreKey('.', 1)] = schema;
  assert.throws(() => toResponse(state, version), /Version/u);
  const response = toResponse(state, version, true);
  assert.equal(response.ts, undefined);
  assert.equal(response.createTs, undefined);
  assert.equal(response.deleted, true);
  assert.deepEqual(response.metadata.properties, { 'confluent:version': '1', owner: 'team' });
  assert.throws(() => toResponse(state, { ...version, id: 2 }, true), /Version/u);
  const rule = (name) => ({ name, type: 'CEL' });
  const rules = { migrationRules: [rule('a')], domainRules: [rule('b')], encodingRules: [rule('c')], enableAt: 'ALL' };
  assert.equal(removeRules(undefined, ['a']), undefined);
  assert.deepEqual(removeRules(rules, ['a', 'c']), {
    migrationRules: [], domainRules: [rule('b')], encodingRules: [], enableAt: 'ALL',
  });
  const versions = [version, { ...version, version: 2, deleted: false }, { ...version, version: 3, deleted: false }];
  assert.deepEqual(versionsToCheck('BACKWARD', versions).map(({ version }) => version), [3]);
  assert.deepEqual(versionsToCheck('BACKWARD_TRANSITIVE', versions).map(({ version }) => version), [2, 3]);
});
