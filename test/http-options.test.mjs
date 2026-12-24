import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';

async function registry(t, store = new InMemoryRegistryStore()) {
  const service = new SchemaRegistryService({ store, modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => { await server.close(); await service.close(); });
  const base = `http://127.0.0.1:${server.server.address().port}`;
  return async (method, path, body) => {
    const response = await fetch(base + path, { method, ...(body === undefined ? {} : {
      headers: { 'content-type': 'application/json' }, body: JSON.stringify(body),
    }) });
    const text = await response.text();
    const raw = response.ok && method === 'DELETE' && path.startsWith('/config');
    return { status: response.status, body: raw ? text : text ? JSON.parse(text) : undefined };
  };
}

const schema = { schemaType: 'AVRO', schema: JSON.stringify({ type: 'record', name: 'Order',
  fields: [{ name: 'id', type: 'string' }] }) };
const metadata = { properties: { owner: 'orders' }, tags: { '/id': ['key'] }, sensitive: ['owner'] };
const ruleSet = { domainRules: [{ name: 'check', type: 'CEL', kind: 'CONDITION', expr: 'true' }] };

test('HTTP schema routes preserve metadata, rules and requested formats', async (t) => {
  const request = await registry(t);
  const registered = await request('POST', '/subjects/orders/versions?format=LOGICAL', { ...schema, metadata, ruleSet });
  assert.equal(registered.status, 200);
  assert.ok(registered.body.metadata);
  assert.ok(registered.body.ruleSet);
  const { id, guid } = registered.body;
  for (const path of [
    `/schemas/ids/${id}?subject=orders&format=RESOLVED&referenceFormat=original&fetchMaxId=true`,
    `/schemas/ids/${id}/schema?subject=orders&format=RESOLVED`,
    `/schemas/ids/${id}/subjects?subject=orders`, `/schemas/ids/${id}/versions?subject=orders`,
    `/schemas/guids/${guid}?format=RESOLVED`, `/schemas/guids/${guid}/ids`,
    '/subjects/orders/versions/1?format=RESOLVED&referenceFormat=original&findTags=key',
    '/subjects/orders/versions/1/schema?format=RESOLVED',
    '/subjects/orders/metadata?key=owner&value=orders&format=RESOLVED',
    '/schemas?subject=orders&subjectPrefix=ord&ruleType=CEL&resourceType=topic&associationType=value&lifecycle=STRONG',
  ]) {
    const result = await request('GET', path);
    assert.equal(result.status, 200, path);
  }
  const tagged = await request('POST', '/subjects/orders/versions/1/tags', {
    newVersion: 2, metadata, rulesToMerge: { domainRules: [] }, rulesToRemove: [],
    tagsToAdd: [{ schemaEntity: { entityPath: 'Order.id', entityType: 'sr_field' }, tags: ['key'] }],
  });
  assert.equal(tagged.status, 200, JSON.stringify(tagged.body));
  assert.equal((await request('POST', '/compatibility/subjects/orders/versions/1?verbose=true', schema)).body.is_compatible, true);
  assert.equal((await request('POST', '/compatibility/subjects/orders/versions?verbose=true', schema)).body.is_compatible, true);
  assert.equal((await request('GET', '/subjects?subjectPrefix=&deletedOnly=false')).status, 200);
  assert.equal((await request('GET', '/contexts?offset=0&limit=1')).status, 200);
});

test('HTTP configuration accepts complete metadata and rule options', async (t) => {
  const request = await registry(t);
  const config = { compatibility: 'FULL', compatibilityPolicy: 'logical', compatibilityGroup: 'major', normalize: true,
    aliasForDeks: 'key', validateFields: true, validateNewSchemas: true, validateRules: true,
    defaultMetadata: metadata, overrideMetadata: metadata, defaultRuleSet: ruleSet, overrideRuleSet: ruleSet };
  const result = await request('PUT', '/config/orders', config);
  assert.equal(result.status, 200);
  assert.equal(result.body.compatibility, 'FULL');
  assert.equal((await request('GET', '/config/orders?defaultToGlobal=true')).status, 200);
  assert.equal((await request('PUT', '/config/alias', { alias: 'orders' })).status, 200);
  assert.equal((await request('DELETE', '/config/alias')).status, 200);
});

test('HTTP association routes preserve filters, context and batch results', async (t) => {
  const request = await registry(t);
  await request('POST', '/subjects/shared/versions', schema);
  const resource = { resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'resource-1', resourceType: 'topic' };
  const association = { associationType: 'value', subject: 'shared', lifecycle: 'WEAK', frozen: false, normalize: true };
  const created = await request('POST', '/associations?context=.', { ...resource, associations: [association] });
  assert.equal(created.status, 200);
  for (const path of [
    '/associations/subjects/shared?resourceType=topic&associationType=value&lifecycle=WEAK',
    '/associations/resources/resource-1?resourceType=topic&associationType=value&lifecycle=WEAK',
    '/associations/resources/cluster/orders?resourceType=topic&associationType=value&lifecycle=WEAK',
  ]) {
    const result = await request('GET', path);
    assert.equal(result.status, 200, path);
    assert.equal(result.body.length, 1, path);
  }
  const batch = await request('POST', '/associations:batchGet?includeSchemas=true', { requests: [
    { ...resource, associationTypes: ['value'], lifecycle: 'WEAK' }, { resourceId: 'missing' },
  ] });
  assert.equal(batch.status, 207);
  assert.ok(batch.body.results[0].result.associations[0].schema);
  const mutation = await request('POST', '/associations:batchMutate?context=.', { requests: [{ ...resource,
    associations: [{ opType: 'UPSERT', ...association }] }] });
  assert.equal(mutation.status, 207);
  assert.ok(mutation.body.results[0].result);
  const deleted = await request('DELETE', '/associations/resources/resource-1?resourceType=topic&associationType=value&async=true');
  assert.equal(deleted.status, 202);
});

test('a strongly associated subject cannot be referenced', async (t) => {
  const request = await registry(t);
  const created = await request('POST', '/associations', { resourceName: 'orders', resourceNamespace: 'cluster',
    resourceId: 'resource-1', associations: [{ schema, lifecycle: 'STRONG' }] });
  assert.equal(created.status, 200);
  const subject = created.body.associations[0].subject;
  const reference = await request('POST', '/subjects/other/versions', { schemaType: 'AVRO',
    schema: '"Order"', references: [{ name: 'Order', subject, version: 1 }] });
  assert.equal(reference.status, 422);
  assert.equal(reference.body.error_code, 42205);
});

test('readiness follows store recovery while liveness stays available', async t => {
  const store = new InMemoryRegistryStore();
  let ready = false;
  store.isReady = () => ready;
  const request = await registry(t, store);
  assert.deepEqual(await request('GET', '/livez'), { status: 200, body: { live: true } });
  assert.deepEqual(await request('GET', '/readyz'), { status: 503, body: { ready: false } });
  ready = true;
  assert.deepEqual(await request('GET', '/readyz'), { status: 200, body: { ready: true } });
});
