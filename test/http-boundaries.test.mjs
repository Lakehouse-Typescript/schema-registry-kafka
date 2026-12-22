import assert from 'node:assert/strict';
import test from 'node:test';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../dist/schema-registry/index.js';

test('HTTP reports request limits, compatibility details and backend errors', async (t) => {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore(), modeMutability: true });
  const server = new SchemaRegistryHttpServer({ service, maxRequestBytes: 1024 });
  await server.listen(0, '127.0.0.1');
  t.after(async () => {await server.close(); await service.close();});
  const base = `http://127.0.0.1:${server.server.address().port}`;
  const request = async (path, body) => {
    const response = await fetch(base + path, { method: 'POST',
      headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    return { status: response.status, body: await response.json() };
  };
  const oversized = await request('/subjects/orders/versions', { schema: 'x'.repeat(2048) });
  assert.equal(oversized.status, 413);
  assert.equal(oversized.body.error_code, 413);
  await service.register('orders', { schemaType: 'AVRO', schema: '"string"' });
  const incompatible = { schemaType: 'AVRO', schema: '"int"' };
  for (const suffix of ['', '/latest']) {
    const result = await request(`/compatibility/subjects/orders/versions${suffix}?verbose=true`, incompatible);
    assert.equal(result.status, 200);
    assert.equal(result.body.is_compatible, false);
    assert.ok(result.body.messages.length > 0);
    const quiet = await request(`/compatibility/subjects/orders/versions${suffix}`, incompatible);
    assert.deepEqual(quiet.body, { is_compatible: false });
  }
  service.createAssociation = async () => {throw new Error('backend unavailable');};
  const batch = await request('/associations:batchMutate', { requests: [{
    resourceName: 'orders', resourceNamespace: 'cluster', resourceId: 'id',
    associations: [{ opType: 'CREATE', associationType: 'value', subject: 'orders', lifecycle: 'WEAK' }],
  }] });
  assert.equal(batch.status, 207);
  assert.equal(batch.body.results[0].error.error_code, 50001);
});
