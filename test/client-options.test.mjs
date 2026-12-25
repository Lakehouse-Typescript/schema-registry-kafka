import assert from 'node:assert/strict';
import test from 'node:test';
import { SchemaRegistryClient } from '../dist/schema-registry/client.js';

test('client scopes global and context configuration and mode requests', async () => {
  const calls = [];
  const client = new SchemaRegistryClient({
    baseUrl: 'http://registry.invalid/',
    fetch: async (url, options) => {
      calls.push({ path: url.pathname, query: url.search, method: options.method, body: options.body });
      if (url.pathname.startsWith('/mode')) return Response.json({ mode: 'READONLY' });
      if (url.pathname.startsWith('/compatibility')) return Response.json({ is_compatible: true });
      if (url.pathname.startsWith('/contexts')) return new Response(null, { status: 204 });
      return Response.json({});
    },
  });
  await client.getConfig();
  await client.getConfig('.', true);
  await client.getConfig('orders');
  await client.putConfig({ compatibilityLevel: 'FULL' }, '.');
  await client.deleteConfig('.');
  await client.getMode();
  await client.getMode('.', true);
  await client.putMode('READONLY');
  await client.putMode('READONLY', '.', true);
  await client.deleteMode();
  await client.deleteMode('.', true);
  await client.deleteContext('.');
  assert.deepEqual(await client.checkCompatibility('orders', { schema: '"string"' }),
    { isCompatible: true, messages: [] });
  assert.deepEqual(calls.map(({ path, query, method }) => [method, path, query]), [
    ['GET', '/config', ''], ['GET', '/config', '?defaultToGlobal=true'],
    ['GET', '/config/orders', '?defaultToGlobal=false'], ['PUT', '/config', ''], ['DELETE', '/config', ''],
    ['GET', '/mode', ''], ['GET', '/mode/%3A.%3A', '?defaultToGlobal=true'],
    ['PUT', '/mode', '?force=false'], ['PUT', '/mode/%3A.%3A', '?force=true'],
    ['DELETE', '/mode', '?recursive=false'], ['DELETE', '/mode/%3A.%3A', '?recursive=true'],
    ['DELETE', '/contexts/%3A.%3A', ''], ['POST', '/compatibility/subjects/orders/versions', ''],
  ]);
  assert.deepEqual(JSON.parse(calls[8].body), { mode: 'READONLY' });
});

test('client handles empty and malformed error responses', async () => {
  let response;
  const client = new SchemaRegistryClient({
    baseUrl: 'http://registry.invalid',
    fetch: async () => response,
  });
  for (const body of [null, 'unavailable', JSON.stringify({ error_code: 'bad', message: 5 })]) {
    response = new Response(body, { status: 503 });
    await assert.rejects(client.listSubjects(), (error) =>
      error.status === 503 && error.errorCode === 503 && /HTTP 503/u.test(error.message));
  }
  response = new Response('plain text');
  assert.equal(await client.listSubjects(), 'plain text');
});

test('validates pagination before dispatch and keeps negative limits for unbounded lists', async () => {
  const calls = [];
  const client = new SchemaRegistryClient({
    baseUrl: 'http://registry.invalid/',
    fetch: async (url) => { calls.push(url.search); return Response.json([]); },
  });
  for (const value of [Infinity, NaN, 1.5, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(client.listContexts({ limit: value }), RangeError);
    await assert.rejects(client.listContexts({ offset: value }), RangeError);
  }
  await assert.rejects(client.listContexts({ offset: -1 }), RangeError);
  await client.listContexts({ offset: 0, limit: -1 });
  assert.deepEqual(calls, ['?offset=0&limit=-1']);
});
