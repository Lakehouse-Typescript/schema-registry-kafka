import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import test from 'node:test';
import { BasicSchemaRegistryAuthenticator, InMemoryRegistryStore, SchemaRegistryHttpServer,
  SchemaRegistryService } from '../dist/schema-registry/index.js';
import { parseCliOptions } from '../dist/cli-options.js';
import { mergeMetadata, normalizeMetadata } from '../dist/schema-registry/schema/metadata.js';
import { schemaGuid } from '../dist/schema-registry/schema/identity.js';
import { normalizeRuleSet } from '../dist/schema-registry/schema/rules.js';
import { configNotFound, incompatibleSchema, modeNotFound } from '../dist/schema-registry/domain/errors.js';
import { exactConfigInScope } from '../dist/schema-registry/service/registry-service-utils.js';

const execute = promisify(execFile);
const command = new URL('../dist/schema-registry/bin/schema-registry.js', import.meta.url).pathname;
const cleanEnv = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('SCHEMA_REGISTRY_')));

test('Basic authentication validates credentials and challenges', () => {
  for (const options of [
    { username: '', password: 'p' }, { username: 'u', password: '' },
    { username: 'u:v', password: 'p' }, { username: 'u', password: 'p', realm: 'bad\nrealm' },
  ]) assert.throws(() => new BasicSchemaRegistryAuthenticator(options));
  const auth = new BasicSchemaRegistryAuthenticator({ username: 'über', password: 'secret', realm: 'a"b\\c' });
  assert.equal(auth.challenge, 'Basic realm="a\\"b\\\\c", charset="UTF-8"');
  const request = (authorization) => ({ headers: { authorization } });
  const encode = (value) => Buffer.from(value).toString('base64');
  assert.equal(auth.authenticate(request(undefined)), false);
  assert.equal(auth.authenticate(request('Bearer token')), false);
  assert.equal(auth.authenticate(request('Basic YQ')), false);
  assert.equal(auth.authenticate(request('Basic ' + encode('other:secret'))), false);
  assert.equal(auth.authenticate(request('Basic ' + encode('über:secret'))), true);
});

test('metadata and rule identity are independent of key ordering', () => {
  const first = { tags: { z: ['b', 'a', 'a'], a: ['x'] }, properties: { z: '2', a: '1' }, sensitive: ['z', 'a', 'a'] };
  const second = { tags: { a: ['x'], z: ['a', 'b'] }, properties: { a: '1', z: '2' }, sensitive: ['a', 'z'] };
  const rule = { name: 'check', type: 'CEL', doc: 'doc', tags: ['b', 'a'], params: { z: '2', a: '1' },
    expr: 'true', onSuccess: 'NONE', onFailure: 'ERROR', disabled: true };
  const rules = { migrationRules: [{ ...rule, mode: 'UPGRADE' }], domainRules: [rule], encodingRules: [rule], enableAt: 'ALL' };
  assert.deepEqual(normalizeMetadata(first), normalizeMetadata(second));
  assert.deepEqual(mergeMetadata(first, undefined), normalizeMetadata(first));
  assert.deepEqual(mergeMetadata(undefined, first), normalizeMetadata(first));
  assert.equal(mergeMetadata(undefined, undefined), undefined);
  assert.deepEqual(mergeMetadata({ properties: { a: '1' } }, { sensitive: ['secret'] }),
    { properties: { a: '1' }, sensitive: ['secret'] });
  assert.equal(schemaGuid('schema', [], first, rules), schemaGuid('schema', [], second, rules));
  assert.notEqual(schemaGuid('schema', [], first, rules), schemaGuid('schema', [], second));
  assert.deepEqual(Object.keys(normalizeRuleSet(rules).domainRules[0].params), ['a', 'z']);
  assert.match(incompatibleSchema([]).message, /incompatible/u);
  assert.match(configNotFound().message, /Configuration not found/u);
  assert.match(modeNotFound().message, /Mode not found/u);
  assert.deepEqual(exactConfigInScope({ subjectConfigs: {}, globalConfig: {} }, ':.__GLOBAL:'),
    { compatibilityLevel: 'BACKWARD' });
});

test('CLI options validate environment ports and listener schemes', () => {
  assert.equal(parseCliOptions(['--listeners', 'https://localhost'], {}).port, 443);
  assert.equal(parseCliOptions(['--listeners', 'http://localhost'], {}).port, 80);
  assert.equal(parseCliOptions([], { SCHEMA_REGISTRY_PORT: '0' }).port, 0);
  for (const port of ['-1', '65536', '1.5', 'invalid']) {
    assert.throws(() => parseCliOptions([], { SCHEMA_REGISTRY_PORT: port }), /port/u);
  }
  for (const listener of ['http://user:pass@localhost', 'http://localhost/?x=1', 'http://localhost/#x']) {
    assert.throws(() => parseCliOptions(['--listeners', listener], {}), /origin/u);
  }
});

test('CLI reports incomplete and conflicting security settings', async () => {
  const cases = [
    [['--listeners', 'https://localhost'], {}, /HTTPS listeners require/u],
    [['--listeners', 'http://localhost'], {
      SCHEMA_REGISTRY_HTTPS_CERT: new URL('./fixtures/controller-ca.crt', import.meta.url).pathname,
      SCHEMA_REGISTRY_HTTPS_KEY: new URL('./fixtures/controller-client.key', import.meta.url).pathname,
    }, /HTTP listeners cannot use HTTPS/u],
    [[], { SCHEMA_REGISTRY_HTTPS_CERT: 'cert' }, /HTTPS_CERT and SCHEMA_REGISTRY_HTTPS_KEY/u],
    [[], { SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH: 'invalid' }, /none, requested, or required/u],
    [[], { SCHEMA_REGISTRY_HTTPS_CLIENT_AUTH: 'required', SCHEMA_REGISTRY_HTTPS_CERT: 'cert',
      SCHEMA_REGISTRY_HTTPS_KEY: 'key' }, /HTTPS_CA/u],
    [[], { SCHEMA_REGISTRY_AUTH_USERNAME: 'u' }, /USERNAME and SCHEMA_REGISTRY_AUTH_PASSWORD/u],
    [[], { SCHEMA_REGISTRY_AUTH_USERNAME: 'u', SCHEMA_REGISTRY_AUTHENTICATOR_MODULE: 'module' }, /either/u],
    [[], { SCHEMA_REGISTRY_KAFKA_SASL_USERNAME: 'u' }, /mechanism, username, and password/u],
    [[], { SCHEMA_REGISTRY_KAFKA_SASL_USERNAME: 'u', SCHEMA_REGISTRY_KAFKA_SASL_PASSWORD: 'p',
      SCHEMA_REGISTRY_KAFKA_SASL_MECHANISM: 'unsupported' }, /Unsupported.*SASL mechanism/u],
    [[], { SCHEMA_REGISTRY_KAFKA_READ_CONSISTENCY: 'invalid' }, /READ_CONSISTENCY/u],
  ];
  for (const [args, env, message] of cases) {
    await assert.rejects(execute(process.execPath, [command, '--storage', 'memory', ...args],
      { env: { ...cleanEnv, ...env }, timeout: 10_000 }), (error) => {
      assert.match(error.stderr, message);
      return true;
    });
  }
});

test('HTTP server releases listeners after a failed bind and reports backend failures', async (t) => {
  const service = new SchemaRegistryService({ store: new InMemoryRegistryStore() });
  const first = new SchemaRegistryHttpServer({ service });
  const second = new SchemaRegistryHttpServer({ service });
  await first.listen(0, '127.0.0.1');
  t.after(async () => { await first.close(); await service.close(); });
  const { port } = first.server.address();
  await assert.rejects(second.listen(port, '127.0.0.1'), { code: 'EADDRINUSE' });
  await assert.rejects(second.close(), { code: 'ERR_SERVER_NOT_RUNNING' });
  await second.listen(0, '127.0.0.1');
  await second.close();
  const failing = new SchemaRegistryHttpServer({ service, authenticator: {
    authenticate: () => { throw new Error('backend unavailable'); },
  } });
  await failing.listen(0, '127.0.0.1');
  t.after(() => failing.close());
  const response = await fetch(`http://127.0.0.1:${failing.server.address().port}/subjects`);
  assert.equal(response.status, 500);
  assert.equal((await response.json()).error_code, 50001);
});
