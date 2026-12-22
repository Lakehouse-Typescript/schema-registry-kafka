import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import test from 'node:test';
import { cliHelp, parseCliOptions } from '../dist/cli-options.js';

test('CLI options override environment and validate listeners and storage', () => {
  assert.deepEqual(parseCliOptions([
    '--listeners', 'http://[::1]:8082', '--bootstrap-servers', 'a:9092,b:9092',
    '--storage', 'kafka', '--topic', 'custom', '--replication-factor', '3',
  ], { SCHEMA_REGISTRY_STORAGE: 'memory', SCHEMA_REGISTRY_PORT: '9999' }), {
    help: false, scheme: 'http', host: '::1', port: 8082, storage: 'kafka',
    brokers: 'a:9092,b:9092', topic: 'custom', replicationFactor: 3,
  });
  for (const args of [
    ['--listeners', 'ftp://localhost'], ['--listeners', 'http://localhost/path'],
    ['--storage', 'other'], ['--replication-factor', '0'], ['--bootstrap-servers', 'a,,b'],
    ['--topic', ' '], ['--unknown'],
  ]) assert.throws(() => parseCliOptions(args, {}));
});

test('CLI help works without Kafka', async () => {
  const { stdout } = await promisify(execFile)(process.execPath, [
    new URL('../dist/schema-registry/bin/schema-registry.js', import.meta.url).pathname, '--help',
  ]);
  assert.equal(stdout, cliHelp);
});
