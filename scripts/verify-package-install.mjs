import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const run = promisify(execFile);
const npm = process.env.npm_execpath;
assert.ok(npm, 'Run through npm run test:package');
const root = fileURLToPath(new URL('../', import.meta.url));
const temporary = await mkdtemp(join(tmpdir(), 'schema-registry-package-'));
let child;
try {
  const { stdout } = await run(process.execPath, [
    npm, 'pack', '--ignore-scripts', '--json', '--pack-destination', temporary,
  ], { cwd: root, maxBuffer: 16 * 1024 * 1024 });
  const [archive] = JSON.parse(stdout);
  const files = new Set(archive.files.map(({ path }) => path));
  for (const file of [
    'dist/index.js', 'dist/client.js', 'dist/server.js', 'dist/serde.js',
    'dist/schema-registry/bin/schema-registry.js', 'README.md', 'docs/server.md',
  ]) assert.ok(files.has(file), 'Missing packed file ' + file);

  await writeFile(join(temporary, 'package.json'), '{"private":true,"type":"module"}\n');
  await run(process.execPath, [
    npm, 'install', '--no-audit', '--no-fund', '--cache', join(temporary, 'npm-cache'),
    ...(process.env.AVRO_TYPE_TARBALL ? [process.env.AVRO_TYPE_TARBALL] : []),
    join(temporary, archive.filename),
  ], { cwd: temporary, timeout: 180_000, maxBuffer: 8 * 1024 * 1024 });

  const manifest = JSON.parse(await readFile(join(temporary, 'node_modules/schema-registry-kafka/package.json'), 'utf8'));
  assert.equal(manifest.name, 'schema-registry-kafka');
  const bin = process.platform === 'win32'
    ? join(temporary, 'node_modules/schema-registry-kafka/dist/schema-registry/bin/schema-registry.js')
    : join(temporary, 'node_modules/.bin/schema-registry-kafka');
  child = spawn(process.platform === 'win32' ? process.execPath : bin, [
    ...(process.platform === 'win32' ? [bin] : []),
    '--listeners', 'http://127.0.0.1:0', '--storage', 'memory',
  ], { stdio: ['ignore', 'pipe', 'pipe'] });
  let output = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => { output += chunk; });
  child.stderr.setEncoding('utf8').on('data', (chunk) => { output += chunk; });
  let url;
  for (let attempt = 0; attempt < 200; attempt += 1) {
    if (child.exitCode !== null || child.signalCode !== null) throw new Error('Registry exited: ' + output);
    const match = /Schema Registry listening on (http:\/\/127\.0\.0\.1:\d+)/u.exec(output);
    if (match) { url = match[1]; break; }
    await delay(50);
  }
  assert.ok(url, 'Registry did not start: ' + output);
  await run(process.execPath, ['--input-type=module', '--eval', `
    import assert from 'node:assert/strict';
    import * as root from 'schema-registry-kafka';
    import { SchemaRegistryClient } from 'schema-registry-kafka/client';
    import { SchemaRegistryHttpServer } from 'schema-registry-kafka/server';
    import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';
    assert.ok(root.SchemaRegistryService && SchemaRegistryHttpServer);
    const serde = new SchemaRegistrySerde(new SchemaRegistryClient({ baseUrl: process.env.REGISTRY_URL }));
    const schema = JSON.stringify({ type: 'record', name: 'Order', fields: [{ name: 'id', type: 'string' }] });
    const frame = await serde.encode('orders-value', { schema }, { id: 'one' });
    assert.equal((await serde.decode(frame)).value.id, 'one');
  `], { cwd: temporary, env: { ...process.env, REGISTRY_URL: url }, timeout: 30_000 });
  console.log('Fresh npm install, exports, CLI and serialization passed.');
} finally {
  if (child && child.exitCode === null && child.signalCode === null) {
    const closed = once(child, 'close');
    child.kill('SIGTERM');
    await Promise.race([closed, delay(5_000, undefined, { ref: false })]);
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await closed;
    }
  }
  await rm(temporary, { recursive: true, force: true });
}
