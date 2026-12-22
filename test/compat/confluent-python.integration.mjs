import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import test from 'node:test';
import { SchemaRegistryClient } from '../../dist/client.js';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from '../../dist/server.js';
import { SchemaRegistrySerde } from '../../dist/serde.js';

const fixture = fileURLToPath(new URL('../fixtures/confluent-python/interop.py', import.meta.url));

async function python(args, input) {
  const child = spawn(process.env.PYTHON ?? 'python3', [fixture, ...args], { signal: AbortSignal.timeout(60_000) });
  let stdout = '';
  let stderr = '';
  child.stdout.setEncoding('utf8').on('data', (chunk) => { stdout += chunk; });
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
  child.stdin.end(input);
  const code = await new Promise((resolve, reject) => {
    child.once('error', reject);
    child.once('close', resolve);
  });
  assert.equal(code, 0, stderr);
  return stdout;
}

test('Confluent Python and TypeScript exchange Avro, JSON and nested Protobuf records', {
  timeout: 150_000,
}, async (t) => {
  const store = new InMemoryRegistryStore();
  const service = new SchemaRegistryService({ store });
  const server = new SchemaRegistryHttpServer({ service });
  await server.listen(0, '127.0.0.1');
  t.after(async () => { await server.close(); await store.close(); });
  const address = server.server.address();
  assert.ok(address && typeof address !== 'string');
  const url = 'http://127.0.0.1:' + address.port;
  const frames = JSON.parse(await python([url, 'produce']));
  const client = new SchemaRegistryClient({ baseUrl: url });
  const serde = new SchemaRegistrySerde(client);
  const output = {};
  for (const [format, frame] of Object.entries(frames)) {
    const decoded = await serde.decode(Buffer.from(frame, 'base64'));
    assert.equal(decoded.schemaType, { avro: 'AVRO', bytes: 'AVRO', json: 'JSON', proto: 'PROTOBUF' }[format]);
    if (format === 'bytes') assert.equal(Buffer.from(decoded.value).toString(), 'bytes');
    else assert.equal(decoded.value.id, format);
    if (format === 'proto') assert.equal(decoded.messageName, 'example.Order.Detail');
    const subject = 'python-' + format + '-value';
    const schema = await client.getVersion(subject, 'latest');
    const encoded = await serde.encode(subject, {
      schema: schema.schema,
      schemaType: schema.schemaType ?? 'AVRO',
      ...(schema.references ? { references: schema.references } : {}),
    }, decoded.value, decoded.messageName ? { messageName: decoded.messageName } : {});
    output[format] = Buffer.from(encoded).toString('base64');
  }
  const textSchema = 'syntax = "proto3"; package example; message Other {} message Order { message Detail { string id = 1; } }';
  const textFrame = await serde.encode('python-proto-value', {
    schemaType: 'PROTOBUF', schema: textSchema,
  }, { id: 'proto' }, { messageName: 'example.Order.Detail' });
  output['protoText'] = Buffer.from(textFrame).toString('base64');
  assert.match(await python([url, 'consume'], JSON.stringify(output)), /Python decoded all formats/u);
});
