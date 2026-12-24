import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { KafkaClient } from 'kafka-platform/client';
import { KafkaRegistryStore, SchemaRegistryService } from '../../dist/server.js';

const brokers = process.env.KAFKA_BROKERS?.split(',').filter(Boolean);

test('registry instances share committed schemas and recover from Kafka', {
  skip: !brokers?.length && 'Set KAFKA_BROKERS to an isolated Kafka cluster',
  timeout: 180_000,
}, async (t) => {
  const topic = 'schema_registry_test_' + randomUUID().replaceAll('-', '');
  const stores = [];
  const admin = new KafkaClient({ brokers, clientId: 'registry-integration-cleanup' });
  t.after(async () => {
    await Promise.all(stores.map((store) => store.close().catch(() => undefined)));
    try {
      await admin.connect();
      await admin.admin.topics.deleteTopics({ topics: [topic] });
    } finally {
      admin.disconnect();
    }
  });
  const open = async () => {
    const store = await KafkaRegistryStore.connect({ brokers, topic, replicationFactor: 1, startupTimeoutMs: 60_000 });
    stores.push(store);
    return new SchemaRegistryService({ store });
  };
  const first = await open();
  const second = await open();
  const schema = (name) => ({
    schemaType: 'AVRO',
    schema: JSON.stringify({ type: 'record', name, fields: [{ name: 'id', type: 'string' }] }),
  });
  const [order, customer] = await Promise.all([
    first.register('orders-value', schema('Order')),
    second.register('customers-value', schema('Customer')),
  ]);
  assert.notEqual(order.id, customer.id);
  assert.equal((await first.getVersion('customers-value', 'latest')).id, customer.id);
  await Promise.all([first.close(), second.close()]);
  const recovered = await open();
  assert.equal((await recovered.getVersion('orders-value', 'latest')).id, order.id);
  assert.equal((await recovered.getVersion('customers-value', 'latest')).id, customer.id);
});
