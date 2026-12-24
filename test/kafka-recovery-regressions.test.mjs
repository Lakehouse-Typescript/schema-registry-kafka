import assert from 'node:assert/strict';
import test from 'node:test';
import { KafkaBrokerError, KafkaClient, KafkaTransportError } from 'kafka-platform/client';
import { KafkaRegistryStore, SchemaRegistryService } from '../dist/schema-registry/index.js';

test('Kafka refreshes a stalled writer after checking the stable offset', { timeout: 10_000 }, async (t) => {
  const topic = '_schema_registry_kafka_schemas';
  const log = [];
  const consumers = [];
  let hold = false;
  let writerRefreshes = 0;
  let inspections = 0;
  const append = (key, value, status = 'committed') => {
    const offset = BigInt(log.length);
    log.push({ status, record: { key: Buffer.from(key), value: value === null ? null : Buffer.from(value),
      partition: 0, offset, timestamp: 1n } });
    for (const consumer of consumers) {consumer.wake();}
    return offset;
  };
  const schemaKey = (subject) => JSON.stringify({ keytype: 'SCHEMA', subject, version: 1 });
  append(schemaKey('orders'), JSON.stringify({ id: 1, schema: '"string"' }));
  append(schemaKey('interrupted'), JSON.stringify({ id: 2, schema: '"long"' }), 'pending');
  t.mock.method(KafkaClient.prototype, 'consumer', () => {
    let cursor = 0;
    let waiting;
    let closed = false;
    const drain = () => {
      const records = [];
      while (!hold && cursor < log.length && log[cursor].status !== 'pending') {
        const entry = log[cursor++];
        if (entry.status === 'committed') {records.push(entry.record);}
      }
      return records;
    };
    const consumer = {
      async assign() {},
      poll() {
        if (closed) {return Promise.resolve([]);}
        const records = drain();
        return records.length ? Promise.resolve(records) : new Promise((resolve) => {waiting = resolve;});
      },
      wake() {
        if (!waiting) {return;}
        const records = drain();
        if (records.length) {const resolve = waiting; waiting = undefined; resolve(records);}
      },
      async close() {closed = true; waiting?.([]);},
    };
    consumers.push(consumer);
    return consumer;
  });
  t.mock.method(KafkaClient.prototype, 'connect', async () => {});
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {});
  t.mock.method(KafkaClient.prototype, 'createTopics', async () => ({ topics: [{ name: topic, errorCode: 0 }] }));
  t.mock.method(KafkaClient.prototype, 'fetchMetadata', async () => ({
    topics: [{ name: topic, errorCode: 0, partitions: [{ leaderId: 1 }] }],
  }));
  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
  t.mock.method(KafkaClient.prototype, 'send', async ({ messages }) => [{
    partition: 0, baseOffset: append(messages[0].key, messages[0].value),
  }]);
  t.mock.method(KafkaClient.prototype, 'initTransactions', async () => {
    writerRefreshes += 1;
    for (const entry of log) {if (entry.status === 'pending') {entry.status = 'aborted';}}
    for (const consumer of consumers) {consumer.wake();}
  });
  t.mock.method(KafkaClient.prototype, 'listOffsets', async (options) => {
    inspections += 1;
    assert.deepEqual(options, { partitions: [{ topic, partition: 0, timestamp: -1n }], isolationLevel: 'read_committed' });
    const pending = log.findIndex((entry) => entry.status === 'pending');
    if (hold) {hold = false; for (const consumer of consumers) {consumer.wake();}}
    return { topics: [{ name: topic, partitions: [{ partitionIndex: 0, errorCode: 0,
      offset: BigInt(pending < 0 ? log.length : pending) }] }] };
  });
  const store = await KafkaRegistryStore.connect({ brokers: ['localhost:9092'], startupTimeoutMs: 400, logger() {} });
  t.after(() => store.close());
  const service = new SchemaRegistryService({ store });
  assert.equal(writerRefreshes, 1);
  assert.equal((await service.getVersion('orders', 1)).id, 1);
  append(schemaKey('interrupted-again'), JSON.stringify({ id: 3, schema: '"int"' }), 'pending');
  await store.read(() => {});
  assert.equal(writerRefreshes, 2);
  hold = true;
  await store.read(() => {});
  assert.equal(inspections, 3);
  assert.equal(writerRefreshes, 2);
});

test('Kafka replay skips invalid records and reconnects after a broker interruption', { timeout: 10_000 }, async (t) => {
  const log = [];
  const events = [];
  const consumers = [];
  let offline = false;
  let failBarrier = false;
  let retry;
  let restored;
  const retrying = new Promise((resolve) => {retry = resolve;});
  const restoration = new Promise((resolve) => {restored = resolve;});
  const append = (key, value) => {
    const offset = BigInt(log.length);
    log.push({ key: Buffer.from(key), value: value === null ? null : Buffer.from(value),
      partition: 0, offset, timestamp: 1n });
    for (const consumer of consumers) {consumer.wake();}
    return offset;
  };
  const key = (subject) => JSON.stringify({ keytype: 'SCHEMA', subject, version: 1 });
  append('not-json', '{}');
  append(key('broken'), '{');
  append(key('orders'), JSON.stringify({ id: 1, schema: '"string"' }));
  t.mock.method(KafkaClient.prototype, 'consumer', () => {
    let cursor = 0;
    let waiting;
    let closed = false;
    const consumer = {
      async assign() {},
      poll() {
        if (closed) {return Promise.resolve([]);}
        if (cursor < log.length) {const batch = log.slice(cursor); cursor = log.length; return Promise.resolve(batch);}
        return new Promise((resolve, reject) => {waiting = { resolve, reject };});
      },
      wake() {
        if (!waiting || cursor >= log.length) {return;}
        const current = waiting; waiting = undefined;
        const batch = log.slice(cursor); cursor = log.length; current.resolve(batch);
      },
      fail() {const current = waiting; waiting = undefined; current?.reject(new Error('broker unavailable'));},
      async close() {closed = true; const current = waiting; waiting = undefined; current?.resolve([]);},
    };
    consumers.push(consumer);
    return consumer;
  });
  t.mock.method(KafkaClient.prototype, 'connect', async () => {if (offline) {throw new Error('offline');}});
  t.mock.method(KafkaClient.prototype, 'disconnect', () => {});
  t.mock.method(KafkaClient.prototype, 'createTopics', async () => ({
    topics: [{ name: '_schema_registry_kafka_schemas', errorCode: 0 }],
  }));
  t.mock.method(KafkaClient.prototype, 'fetchMetadata', async () => ({
    topics: [{ name: '_schema_registry_kafka_schemas', errorCode: 0, partitions: [{ leaderId: 1 }] }],
  }));
  t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
  t.mock.method(KafkaClient.prototype, 'send', async ({ messages }) => {
    if (failBarrier) {failBarrier = false; throw new Error('barrier unavailable');}
    return [{ partition: 0, baseOffset: append(messages[0].key, messages[0].value) }];
  });
  const logger = (event) => {
    events.push(event);
    if (event.message.includes('recovery retry')) {retry();}
    if (event.message.includes('connection restored')) {restored();}
  };
  const store = await KafkaRegistryStore.connect({ brokers: ['localhost:9092'], logger });
  t.after(() => store.close());
  const service = new SchemaRegistryService({ store });
  assert.equal((await service.getVersion('orders', 1)).id, 1);
  assert.equal(events.filter((event) => event.message.includes('Skipping invalid')).length, 2);
  offline = true;
  consumers[0].fail();
  await retrying;
  await assert.rejects(store.read(() => {}), (error) => error.status === 503);
  append(key('customers'), JSON.stringify({ id: 2, schema: '"long"' }));
  offline = false;
  await restoration;
  assert.equal((await service.getVersion('customers', 1)).id, 2);
  assert.ok(consumers.length >= 2);
  const before = log.length;
  await Promise.all(Array.from({ length: 16 }, () => service.getVersion('orders', 1)));
  assert.equal(log.length - before, 1);
  const restoredAgain = new Promise((resolve) => {restored = resolve;});
  failBarrier = true;
  await assert.rejects(store.read(() => {}), (error) => error.status === 503);
  await restoredAgain;
  assert.equal((await service.getVersion('orders', 1)).id, 1);
  await store.close();
  await assert.rejects(KafkaRegistryStore.connect({ brokers: ['localhost:9092'], logger, replayPolicy: 'strict' }),
    /Invalid Kafka Schema Registry record/u);
});

for (const committed of [false, true]) {
  for (const [name, failure] of [
    ['broker error', () => new KafkaBrokerError(-1, 'Kafka EndTxn failed: UNKNOWN_SERVER_ERROR')],
    ['transport error', () => new KafkaTransportError('Connection closed during EndTxn')],
  ]) {
    test(`Kafka reconciles a ${name} when the transaction ${committed ? 'committed' : 'aborted'}`, { timeout: 10_000 }, async (t) => {
      const visible = [];
      const consumers = [];
      let offset = 0n;
      let staged = [];
      let commits = 0;
      const record = ({ key, value }) => ({ key: Buffer.from(key), value: value === null ? null : Buffer.from(value),
        partition: 0, offset: offset++, timestamp: 1n });
      const publish = (records) => {
        visible.push(...records);
        for (const consumer of consumers) {consumer.wake();}
      };
      t.mock.method(KafkaClient.prototype, 'consumer', () => {
        let cursor = 0;
        let waiting;
        let closed = false;
        const consumer = {
          async assign() {},
          poll() {
            if (closed) {return Promise.resolve([]);}
            if (cursor < visible.length) {const batch = visible.slice(cursor); cursor = visible.length; return Promise.resolve(batch);}
            return new Promise((resolve) => {waiting = resolve;});
          },
          wake() {
            if (!waiting || cursor >= visible.length) {return;}
            const resolve = waiting; waiting = undefined;
            const batch = visible.slice(cursor); cursor = visible.length; resolve(batch);
          },
          async close() {closed = true; waiting?.([]);},
        };
        consumers.push(consumer);
        return consumer;
      });
      t.mock.method(KafkaClient.prototype, 'connect', async () => {});
      t.mock.method(KafkaClient.prototype, 'disconnect', () => {});
      t.mock.method(KafkaClient.prototype, 'createTopics', async () => ({
        topics: [{ name: '_schema_registry_kafka_schemas', errorCode: 0 }],
      }));
      t.mock.method(KafkaClient.prototype, 'fetchMetadata', async () => ({
        topics: [{ name: '_schema_registry_kafka_schemas', errorCode: 0, partitions: [{ leaderId: 1 }] }],
      }));
      t.mock.method(KafkaClient.prototype, 'describeCluster', async () => ({ clusterId: 'cluster' }));
      t.mock.method(KafkaClient.prototype, 'initTransactions', async () => {});
      t.mock.method(KafkaClient.prototype, 'beginTransaction', () => {});
      t.mock.method(KafkaClient.prototype, 'abortTransaction', async () => {staged = [];});
      t.mock.method(KafkaClient.prototype, 'commitTransaction', async () => {
        commits += 1;
        if (commits > 1 || committed) {publish(staged); staged = [];}
        if (commits === 1) {throw failure();}
      });
      t.mock.method(KafkaClient.prototype, 'send', async ({ messages }) => {
        const records = messages.map(record);
        if (JSON.parse(messages[0].key).keytype === 'NOOP') {publish(records);}
        else {staged.push(...records);}
        return [{ partition: 0, baseOffset: records[0].offset }];
      });
      const store = await KafkaRegistryStore.connect({ brokers: ['localhost:9092'], logger() {} });
      t.after(() => store.close());
      const service = new SchemaRegistryService({ store });
      const result = await service.register('orders', { schema: '"string"' });
      assert.equal(result.id, 1);
      assert.equal((await service.getVersion('orders', 1)).id, 1);
      assert.equal(commits, committed ? 1 : 2);
    });
  }
}
