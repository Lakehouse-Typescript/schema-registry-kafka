import assert from 'node:assert/strict';
import { compileAvroDatum, decodeAvroDecimal, encodeAvroDecimal } from 'avro-type';
import { AvroConverter, Schema, Struct } from 'debezium/connect';
import { InMemoryRegistryStore, SchemaRegistryHttpServer, SchemaRegistryService } from 'schema-registry-kafka';
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { decodeConfluentFrame, SchemaRegistrySerde } from 'schema-registry-kafka/serde';

const topic = 'shop.orders';
const subject = topic + '-value';
const id = 9007199254740995n;
const money = { precision: 8, scale: 2 };

function orderSchema(withNote) {
  const row = Schema.struct([
    { name: 'id', schema: Schema.INT64_SCHEMA },
    { name: 'amount', schema: Schema.primitive('bytes', {
      name: 'org.apache.kafka.connect.data.Decimal', version: 1,
      parameters: { 'connect.decimal.precision': String(money.precision), scale: String(money.scale) },
    }) },
    { name: 'placed', schema: Schema.primitive('int64', { name: 'io.debezium.time.MicroTimestamp' }) },
    ...(withNote ? [{ name: 'note', schema: Schema.STRING_SCHEMA.withOptional() }] : []),
  ], { name: 'shop.orders.Value', optional: true });
  const envelope = Schema.struct([
    { name: 'before', schema: row }, { name: 'after', schema: row }, { name: 'op', schema: Schema.STRING_SCHEMA },
  ], { name: 'shop.orders.Envelope' });
  function order(amount, note) {
    const result = new Struct(row).put('id', id).put('amount', encodeAvroDecimal(amount, money)).put('placed', -123456n);
    return withNote ? result.put('note', note) : result;
  }
  function event(op, before, after) {
    return new Struct(envelope).put('op', op).put('before', before).put('after', after);
  }
  return { order, event };
}

const service = new SchemaRegistryService({ store: new InMemoryRegistryStore() });
const server = new SchemaRegistryHttpServer({ service });
const converter = new AvroConverter();
try {
  await server.listen(0, '127.0.0.1');
  const baseUrl = 'http://127.0.0.1:' + server.server.address().port;
  const client = new SchemaRegistryClient({ baseUrl });
  const serde = new SchemaRegistrySerde(client);
  converter.configure({ 'schema.registry.url': baseUrl }, false);
  const first = orderSchema(false);
  const next = orderSchema(true);
  const paid = next.order('13.25', 'paid');
  const messages = [];
  for (const event of [
    first.event('c', null, first.order('12.50')),
    next.event('u', next.order('12.50', null), paid),
    next.event('d', paid, null),
    null,
  ]) {
    messages.push(await converter.fromConnectDataAsync(topic, event?.schema ?? null, event));
  }

  const reader = { subject, version: 2 };
  const [insert, update, deletion, tombstone] = await Promise.all(messages.map(frame => serde.decode(frame, { reader })));
  assert.equal(insert.value.after.note, null);
  assert.equal(update.value.after.id, id);
  assert.equal(update.value.after.note, 'paid');
  assert.equal(deletion.value.after, null);
  assert.equal(tombstone, null);

  // A consumer with both schemas can resolve the same record locally.
  const getSchema = async version => JSON.parse((await client.getVersion(subject, version)).schema);
  const [writerSchema, readerSchema] = await Promise.all([getSchema(1), getSchema(2)]);
  const codec = compileAvroDatum(writerSchema, { readerSchema, strictLogicalTypes: true, plainRecords: true });
  const { payload } = decodeConfluentFrame(messages[0]);
  const row = codec.decode(payload).after;
  assert.equal(row.note, null);
  assert.equal(row.placed, -123456n);
  const { fields } = writerSchema.fields.find(field => field.name === 'before').type[1];
  const decimal = fields.find(field => field.name === 'amount').type;
  const stamp = fields.find(field => field.name === 'placed').type;
  assert.equal(decimal.precision, money.precision);
  assert.equal(stamp.logicalType, 'local-timestamp-micros');
  assert.equal(decodeAvroDecimal(row.amount, decimal), '12.50');
  assert.equal(decodeAvroDecimal(deletion.value.before.amount, decimal), '13.25');
  console.log('Order', row.id, 'went from 12.50 to 13.25, then was deleted.');
} finally {
  converter.close();
  await server.close();
  await service.close();
}
