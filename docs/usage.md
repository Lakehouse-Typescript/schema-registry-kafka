# Kafka Schema Registry — Serialization and integration guide

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md)

[Cache schemas and decode records](#cache-schemas-and-decode-records) · [Pin a reader or writer version](#pin-a-reader-or-writer-version) · [Store schemas in Kafka](#store-schemas-in-kafka) · [API and integrations](#api-and-integrations) · [Validate application values](#validate-application-values) · [Handle errors](#handle-errors) · [Resource cleanup](#resource-cleanup) · [Development](#development)

## Cache schemas and decode records

The examples extend the [Avro round trip](../README.md#serialize-records).

Reuse one `SchemaRegistrySerde` across messages. It shares concurrent
registrations for the same subject and schema and caches lookups by
registry context and schema ID. Use `new SchemaRegistrySerde(client, { cacheSize: 256 })`
to keep up to 256 entries in each cache.

The decoder selects the schema ID carried by each record, including older versions.
For a named context, append this call using a subject registered in that
context and the bytes encoded for it.

```ts
const decodedInContext = await serde.decode(bytes, { subject: ':sales:orders-value' });
```

Kafka tombstones pass through as `null`. Set `schemaType` to `JSON` or
`PROTOBUF` for the other formats. For Protobuf, use the optional `messageName`
to select a specific message, including a nested one.

The `schema-registry-kafka/serde` entry point also exports standalone datum and
frame helpers. The payload prefix follows the
[Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/overview.html).

When you already have serialized Protobuf bytes, pass the schema ID, payload,
and message index path to `encodeConfluentFrame`. Supply one integer per level
of nesting, starting with the top-level message. The path `[0]` selects the
first top-level message. Pass `true` to `decodeConfluentFrame` to read the path
and recover the payload.

```ts
import { decodeConfluentFrame, encodeConfluentFrame } from 'schema-registry-kafka/serde';

const payload = Uint8Array.of(8, 42);
const frame = encodeConfluentFrame(7, payload, [0]);
const record = decodeConfluentFrame(frame, true);
console.log(record.schemaId, record.indexes, [...record.payload]); // 7 [0] [8, 42]
```

## Pin a reader or writer version

Use two registered versions of `orders-value`. Version 1 has a string `id`.
Version 2 adds a string `currency` with a default of `EUR`. Read the original
event through version 2 and publish the upgraded value.

```ts
const subject = 'orders-value';
const reader = { subject, version: 2 };
const old = await serde.encodeVersion(subject, 1, { id: 'order-1' });
const order = await serde.decode(old, { reader });
if (order) {
  console.log(order.schemaId, order.reader, order.value);
  const upgraded = await serde.encodeVersion(subject, reader.version, order.value);
}
```

`schemaId` identifies the writer. `reader` contains the selected subject,
version and schema ID. Versions are positive integers. The serializer shares
concurrent lookups for a given subject and version, and retries failed lookups
on the next call. `encodeVersion` uses read access to the registered schema.
The default writer lookup context comes from the reader subject. Supply
`subject` alongside `reader` to choose a different writer context.

- Avro resolves fields by name and reader aliases, applies defaults and
  preserves exact long values as `bigint`. Keep decimal precision, scale and
  declared time units consistent across versions. See
  [Avro schema resolution](https://avro.apache.org/docs/1.12.0/specification/#schema-resolution).
- Protobuf resolves the writer's index path to a fully qualified message
  name and matches reader fields by number. Use compatible field types,
  cardinality and map keys. To forward unknown fields, edit the decoded
  object directly and pass its `messageName` in the writer options.
- JSON validates the document against both schemas. An application
  `validate` callback receives the resolved value after both checks.

A Kafka tombstone passes through as `null` and skips registry lookups.

## Store schemas in Kafka

Follow the [single-broker setup](../README.md#store-schemas-in-kafka). The listener defaults to loopback. New topics use the smaller of the requested
replication factor (three by default) and the live broker count. See the
[server guide](server.md) for TLS, authentication, and configuration.

## API and integrations

- `schema-registry-kafka/client` provides the typed REST client and compatibility checks.
- `schema-registry-kafka/server` provides the HTTP server, service, and storage adapters.
- `schema-registry-kafka/serde` provides record encoding and decoding.
- [Debezium converters](debezium.md) and [Tableflow](tableflow.md) show integration settings.
- [Lakehouse Kafka](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/docs/schema-registry.md) shows decoding in a row mapper.

## Validate application values

For Avro, use a JavaScript integer in the signed 32-bit range for `int`
and a `bigint` for the full signed 64-bit range of `long`. Omit a field
to use its schema default. In a union, pass `Uint8Array` for binary data
and a `Map` with string keys for a map. For plain records, the encoder
chooses the first branch that accepts every supplied field. You can also
select a branch explicitly, for example `{ Order: { id: 1, total: 300 } }`.

Avro record fields such as `__proto__` and `constructor` round-trip as
own properties, including in reader aliases and nested defaults.
Avro text and map keys preserve a leading byte order mark, embedded
zeroes and literal replacement characters. Use `Uint8Array` with `bytes`
for opaque binary data. The reader checks UTF-8 when promoting bytes to
text and verifies the declared lengths of sized array and map blocks.
Writer fields omitted by a pinned reader retain their text, integer,
boolean, enum and collection checks during projection.
A pinned `float` reader rounds integers directly to 24 significant bits,
including signed values near the 64-bit limits.

JSON Schema validation runs on the serialized JSON document. Dates become
ISO strings, and custom `toJSON()` methods run once during encoding. The
decoder checks the same schema and references before calling your parser.

Use finite JSON numbers and keep integer values between
`-9007199254740991` and `9007199254740991` inclusive. For larger IDs, use
a string field in the schema and send the digits as text, such as
`{"id":"9223372036854775807"}`. Both encoding and decoding raise a
`RangeError` for integers outside the safe range, nonfinite numbers, or
JSON fractions that round to an integer, including underflow to zero.
Exact integer spellings such as `1.0` and `10e-1` both decode as `1`.

Pass `{ validate: (value) => orderSchema.parse(value) }` to `serde.decode(bytes, options)` to infer the type of `message.value` from your parser. The result keeps the schema ID, schema type and Protobuf message name. A Kafka tombstone returns `null` before validation. Parser errors reject the call.

## Handle errors

Import `SchemaRegistryError` and `isSchemaRegistryError` from
`schema-registry-kafka` or `schema-registry-kafka/errors`. Use
`isSchemaRegistryError(error, 40401)` to narrow a caught value and its
`errorCode` in TypeScript. The guard checks the error class and the exact
errorCode.

## Resource cleanup

Use `await using` with `SchemaRegistryHttpServer` and `SchemaRegistryService` to call
`close()` on scope exit.

Declare the service before the HTTP server so the listener closes before the registry
store.

## Development

```sh
npm ci
npm test
npm run coverage
npm run test:package
npm run test:confluent-java
npm run test:confluent-python
```

The coverage command reports source-mapped line, function, and branch coverage
and writes an LCOV report to `coverage/`.

Run the Kafka storage integration check against an isolated broker.

```sh
KAFKA_BROKERS=localhost:9092 node --test test/compat/kafka-storage.integration.mjs
```

The Java check requires a JDK and Maven. The Python check requires
`confluent-kafka[avro,json,protobuf]`.
See the [release guide](releasing.md) for publishing.

### Reconcile an uncertain write

A broker or transport error can arrive after a transaction commits. The Kafka
fixtures check the stable offset, recover after a broker interruption and
reconcile the committed transaction.

```sh
npm run build
node --test test/kafka-recovery-regressions.test.mjs
```
