# Kafka Schema Registry — Avro, JSON Schema, and Protobuf

Run a Kafka-backed schema registry and serialize Avro, JSON Schema, and Protobuf records in TypeScript. Register schemas through the HTTP client and exchange Confluent-framed records with the shared serialization helpers.

Node.js 22.15.0+ · [`schema-registry-kafka` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#start) · [Serialize records](#serialize-records) · [Features](https://github.com/Lakehouse-Typescript/schema-registry-kafka/blob/main/FEATURES.md) · [Guides](#api-and-integrations) · [Development](#development) · [License](#license)

## Start

Register an Avro schema, encode one order, then decode it using the schema
ID carried by the record. The quick start uses an in-memory registry. See
[Store schemas in Kafka](#store-schemas-in-kafka) to keep schemas across restarts.

With Node.js 22.15 or later, run these commands in a new directory and leave
the registry running in this terminal.

```sh
npm install schema-registry-kafka
npx schema-registry-kafka --storage memory
```

In a second terminal, run `curl --fail http://127.0.0.1:8081/subjects`.
A fresh in-memory registry returns `[]`. Run the same command after the
example to see `orders-value` in the list.

## Serialize records

In that second terminal, save this as `order.mts` in the same directory.
Run `node --experimental-strip-types order.mts`. A fresh registry prints
`1 { id: 'order-1' }`. Press Ctrl+C in the first terminal to stop the
registry and discard the in-memory schemas.

```ts
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

const client = new SchemaRegistryClient({ baseUrl: 'http://127.0.0.1:8081' });
const serde = new SchemaRegistrySerde(client);
const schema = JSON.stringify({
  type: 'record',
  name: 'Order',
  fields: [{ name: 'id', type: 'string' }],
});

const bytes = await serde.encode('orders-value', { schema }, { id: 'order-1' });
// Send bytes as the Kafka value.
const decoded = await serde.decode(bytes);
console.log(decoded?.schemaId, decoded?.value);
```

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

## Store schemas in Kafka

For persistent storage, start a Kafka broker on `localhost:9092` and run
the registry with a replication factor of one for a single broker.

```sh
npx schema-registry-kafka --bootstrap-servers localhost:9092 --replication-factor 1
```

The listener defaults to loopback. New topics use the smaller of the requested
replication factor (three by default) and the live broker count. See the
[server guide](docs/server.md) for TLS, authentication, and configuration.

## API and integrations

- `schema-registry-kafka/client` provides the typed REST client and compatibility checks.
- `schema-registry-kafka/server` provides the HTTP server, service, and storage adapters.
- `schema-registry-kafka/serde` provides record encoding and decoding.
- [Debezium converters](docs/debezium.md) and [Tableflow](docs/tableflow.md) show integration settings.
- [Lakehouse Kafka](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/docs/schema-registry.md) shows decoding in a row mapper.

## Validate application values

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
See the [release guide](docs/releasing.md) for publishing.

### Reconcile an uncertain write

A broker or transport error can arrive after a transaction commits. The Kafka
fixtures check the stable offset, recover after a broker interruption and
reconcile the committed transaction.

```sh
npm run build
node --test test/kafka-recovery-regressions.test.mjs
```

## License

[Apache-2.0](LICENSE)

[lh-pkg]: https://www.npmjs.com/package/schema-registry-kafka
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
