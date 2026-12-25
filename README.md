# Schema Registry Kafka

Run a Kafka-backed schema registry and exchange Confluent-framed Avro, JSON Schema,
and Protobuf records from TypeScript. The package includes an HTTP client, a server,
and shared serialization helpers.

## Start

Use Node.js 22.15 or later and a Kafka broker.

```sh
npx schema-registry-kafka --bootstrap-servers localhost:9092 \
  --replication-factor 1
```

For local development, start with an in-memory store.

```sh
npx schema-registry-kafka --storage memory
```

See the [server guide](docs/server.md) for Kafka storage, TLS, authentication,
configuration, and existing deployments.

## Serialize records

```sh
npm install schema-registry-kafka
```

```ts
import { SchemaRegistryClient } from 'schema-registry-kafka/client';
import { SchemaRegistrySerde } from 'schema-registry-kafka/serde';

const client = new SchemaRegistryClient({ baseUrl: 'http://localhost:8081' });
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

The decoder selects the schema ID carried by each record, including older versions.
For a named context, pass the subject when decoding:

```ts
const decodedInContext = await serde.decode(bytes, { subject: ':sales:orders-value' });
```

Kafka tombstones pass through as `null`. Set `schemaType` to `JSON` or
`PROTOBUF` for the other formats. For Protobuf, use the optional `messageName`
to select a nested or non-first message.

The listener defaults to loopback. New topics use the smaller of the requested
replication factor (three by default) and the live broker count.

The `schema-registry-kafka/serde` entry point also exports standalone datum and
frame helpers. The payload prefix follows the
[Confluent wire format](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/overview.html).

## API and integrations

- `schema-registry-kafka/client` provides the typed REST client and compatibility checks.
- `schema-registry-kafka/server` provides the HTTP server, service, and storage adapters.
- `schema-registry-kafka/serde` provides record encoding and decoding.
- [Debezium converters](docs/debezium.md) and [Tableflow](docs/tableflow.md) show integration settings.
- [Lakehouse Kafka](https://github.com/Lakehouse-Typescript/lakehouse-kafka/blob/main/docs/schema-registry.md) shows decoding in a row mapper.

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

## License

[Apache-2.0](LICENSE)
