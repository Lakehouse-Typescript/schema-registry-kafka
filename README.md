# Kafka Schema Registry — Avro, JSON Schema and Protobuf in TypeScript

Register schemas over HTTP and exchange Confluent-framed Kafka records. Use the TypeScript client and serializer with a registry in memory or store schema versions in Kafka.

Node.js 22.15+ · [`schema-registry-kafka` on npm](https://www.npmjs.com/package/schema-registry-kafka) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/schema-registry-kafka/blob/main/FEATURES.md) · [Serialization and integration guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="start"></a>

## Quick start

Start an in-memory registry in a new directory.

```sh
npm install schema-registry-kafka
npx schema-registry-kafka --storage memory
```

In a second terminal, run `curl --fail http://127.0.0.1:8081/subjects`. A fresh registry returns `[]`.

## Serialize records

Save this as `order.mts` in the same directory and run `node --experimental-strip-types order.mts`. The serializer registers an Avro schema, encodes an order and reads it back using the schema ID in the record.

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

Expect `1 { id: 'order-1' }`. Run the subjects query again to see `orders-value`. Use Ctrl+C in the first terminal to stop the registry.

## Store schemas in Kafka

With a Kafka broker on `localhost:9092`, start the registry with a replication factor of one.

```sh
npx schema-registry-kafka --bootstrap-servers localhost:9092 --replication-factor 1
```

[Server configuration](docs/server.md) · [Debezium](docs/debezium.md) · [Tableflow](docs/tableflow.md)
