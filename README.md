# Kafka Schema Registry

Give each Kafka record a schema ID so consumers can look up the schema its producer used. The registry handles Avro, JSON Schema and Protobuf over HTTP. The TypeScript client reads and writes records in the Confluent wire format.

Node.js 22.15+ · [`schema-registry-kafka` on npm](https://www.npmjs.com/package/schema-registry-kafka) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/schema-registry-kafka/blob/main/FEATURES.md) · [Serialization and integration guide](docs/usage.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="start"></a>

## Quick start

Start an in-memory registry and list its subjects over HTTP. Use a fresh directory for this example. You can switch to Kafka storage when you want schema versions to survive restarts.

```sh
npm install schema-registry-kafka
npx schema-registry-kafka --storage memory
```

Leave the registry running. In a second terminal, list the registered subjects.

```sh
curl --fail http://127.0.0.1:8081/subjects
```

A fresh registry returns `[]`.

## Serialize records

Save this as `order.mts` next to your installation and run `node --experimental-strip-types order.mts`. Encoding the order registers its Avro schema under `orders-value`. Decoding it looks up the schema by ID.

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

The program prints `1 { id: 'order-1' }`. The leading `1` is the schema ID assigned by the fresh registry.

Run the subjects query again to see `orders-value`. Press Ctrl+C in the first terminal to stop the registry.

Read events from several producers with [one pinned reader version](docs/usage.md#pin-a-reader-or-writer-version). The result includes both the original writer ID and the reader version.

## Store schemas in Kafka

With a Kafka broker on `localhost:9092`, start the registry with a replication factor of one.

```sh
npx schema-registry-kafka --bootstrap-servers localhost:9092 --replication-factor 1
```

## Command line

Run `npx schema-registry-kafka --help` to see available options. Run `npx schema-registry-kafka --version` to check the installed version.

Use `--storage memory` for a disposable registry and the Kafka storage settings for a shared history. The [schema evolution example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/evolving-orders.md) follows records written with two schema versions through a restart.

[Server configuration](docs/server.md) · [Debezium](docs/debezium.md) · [Tableflow](docs/tableflow.md)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `schema-registry-kafka`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `schema-registry-kafka` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/schema-registry-kafka" --version
```
