# Kafka Schema Registry features

[Quick start](README.md#start) · [schema-registry-kafka](README.md)

## Run a registry

- Start with in-memory storage for local development or persist schemas in Kafka.
- Register subjects and check schema compatibility through the typed REST client.

## Exchange records

- Use `SchemaRegistrySerde` to encode Avro, JSON Schema and Protobuf values with Confluent framing.
- Decode each record with its embedded schema ID so a consumer can read several schema versions.
- [Pin a reader or writer version](docs/usage.md#pin-a-reader-or-writer-version) and retain the original writer ID for each record.

## Work with application types

- Pass a parser to `decode` to validate the value and infer its TypeScript type.
- Read the schema metadata alongside the parsed value and handle Kafka tombstones as `null`.

[Serialize records](README.md#serialize-records) · [Store schemas in Kafka](README.md#store-schemas-in-kafka) · [Validate application values](docs/usage.md#validate-application-values) · [Debezium converters](docs/debezium.md) · [Tableflow](docs/tableflow.md)
