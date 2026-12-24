# Changelog

## Unreleased

- Recover Kafka replicas after broker interruptions and log invalid replay records.
- Resume the committed stream after a writer stops during a transaction.
- Resolve schemas in their subject context and preserve Avro and Protobuf values.
- Align compatibility, normalization, and REST responses with Confluent clients.
- Default listeners to loopback and new Kafka topics to three replicas.
- Run Kafka and Confluent checks before publishing with provenance.

## 0.1.0

- Publish the registry, HTTP client, CLI, and serializers as a standalone package.
- Persist registry state in a dedicated compacted Kafka topic.
- Support Avro, JSON Schema, and Protobuf payloads with schema IDs.
