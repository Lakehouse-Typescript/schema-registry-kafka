# Debezium converters

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

## Read two versions of a TypeScript order

The [order history example](debezium.mjs) starts a temporary registry on a
loopback port. It writes an insert with an exact 64-bit ID and a decimal
amount, adds a note, then writes a delete and its Kafka tombstone.

To try it from three sibling checkouts, run these commands from the
`schema-registry-kafka` directory. Use a checkout with development
dependencies installed in each project.

```sh
work=$(mktemp -d)
for project in . ../debezium ../avro-typescript
do
  (cd "$project" && npm pack --pack-destination "$work")
done
npm install --prefix "$work" --ignore-scripts "$work"/*.tgz
node "$work/node_modules/schema-registry-kafka/docs/debezium.mjs"
```

The example resolves the original message with version 2 of the value schema.
The new `note` field starts as `null` and changes to `paid`. The original
amount stays `12.50` and the delete retains the final `13.25` in `before`.
The next Kafka value is `null`.

`SchemaRegistrySerde.decode` applies the writer ID and the pinned reader
version together. If both schemas are already local, use
`compileAvroDatum` from `avro-type` with `strictLogicalTypes: true` on the
record payload. Both readers check the units of the selected timestamp fields.
See the [converter guide](https://github.com/Lakehouse-Typescript/debezium/blob/main/docs/schema-registry.md)
for the decimal and byte mappings.

## Configure a Kafka Connect worker

For a Debezium connector running in Kafka Connect, install the Confluent
converter plugins and point their registry URL at the service. The following
worker or connector properties select Avro for keys and values.

```properties
key.converter=io.confluent.connect.avro.AvroConverter
key.converter.schema.registry.url=http://schema-registry:8081
value.converter=io.confluent.connect.avro.AvroConverter
value.converter.schema.registry.url=http://schema-registry:8081
```

For Protobuf, set the converters to
`io.confluent.connect.protobuf.ProtobufConverter`. For JSON Schema, use
`io.confluent.connect.json.JsonSchemaConverter`. Each converter uses its
corresponding `*.converter.schema.registry.url` setting.

See [Debezium Avro serialization](https://debezium.io/documentation/reference/stable/configuration/avro.html)
and [Confluent converter configuration](https://docs.confluent.io/platform/current/schema-registry/connect.html)
for plugin installation and authentication settings.
