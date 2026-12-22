# Debezium converters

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
