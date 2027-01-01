# Tableflow

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](usage.md)

Set the materializer's registry URL to the address reachable from Tableflow.

```ts
const config = {
  kafka: { brokers: ['localhost:9092'], topic: 'orders', groupId: 'tableflow-orders' },
  schemaRegistry: { baseUrl: 'http://localhost:8081' },
  wireFormat: { value: 'CONFLUENT' },
  // Add the Iceberg or Delta table configuration.
};
```

Tableflow reads each record with its registered schema ID. For an observed
version change, it checks registry compatibility and validates the table
projection before applying a supported schema update. Nullable additions with
a null default can evolve the table automatically.

Use a registry compatibility mode such as `BACKWARD`, `FORWARD`, or `FULL`
to control registration. Table projection also checks field identity and
supported Iceberg types. See the
[Tableflow materialization guide](https://github.com/Lakehouse-Typescript/tableflow/blob/main/docs/materialization.md).
