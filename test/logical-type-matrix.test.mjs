import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalDdlToNative } from '../dist/schema-registry/schema/logical-ddl.js';
import {
  compareLogicalSchemas, logicalSchemaToDdl, validateLogicalSchema,
} from '../dist/schema-registry/schema/logical.js';

const scalars = [
  ...['BOOLEAN', 'TINYINT', 'SMALLINT', 'INT', 'BIGINT', 'FLOAT', 'DOUBLE', 'DATE', 'VARIANT']
    .map((type) => ({ type })),
  { type: 'DECIMAL', precision: 12, scale: 3 }, { type: 'DECIMAL', precision: 20, scale: 4 },
  { type: 'CHAR', length: 4 }, { type: 'VARCHAR', length: 12 }, { type: 'VARCHAR', length: 0 },
  { type: 'BINARY', length: 8 }, { type: 'VARBINARY', length: 20 },
  ...['TIME', 'TIMESTAMP', 'TIMESTAMP_LTZ'].flatMap((type) =>
    [0, 3, 6, 9].map((precision) => ({ type, precision }))),
];

test('scalar evolution is checked in both directions for each table format', () => {
  for (const before of scalars) {
    assert.deepEqual(compareLogicalSchemas({ root: before }, { root: before }), [], before.type);
    for (const after of scalars) {
      const findings = compareLogicalSchemas({ root: before }, { root: after }, 'AVRO');
      assert.ok(findings.every(({ modes, rule }) => modes.length > 0 && modes.every((mode) => ['FLINK', 'ICEBERG_V2'].includes(mode)) && typeof rule === 'string'));
    }
  }
  const compare = (before, after) => compareLogicalSchemas({ root: before }, { root: after }, 'AVRO');
  assert.deepEqual(compare({ type: 'INT' }, { type: 'BIGINT' }), []);
  assert.ok(compare({ type: 'BIGINT' }, { type: 'INT' }).some(({ rule }) => rule === 'UNSUPPORTED_TYPE_CHANGE'));
  assert.ok(compare({ type: 'DECIMAL', precision: 12, scale: 2 }, { type: 'DECIMAL', precision: 12, scale: 3 })
    .some(({ rule }) => rule === 'UNSUPPORTED_TYPE_CHANGE'));
});

test('logical scalar DDL and validation cover precision and length boundaries', () => {
  for (const scalar of scalars) {
    for (const nullable of [true, false]) {
      const schema = { root: { ...scalar, nullable } };
      const ddl = logicalSchemaToDdl(schema, 'AVRO');
      assert.match(ddl, /TYPE/u);
      for (const format of ['AVRO', 'JSON', 'PROTOBUF']) {
        assert.ok(logicalDdlToNative(ddl, format, 'value').length > 0, `${scalar.type} ${format}`);
      }
    }
  }
  const findings = validateLogicalSchema({ root: { type: 'STRUCT', fields: [
    { name: 'decimal', schema: { type: 'DECIMAL', precision: 39, scale: 40 } },
    { name: 'fixed', schema: { type: 'BINARY', length: 0 } },
    { name: 'time', schema: { type: 'TIMESTAMP', precision: 9 } },
  ] } });
  for (const rule of ['PRECISION_OUT_OF_RANGE', 'SCALE_OUT_OF_RANGE', 'LENGTH_OUT_OF_RANGE', 'UNREPRESENTABLE_TYPE']) {
    assert.ok(findings.some((finding) => finding.rule === rule), rule);
  }
});
