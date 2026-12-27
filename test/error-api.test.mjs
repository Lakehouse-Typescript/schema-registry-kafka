import assert from 'node:assert/strict';
import { test } from 'node:test';
import { SchemaRegistryError, isSchemaRegistryError } from 'schema-registry-kafka/errors';
import { isSchemaRegistryError as fromRoot } from 'schema-registry-kafka';

test('SchemaRegistryError matches by class and errorCode', () => {
  assert.equal(fromRoot, isSchemaRegistryError);
  const error = new SchemaRegistryError(404, 40401, 'Subject missing');
  assert.equal(isSchemaRegistryError(error, -1), false);
  assert.equal(isSchemaRegistryError(error, -1, 40401), true);
  assert.ok(isSchemaRegistryError(error, 40401));
  assert.ok(isSchemaRegistryError(error));
  assert.equal(isSchemaRegistryError({ errorCode: 40401 }), false);
  assert.equal(isSchemaRegistryError(null), false);
});
