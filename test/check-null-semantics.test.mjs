import assert from 'node:assert/strict';
import test from 'node:test';
import { logicalCheckRule } from '../dist/schema-registry/schema/logical-check.js';
import {
  collectionItemNullTest, emit, emitCall, expressionNullTest, likeRegex, predicateTruth,
  temporalArithmeticKind, typeKind, validateVariantPath,
} from '../dist/schema-registry/schema/logical-check-expressions.js';

const columns = new Map(Object.entries({
  age: { type: 'INT', nullable: true }, name: { type: 'VARCHAR', nullable: true },
  blob: { type: 'VARBINARY', nullable: true }, flag: { type: 'BOOLEAN', nullable: false },
  scores: { type: 'ARRAY', nullable: false, element: { type: 'INT', nullable: true } },
}));
const check = (sql) => logicalCheckRule(sql, undefined, undefined, 'table', columns).expr;

test('CHECK preserves three-valued logic for nulls, membership and value functions', () => {
  for (const [sql, fragments] of [
    ['NULLIF(age, 0) > 1', ['this.age == 0 ? null : this.age', 'has(this.age)']],
    ['COALESCE(age, 0) > 1', ['this.age != null ? this.age : 0']],
    ['age IN scores', ['this.age in this.scores']],
    ['age NOT IN (1, NULL)', ['this.age in [1, null]']],
    ['age NOT BETWEEN 1 AND 10', ['this.age >= 1', 'this.age <= 10']],
    ['NOT (age > 1 OR age IS NULL)', ['has(this.age)']],
    ['POSITION(blob IN blob FROM 2) > 0', ['this.blob == b""', '.indexOf(']],
    ['CAST(NULL AS DECIMAL(2, 1)) IS NULL', ['true']],
    ['flag IS NOT NULL', ['false']],
  ]) {
    const expression = check(sql);
    for (const fragment of fragments) assert.ok(expression.includes(fragment), sql);
  }
});

test('expression helpers handle missing types and temporal combinations', () => {
  assert.equal(typeKind(undefined), 'unknown');
  assert.equal(typeKind({ type: 'INT' }), 'number');
  assert.equal(typeKind({ type: 'DATE' }), 'datetime');
  assert.equal(temporalArithmeticKind('datetime', 'duration', '-'), 'datetime');
  assert.equal(temporalArithmeticKind('duration', 'datetime', '+'), 'datetime');
  assert.equal(temporalArithmeticKind('datetime', 'datetime', '-'), 'duration');
  assert.equal(temporalArithmeticKind('unknown', 'datetime', '+'), 'unknown');
  assert.equal(temporalArithmeticKind('number', 'number', '+'), undefined);
  const id = { kind: 'identifier', path: ['age'], text: 'age', valueKind: 'number' };
  assert.equal(expressionNullTest(id), undefined);
  assert.equal(emit(id), 'age');
  assert.equal(predicateTruth({ kind: 'is-null', value: id, negate: false, valueKind: 'boolean' }, false), '!((age == null))');
  assert.equal(collectionItemNullTest({ type: 'ARRAY', element: { type: 'INT', nullable: false } }, id), 'false');
});

test('CHECK validates escaped patterns and variant paths at their boundaries', () => {
  assert.equal(likeRegex('a!_%', '!'), '^a_.*$');
  assert.throws(() => likeRegex('a!', '!'), /ESCAPE character/u);
  for (const path of ['$.field[0]', '$["a.b"]', "$['a\\'b']"]) assert.doesNotThrow(() => validateVariantPath(path));
  for (const path of ['x', '$.', '$[', '$[-1]', '$[2147483648]', '$["unterminated]', '$["a\\q"]']) {
    assert.throws(() => validateVariantPath(path), /variant path/u);
  }
  assert.throws(() => emitCall({ kind: 'call', name: 'UNKNOWN', args: [], valueKind: 'unknown' }), /not supported/u);
});
