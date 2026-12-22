import assert from 'node:assert/strict';
import test from 'node:test';
import { computeSchemaProvenance } from '../dist/schema-registry/schema/provenance.js';

const branch = (name, contentKeys, extra = {}) => ({ name, kind: 'SCALAR', role: 'BRANCH', contentKeys, ...extra });
const root = (children) => ({ name: 'Order', kind: 'UNION', children });
function report(schemaType, first, second, versions = [1, 2]) {
  return computeSchemaProvenance('orders', [
    { version: versions[0], id: 1, schemaType, location: root(first) },
    { version: versions[1], id: 2, schemaType, location: root(second) },
  ], { includeInterior: true, fromVersion: versions[0], toVersion: versions[1] });
}

test('provenance follows promoted Avro and JSON union branches', () => {
  for (const [type, first, second] of [
    ['AVRO', [branch('int', [])], [branch('long', [])]],
    ['JSON', [branch('connect_union_field_2', ['t:integer'])], [branch('connect_union_field_0', ['t:number'])]],
    ['JSON', [branch('first', ['t:string'], { branchTitle: 'Text' })],
      [branch('second', ['t:boolean'], { branchTitle: 'Text' })]],
  ]) {
    const [before, after] = report(type, first, second).versions;
    assert.equal(after.fields[0].pid, before.fields[0].pid);
  }
});

test('provenance handles missing versions, unnamed entities and ambiguous matches', () => {
  assert.deepEqual(report('JSON', [], [], [1, 105]).missingVersions, [
    ...Array.from({ length: 99 }, (_, index) => index + 2), 0,
  ]);
  const unnamed = { name: null, kind: 'SCALAR', role: 'FIELD' };
  const result = computeSchemaProvenance('orders', [{
    version: 1, id: 1, schemaType: 'AVRO',
    location: { name: 'Order', kind: 'STRUCT', nativeNames: null, entryNames: null, children: [
      { name: 'items', kind: 'ARRAY<STRUCT>', children: [{
        ...unnamed, kind: 'STRUCT', children: [{ name: 'id', kind: 'SCALAR', nativeNames: ['id'] }],
      }] },
    ] },
  }], { includeInterior: true, fromVersion: 1, toVersion: 1 });
  assert.equal(result.versions[0].fields[0].names, null);
  assert.throws(() => report('AVRO', [
    { name: 'same', kind: 'SCALAR', number: 1 }, { name: 'same', kind: 'SCALAR', number: 2 },
  ], [{ name: 'same', kind: 'SCALAR' }]), /Ambiguous provenance/u);
});

test('provenance keeps the strongest oneof when groups merge and split', () => {
  const oneof = (name, memberNumbers) => ({ name, kind: 'UNION', memberNumbers });
  const [before, after] = report('PROTOBUF', [
    oneof('first', [1, 2]), oneof('second', [3, 4, 5]), oneof('other', [9]),
  ], [oneof('merged', [1, 2, 3, 4, 5]), oneof('split', [9])]).versions;
  assert.equal(after.fields[0].pid, before.fields[1].pid);
  assert.equal(after.fields[1].pid, before.fields[2].pid);
});
