import avsc from 'avsc';
import type { AvroDatum } from './avro-datum.js';
import { isSchemaJsonInteger } from './schema-registry/schema/schema-json.js';

const { types } = avsc;
type DatumType = avsc.Type;

// Avro 1.12 logical types use the underlying wire type. Unknown or invalid
// annotations keep that representation, including when reading older schemas.
export function logicalName(schema: Record<string, unknown>): string | undefined {
  const { type, logicalType: name, size, precision, scale = 0 } = schema;
  if (typeof name !== 'string') return undefined;
  switch (name) {
    case 'decimal': {
      if (type !== 'bytes' && type !== 'fixed') return undefined;
      if (typeof precision !== 'number' || !Number.isSafeInteger(precision) || precision < 1 ||
        !isSchemaJsonInteger(schema, 'precision') || typeof scale !== 'number' ||
        !Number.isSafeInteger(scale) || !isSchemaJsonInteger(schema, 'scale') ||
        scale < 0 || scale > precision) return undefined;
      if (type === 'fixed' && (typeof size !== 'number' || precision > Math.floor((8 * size - 1) * Math.LOG10E * Math.LN2))) {
        return undefined;
      }
      return 'decimal(' + precision + ',' + scale + ')';
    }
    case 'big-decimal': return type === 'bytes' ? name : undefined;
    case 'uuid': return type === 'string' || (type === 'fixed' && size === 16) ? name : undefined;
    case 'duration': return type === 'fixed' && size === 12 ? name : undefined;
    case 'date':
    case 'time-millis': return type === 'int' ? name : undefined;
    case 'time-micros':
    case 'time-nanos':
    case 'timestamp-millis':
    case 'timestamp-micros':
    case 'timestamp-nanos':
    case 'local-timestamp-millis':
    case 'local-timestamp-micros':
    case 'local-timestamp-nanos': return type === 'long' ? name : undefined;
    default: return undefined;
  }
}

// Walk compiled types so named references and recursive records use the same
// identities as avsc. Only fields that participate in resolution can conflict.
export function logicalConflict(writer: AvroDatum, reader: AvroDatum): string | undefined {
  if (!writer.logicalTypes.size || !reader.logicalTypes.size) return undefined;
  const visited = new Map<DatumType, Set<DatumType>>();
  function compare(from: DatumType, to: DatumType): string | undefined {
    if (from === to) return undefined;
    const source = writer.logicalTypes.get(from);
    const target = reader.logicalTypes.get(to);
    if (source && target && source !== target) return source + ' to ' + target;
    if (from instanceof types.WrappedUnionType) {
      for (const branch of from.types) {
        const conflict = compare(branch, to);
        if (conflict) return conflict;
      }
    } else if (to instanceof types.WrappedUnionType) {
      // avsc uses the first reader branch with a physical resolver.
      for (const branch of to.types) {
        try {branch.createResolver(from);} catch {continue;}
        return compare(from, branch);
      }
    } else if (from instanceof types.ArrayType && to instanceof types.ArrayType) {
      return compare(from.itemsType, to.itemsType);
    } else if (from instanceof types.MapType && to instanceof types.MapType) {
      return compare(from.valuesType, to.valuesType);
    } else if (from instanceof types.RecordType && to instanceof types.RecordType) {
      const seen = visited.get(from) ?? new Set<DatumType>();
      if (seen.has(to)) return undefined;
      seen.add(to);
      visited.set(from, seen);
      for (const field of to.fields) {
        const original = from.field(field.name) ?? field.aliases.map(alias => from.field(alias)).find(Boolean);
        if (!original) continue;
        const conflict = compare(original.type, field.type);
        if (conflict) return conflict;
      }
    }
    return undefined;
  }
  return compare(writer.type, reader.type);
}
