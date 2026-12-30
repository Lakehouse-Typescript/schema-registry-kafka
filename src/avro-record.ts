import avsc from 'avsc';

const { types } = avsc;
type Schema = ConstructorParameters<typeof types.RecordType>[0];
type RecordSchema = Extract<Schema, { type: 'record' | 'error' }>;
type Field = RecordSchema['fields'][number] & { aliases?: string[] };

// avsc uses plain objects for both generated records and resolver lookups.
// The same reversible spelling must work for separately compiled schemas.
const prefix = '__avro_field_';
function needsEscape(name: string): boolean {
  return Object.hasOwn(Object.prototype, name) || name.startsWith(prefix);
}
function internalName(name: string): string {
  return needsEscape(name) ? prefix + name : name;
}
export function fieldName(name: string): string {
  return name.startsWith(prefix) ? name.slice(prefix.length) : name;
}

export function internalRecord(value: object): Record<string, unknown> {
  return Object.fromEntries(Object.entries(value).map(([name, field]) => [internalName(name), field]));
}

// A nested default arrives as JSON once, then avsc copies the compiled value
// for each row. Let the child type handle its own record, array or map.
type CopyOptions = { coerce?: number };
const record = types.RecordType.prototype as avsc.types.RecordType & {
  _copy(value: unknown, options?: CopyOptions): unknown;
};
export class LiteralRecord extends types.RecordType {
  _copy(value: unknown, options?: CopyOptions): unknown {
    if (options?.coerce === 2 && typeof value === 'object' && value !== null &&
      !(value instanceof this.recordConstructor)) {
      value = internalRecord(value);
    }
    return record._copy.call(this, value, options);
  }
}

export function literalRecord(schema: RecordSchema, options: unknown): LiteralRecord | undefined {
  const fields: Field[] = schema.fields;
  if (!fields.some(field => needsEscape(field.name) || field.aliases?.some(needsEscape))) {return undefined;}
  return new LiteralRecord({
    ...schema,
    fields: fields.map(field => ({
      ...field, name: internalName(field.name),
      ...(field.aliases && { aliases: field.aliases.map(internalName) }),
    })),
  }, options);
}

// Keep map keys and union labels literal, even if they begin with the prefix.
export function fieldPath(type: avsc.Type, path: string[]): string {
  return path.map(part => {
    if (type instanceof types.RecordType) {
      type = type.field(part).type;
      return fieldName(part);
    }
    if (type instanceof types.ArrayType) {type = type.itemsType;}
    else if (type instanceof types.MapType) {type = type.valuesType;}
    else if (type instanceof types.WrappedUnionType) {
      type = type.types.find(branch => branch.branchName === part) ?? type;
    }
    return part;
  }).join('.');
}
