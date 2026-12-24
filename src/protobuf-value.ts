import { resolveMessageDescriptor, unknownFieldsSymbol } from 'buffers-protocol/runtime';
import type { FieldDescriptor, MessageDescriptor, SchemaDescriptor } from 'buffers-protocol';

function record(value: unknown, path: string): Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value) || value instanceof Uint8Array) {
    throw new Error('Protobuf value at ' + path + ' must be an object');
  }
  return value as Record<string, unknown>;
}

export function normalizeProtobufValue(
  schema: SchemaDescriptor, descriptor: MessageDescriptor, value: Record<string, unknown>,
  active = new Set<object>(),
): Record<string, unknown> {
  if (active.has(value)) {throw new Error('Protobuf values cannot contain cycles');}
  active.add(value);
  try {
    const aliases = new Map<string, FieldDescriptor>();
    const groups = new Map<string, readonly FieldDescriptor[]>();
    for (const field of descriptor.fields) {
      for (const name of [field.name, field.propertyName, field.jsonName]) {aliases.set(name, field);}
      if (field.oneof) {
        const members = descriptor.oneofs.get(field.oneof) ?? [];
        groups.set(field.oneof, members);
        if (field.oneofPropertyName) {groups.set(field.oneofPropertyName, members);}
      }
    }
    const result: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
    const used = new Set<number>();
    const selected = new Set<string>();
    const scalar = (field: FieldDescriptor, entry: unknown): unknown => {
      if (entry === null || entry === undefined) {return entry;}
      if (typeof field.type === 'object' && 'message' in field.type) {
        return normalizeProtobufValue(schema, resolveMessageDescriptor(schema, field.type.message),
          record(entry, descriptor.fullName + '.' + field.name), active);
      }
      if (typeof field.type === 'object' && 'enum' in field.type && typeof entry === 'string') {
        const number = schema.enums.get(field.type.enum)?.values.get(entry);
        if (number === undefined) {throw new Error('Unknown Protobuf enum value at ' + field.name);}
        return number;
      }
      if (typeof field.type === 'string' && /^(?:u?int|sint|s?fixed)64$/u.test(field.type) &&
        typeof entry === 'number' && Number.isSafeInteger(entry)) {return BigInt(entry);}
      return entry;
    };
    const convert = (field: FieldDescriptor, entry: unknown): unknown => {
      if (entry === null || entry === undefined) {return entry;}
      if (field.mapKeyType !== undefined) {
        const entries = entry instanceof Map ? [...entry.entries()] : Object.entries(record(entry, field.name));
        return Object.fromEntries(entries.map(([key, item]: [unknown, unknown]) => [String(key), scalar(field, item)]));
      }
      if (field.label === 'repeated') {
        if (!Array.isArray(entry)) {throw new Error('Protobuf field ' + field.name + ' must be an array');}
        return entry.map((item: unknown) => scalar(field, item));
      }
      return scalar(field, entry);
    };
    const assign = (field: FieldDescriptor, entry: unknown): void => {
      if (used.has(field.number)) {throw new Error('Duplicate Protobuf field ' + field.name);}
      used.add(field.number);
      const converted = convert(field, entry);
      if (!field.oneof) {result[field.propertyName] = converted; return;}
      if (selected.has(field.oneof)) {throw new Error('Multiple values for Protobuf oneof ' + field.oneof);}
      selected.add(field.oneof);
      result[field.oneofPropertyName ?? field.oneof] = { case: field.propertyName, value: converted };
    };
    for (const [name, entry] of Object.entries(value)) {
      if (name === '$extensions') {result[name] = entry; continue;}
      const field = aliases.get(name);
      if (field) {assign(field, entry); continue;}
      const members = groups.get(name);
      if (members) {
        if (entry === null || entry === undefined) {continue;}
        const choice = record(entry, descriptor.fullName + '.' + name);
        if (choice.case === undefined) {continue;}
        const member = typeof choice.case === 'string' ? aliases.get(choice.case) : undefined;
        if (!member || !members.includes(member)) {throw new Error('Unknown Protobuf oneof case at ' + name);}
        assign(member, choice.value);
        continue;
      }
      throw new Error('Unknown Protobuf field ' + descriptor.fullName + '.' + name);
    }
    const unknown = (value as { [unknownFieldsSymbol]?: readonly Uint8Array[] })[unknownFieldsSymbol];
    if (unknown) {Object.defineProperty(result, unknownFieldsSymbol, { value: unknown });}
    return result;
  } finally {
    active.delete(value);
  }
}
