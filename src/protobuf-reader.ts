import { resolveMessageDescriptor } from 'buffers-protocol/runtime';
import type { FieldDescriptor, SchemaDescriptor } from 'buffers-protocol';
import { SchemaFrameError } from './frame.js';

// Field names can evolve independently of their numbers. Check the selected
// message graph once per schema pair before interpreting the original bytes.
const checked = new WeakMap<SchemaDescriptor, WeakMap<SchemaDescriptor, Set<string>>>();

function compatibleType(writer: FieldDescriptor, reader: FieldDescriptor): boolean {
  if (writer.mapKeyType !== reader.mapKeyType || writer.messageEncoding !== reader.messageEncoding ||
      (writer.label === 'repeated') !== (reader.label === 'repeated')) return false;
  const from = writer.type;
  const to = reader.type;
  if (typeof from === 'string' || typeof to === 'string') {
    return from === to || (from === 'int32' && to === 'int64') || (from === 'uint32' && to === 'uint64') ||
      (from === 'sint32' && to === 'sint64');
  }
  if ('message' in from) return 'message' in to && from.message === to.message;
  return 'enum' in to && from.enum === to.enum;
}

export function checkProtobufReader(writer: SchemaDescriptor, reader: SchemaDescriptor, name: string): void {
  if (writer === reader) return;
  let readers = checked.get(writer);
  if (!readers) {readers = new WeakMap(); checked.set(writer, readers);}
  let names = readers.get(reader);
  if (!names) {names = new Set(); readers.set(reader, names);}
  if (names.has(name)) return;
  const pending = [name];
  const seen = new Set<string>();
  while (pending.length) {
    const current = pending.pop()!;
    if (seen.has(current) || names.has(current)) continue;
    seen.add(current);
    const source = resolveMessageDescriptor(writer, current);
    const target = resolveMessageDescriptor(reader, current);
    const groups = new Map<string, string | undefined>();
    for (const field of target.fields) {
      const original = source.fieldsByNumber.get(field.number);
      if (!original) {
        if (field.label === 'required') throw new SchemaFrameError('Missing required Protobuf reader field ' + field.name);
        continue;
      }
      if (!compatibleType(original, field)) {
        throw new SchemaFrameError('Incompatible Protobuf reader field ' + current + ' #' + field.number);
      }
      if (field.oneof) {
        if (groups.has(field.oneof) && (!original.oneof || groups.get(field.oneof) !== original.oneof)) {
          throw new SchemaFrameError('Protobuf reader combines independent fields into oneof ' + field.oneof);
        }
        groups.set(field.oneof, original.oneof);
      }
      if (typeof field.type === 'object' && 'message' in field.type) pending.push(field.type.message);
    }
  }
  // Mark the graph only after every reachable message has been checked.
  for (const item of seen) names.add(item);
}
