import { parseProto } from 'buffers-protocol/compiler';
import type { ProtoDeclaration, ProtoFile, ProtoMessage } from 'buffers-protocol';

const logicalProtoSources = new Map<string, string>([
  ['google/type/date.proto', 'syntax = "proto3"; package google.type; message Date { int32 year = 1; int32 month = 2; int32 day = 3; }'],
  ['google/type/timeofday.proto', 'syntax = "proto3"; package google.type; message TimeOfDay { int32 hours = 1; int32 minutes = 2; int32 seconds = 3; int32 nanos = 4; }'],
  ['confluent/type/decimal.proto', 'syntax = "proto3"; package confluent.type; message Decimal { bytes value = 1; uint32 precision = 2; int32 scale = 3; }'],
  ['confluent/type/variant.proto', 'syntax = "proto3"; package confluent.type; message Variant { bytes metadata = 1; bytes value = 2; }'],
  ['confluent/meta.proto', 'syntax = "proto2"; package confluent; import "google/protobuf/descriptor.proto"; message Meta { optional string doc = 1; map<string, string> params = 2; repeated string tags = 3; repeated Rule rules = 4; } message Rule { optional string name = 1; optional string doc = 2; optional string expr = 3; optional string sql = 4; } extend google.protobuf.FileOptions { optional Meta file_meta = 1088; } extend google.protobuf.MessageOptions { optional Meta message_meta = 1088; } extend google.protobuf.FieldOptions { optional Meta field_meta = 1088; } extend google.protobuf.EnumOptions { optional Meta enum_meta = 1088; } extend google.protobuf.EnumValueOptions { optional Meta enum_value_meta = 1088; }'],
]);

export function includeLogicalProtoImports(files: readonly ProtoFile[]): ProtoFile[] {
  const result = [...files];
  const included = new Set(files.map((file) => file.sourceName.replaceAll('\\', '/')));
  const pending = [...files];
  while (pending.length > 0) {
    const file = pending.pop()!;
    for (const entry of file.imports) {
      const path = entry.path.replaceAll('\\', '/');
      const source = logicalProtoSources.get(path);
      if (!source || included.has(path)) {continue;}
      const imported = parseProto(source, path);
      included.add(path); result.push(imported); pending.push(imported);
    }
  }
  return result;
}

// The compiler models extension declarations as proto2. Protobuf also permits
// custom options in proto3, so compile those declarations in a separate file.
export function prepareProtoFiles(files: readonly ProtoFile[]): ProtoFile[] {
  const result: ProtoFile[] = [];
  const names = new Set(files.map((file) => file.sourceName));
  for (const file of files) {
    if (file.syntax !== 'proto3') {result.push(file); continue;}
    const generated: ProtoFile[] = [];
    function extract(declarations: readonly ProtoDeclaration[], scope: string): ProtoDeclaration[] {
      const options = declarations.filter((entry): entry is Extract<ProtoDeclaration, { kind: 'extend' }> => entry.kind === 'extend' &&
        /^\.?google\.protobuf\.(?:File|Message|Field|Enum|EnumValue|Oneof|Service|Method)Options$/u.test(entry.extendee));
      if (options.length > 0) {
        let sourceName = file.sourceName + '.options.proto';
        let suffix = 0;
        while (names.has(sourceName)) {sourceName = file.sourceName + '.options.' + ++suffix + '.proto';}
        names.add(sourceName);
        generated.push({
          ...file, sourceName, syntax: 'proto2', ...(scope ? { packageName: scope } : {}),
          options: [], declarations: options.map((entry) => ({
            ...entry, fields: entry.fields.map((field) => ({ ...field, labelSpecified: true })),
          })),
        });
      }
      return declarations.filter((entry) => !options.some((option) => option === entry)).map((entry) => {
        if (entry.kind !== 'message') {return entry;}
        const nested = extract(entry.extends, scope ? scope + '.' + entry.name : entry.name);
        return {
          ...entry, extends: nested.filter((item): item is Extract<ProtoDeclaration, { kind: 'extend' }> => item.kind === 'extend'),
          messages: entry.messages.map((message): ProtoMessage =>
            extract([message], scope ? scope + '.' + entry.name : entry.name)[0] as ProtoMessage),
        };
      });
    }
    const declarations = extract(file.declarations, file.packageName ?? '');
    const imports = generated.map((entry) => ({
      path: entry.sourceName, modifier: 'normal' as const, span: file.span,
    }));
    result.push({ ...file, declarations, imports: [...file.imports, ...imports] }, ...generated);
  }
  return result;
}


export function withoutSchemaTagOptions<T>(value: T): T {
  if (value instanceof Uint8Array) {return value;}
  if (Array.isArray(value)) {return value.map(withoutSchemaTagOptions) as T;}
  if (typeof value !== 'object' || value === null) {return value;}
  const object = value as Record<string, unknown>;
  return Object.fromEntries(Object.entries(object).map(([key, child]) => {
    if (key === 'imports' && Array.isArray(child)) {
      const keepMetaImport = hasRetainedMetaOptions(object);
      return [key, child.filter((entry) => !entry || typeof entry !== 'object' ||
        (entry as { path?: unknown }).path !== protobufMetaImport || keepMetaImport).map(withoutSchemaTagOptions)];
    }
    if (key === 'options' && Array.isArray(child)) {
      return [key, child.filter((entry) => !isSchemaTagOption(entry)).map(withoutSchemaTagOptions)];
    }
    return [key, withoutSchemaTagOptions(child)];
  })) as T;
}

function hasRetainedMetaOptions(value: unknown): boolean {
  if (Array.isArray(value)) {return value.some(hasRetainedMetaOptions);}
  if (typeof value !== 'object' || value === null) {return false;}
  const object = value as Record<string, unknown>;
  const options = Array.isArray(object.options) ? object.options : [];
  if (options.some((option) => option && typeof option === 'object' && 'name' in option &&
    typeof option.name === 'string' && option.name.startsWith('(confluent.') && !isSchemaTagOption(option))) {return true;}
  return Object.values(object).some(hasRetainedMetaOptions);
}

function isSchemaTagOption(value: unknown): boolean {
  return !!value && typeof value === 'object' && 'name' in value && typeof value.name === 'string' &&
    /^\(confluent\.(?:message|field)_meta\)\.tags$/u.test(value.name);
}

const protobufMetaImport = 'confluent/meta.proto';
