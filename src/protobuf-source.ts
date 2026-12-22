import { decodeProtobufFileDescriptor } from './schema-registry/schema/protobuf-descriptor.js';

type Descriptor = Record<string, unknown>;

const scalarTypes: Readonly<Record<number, string>> = {
  1: 'double', 2: 'float', 3: 'int64', 4: 'uint64', 5: 'int32', 6: 'fixed64', 7: 'fixed32',
  8: 'bool', 9: 'string', 12: 'bytes', 13: 'uint32', 15: 'sfixed32', 16: 'sfixed64',
  17: 'sint32', 18: 'sint64',
};

function record(value: unknown): Descriptor {
  return typeof value === 'object' && value !== null ? value as Descriptor : {};
}

function list(value: unknown): Descriptor[] {
  return Array.isArray(value) ? value.map(record) : [];
}

function name(value: unknown): string {
  if (typeof value !== 'string' || !/^[A-Za-z_][A-Za-z_0-9]*$/u.test(value)) {
    throw new Error('Invalid Protobuf descriptor name');
  }
  return value;
}

export function isSerializedProtobufSchema(source: string): boolean {
  const text = source.trim();
  return text.length >= 8 && text.length % 4 === 0 && /^[A-Za-z0-9+/]+={0,2}$/u.test(text);
}

function fieldType(field: Descriptor): string {
  const scalar = scalarTypes[Number(field['type'])];
  if (scalar) return scalar;
  const type = field['typeName'];
  if ((field['type'] === 11 || field['type'] === 14) && typeof type === 'string' && /^\.?[\w.]+$/u.test(type)) {
    return type.startsWith('.') ? type : '.' + type;
  }
  throw new Error('Unsupported Protobuf descriptor field type');
}

function range(value: Descriptor, inclusive: boolean): string {
  const start = Number(value['start']);
  const end = Number(value['end']) - (inclusive ? 0 : 1);
  return start === end ? String(start) : `${start} to ${end}`;
}

/** Convert Confluent's base64 FileDescriptorProto representation to Protobuf source. */
export function protobufSourceToText(source: string): string {
  if (!isSerializedProtobufSchema(source)) return source;
  const file = decodeProtobufFileDescriptor(source.trim());
  if (typeof file['name'] !== 'string' || !Array.isArray(file['messageType'])) {
    throw new Error('Invalid serialized Protobuf descriptor');
  }
  const syntax = file['syntax'] === 'proto3' ? 'proto3' : 'proto2';
  const packageName = typeof file['package'] === 'string' ? file['package'] : '';
  const lines = [`syntax = "${syntax}";`];
  if (packageName) lines.push(`package ${packageName};`);
  const publicImports = new Set<number>((file['publicDependency'] ?? []) as number[]);
  const weakImports = new Set<number>((file['weakDependency'] ?? []) as number[]);
  const dependencies = (file['dependency'] ?? []) as string[];
  dependencies.forEach((dependency, index) => {
    const modifier = publicImports.has(index) ? 'public ' : weakImports.has(index) ? 'weak ' : '';
    lines.push(`import ${modifier}${JSON.stringify(dependency)};`);
  });

  function renderEnum(item: Descriptor): string {
    const values = list(item['value']).map((value) => `${name(value['name'])} = ${Number(value['number'])};`);
    const options = record(item['options'])['allowAlias'] === true ? ['option allow_alias = true;'] : [];
    const reserved = list(item['reservedRange']).map((entry) => `reserved ${range(entry, true)};`);
    for (const entry of (item['reservedName'] ?? []) as string[]) reserved.push(`reserved ${JSON.stringify(entry)};`);
    return `enum ${name(item['name'])} { ${[...options, ...values, ...reserved].join(' ')} }`;
  }

  function renderMessage(item: Descriptor, prefix: string): string {
    const messageName = name(item['name']);
    const fullName = prefix ? prefix + '.' + messageName : messageName;
    const nested = list(item['nestedType']);
    const mapTypes = new Map<string, Descriptor>();
    for (const child of nested) {
      if (record(child['options'])['mapEntry'] === true) {
        mapTypes.set('.' + fullName + '.' + name(child['name']), child);
      }
    }
    const oneofs = list(item['oneofDecl']);
    const fields = list(item['field']);
    const synthetic = new Set<number>();
    for (const field of fields) {
      if (field['proto3Optional'] === true) synthetic.add(Number(field['oneofIndex']));
    }
    const renderField = (field: Descriptor, inOneof = false): string => {
      const map = mapTypes.get(String(field['typeName']));
      let type = fieldType(field);
      let label = '';
      if (map) {
        const entries = list(map['field']);
        if (entries.length !== 2) throw new Error('Invalid Protobuf map descriptor');
        type = `map<${fieldType(entries[0]!)}, ${fieldType(entries[1]!)}>`;
      } else if (!inOneof) {
        label = field['label'] === 3 ? 'repeated ' : field['label'] === 2 ? 'required '
          : syntax === 'proto2' || field['proto3Optional'] === true ? 'optional ' : '';
      }
      const options: string[] = [];
      if (field['defaultValue'] !== undefined) {
        const value = String(field['defaultValue']);
        options.push('default = ' + (field['type'] === 9 || field['type'] === 12 ? JSON.stringify(value) : value));
      }
      const fieldOptions = record(field['options']);
      if (typeof fieldOptions['packed'] === 'boolean') options.push('packed = ' + fieldOptions['packed']);
      if (fieldOptions['deprecated'] === true) options.push('deprecated = true');
      return `${label}${type} ${name(field['name'])} = ${Number(field['number'])}${options.length ? ' [' + options.join(', ') + ']' : ''};`;
    };
    const body: string[] = [];
    for (const child of nested) {
      if (record(child['options'])['mapEntry'] !== true) body.push(renderMessage(child, fullName));
    }
    for (const child of list(item['enumType'])) body.push(renderEnum(child));
    for (const field of fields) {
      const oneof = field['oneofIndex'];
      if (oneof === undefined || synthetic.has(Number(oneof))) body.push(renderField(field));
    }
    oneofs.forEach((oneof, index) => {
      if (synthetic.has(index)) return;
      const members = fields.filter((field) => field['oneofIndex'] === index);
      body.push(`oneof ${name(oneof['name'])} { ${members.map((field) => renderField(field, true)).join(' ')} }`);
    });
    for (const entry of list(item['reservedRange'])) body.push(`reserved ${range(entry, false)};`);
    for (const entry of (item['reservedName'] ?? []) as string[]) body.push(`reserved ${JSON.stringify(entry)};`);
    for (const entry of list(item['extensionRange'])) body.push(`extensions ${range(entry, false)};`);
    body.push(...renderExtensions(list(item['extension'])));
    return `message ${messageName} { ${body.join(' ')} }`;
  }

  function renderExtensions(fields: Descriptor[]): string[] {
    const groups = new Map<string, string[]>();
    for (const field of fields) {
      const target = String(field['extendee']);
      const label = field['label'] === 3 ? 'repeated' : field['label'] === 2 ? 'required' : 'optional';
      const fieldsForTarget = groups.get(target) ?? [];
      fieldsForTarget.push(`${label} ${fieldType(field)} ${name(field['name'])} = ${Number(field['number'])};`);
      groups.set(target, fieldsForTarget);
    }
    return [...groups].map(([target, fieldsForTarget]) => `extend ${target} { ${fieldsForTarget.join(' ')} }`);
  }

  for (const item of list(file['messageType'])) lines.push(renderMessage(item, packageName));
  for (const item of list(file['enumType'])) lines.push(renderEnum(item));
  lines.push(...renderExtensions(list(file['extension'])));
  for (const service of list(file['service'])) {
    const methods = list(service['method']).map((method) =>
      `rpc ${name(method['name'])}(${method['clientStreaming'] ? 'stream ' : ''}${String(method['inputType'])}) returns (${method['serverStreaming'] ? 'stream ' : ''}${String(method['outputType'])});`);
    lines.push(`service ${name(service['name'])} { ${methods.join(' ')} }`);
  }
  return lines.join('\n');
}
