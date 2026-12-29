import { parseProto, ProtoParser, tokenizeProto, type Token } from 'buffers-protocol/compiler';
import type { ProtoFile, ProtoMessage, ProtoOneof, ProtoOption } from 'buffers-protocol';

// Registry descriptors can spell repeated FieldOptions.targets as a list.
// Work on lexer tokens so strings, comments and source positions stay intact.
export function parseRegistryProto(source: string, name: string): ProtoFile {
  if (!source.includes('targets')) {return parseProto(source, name);}
  const tokens = tokenizeProto(source, name);
  const result: Token[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const token = tokens[i]!;
    result.push(token);
    if (token.text !== 'targets' || !['[', ','].includes(tokens[i - 1]?.text ?? '') ||
        tokens[i + 1]?.text !== '=' || tokens[i + 2]?.text !== '[') {continue;}
    const equals = tokens[i + 1]!;
    let end = i + 3;
    while (tokens[end]?.kind === 'identifier' && tokens[end]!.text.startsWith('TARGET_TYPE_')) {
      if (tokens[end + 1]?.text !== ',') {break;}
      end += 2;
    }
    if (tokens[end]?.kind !== 'identifier' || !tokens[end]!.text.startsWith('TARGET_TYPE_') ||
        tokens[end + 1]?.text !== ']') {continue;}
    result.push(equals, tokens[i + 3]!);
    for (let j = i + 5; j <= end; j += 2) {
      const location = tokens[j]!.location;
      result.push(tokens[j - 1]!, { ...token, location }, { ...equals, location }, tokens[j]!);
    }
    i = end + 1;
  }
  return new ProtoParser(result, name).parse();
}

function descriptorOption(option: ProtoOption): ProtoOption {
  const value = option.value;
  if (typeof value !== 'object' || !('entries' in value) || !Array.isArray(value.entries)) {return option;}
  const entries = value.entries;
  const has = (name: string) => entries.some(entry => entry.name === name);
  // Match the fields emitted by the registry's EditionDefault serializer.
  if (option.name === 'edition_defaults' && has('edition') && has('value')) {
    return { ...option, value: { entries: entries.filter(entry => ['edition', 'value'].includes(entry.name)) } };
  }
  if (option.name === 'feature_support' && has('edition_introduced') && has('edition_removed') && !has('removal_error')) {
    // Older descriptors omit this string. Supply its default during lifetime checks.
    return { ...option, value: { entries: [...entries, { name: 'removal_error', value: '' }] } };
  }
  return option;
}

function explicitOneof(oneof: ProtoOneof): ProtoOneof {
  // Members already have explicit presence. Leave duplicate or other features to validation.
  const redundant = oneof.options.find(({ name, value }) => name === 'features.field_presence' &&
    typeof value === 'object' && 'identifier' in value && value.identifier === 'EXPLICIT');
  return redundant ? { ...oneof, options: oneof.options.filter(option => option !== redundant) } : oneof;
}

// Adapt only the compiler copy. Descriptor serialization uses the original options.
export function projectDescriptorOptions(file: ProtoFile): ProtoFile {
  function visit(message: ProtoMessage): ProtoMessage {
    return {
      ...message,
      messages: message.messages.map(visit),
      fields: file.syntax !== 'proto2' ? message.fields : message.fields.map(field =>
        field.options.some(option => option.name === 'targets')
          ? { ...field, options: field.options.map(descriptorOption) } : field),
      oneofs: file.syntax === 'editions' ? message.oneofs.map(explicitOneof) : message.oneofs,
    };
  }
  return { ...file, declarations: file.declarations.map(entry => entry.kind === 'message' ? visit(entry) : entry) };
}
