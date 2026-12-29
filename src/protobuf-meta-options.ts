import type { ProtoAggregate, ProtoAggregateEntry, ProtoConstant, ProtoOption } from 'buffers-protocol';

const meta = /^(\(confluent\.(?:file|message|field|enum|enum_value)_meta\))(\.params)?$/u;

function aggregate(value: ProtoConstant): value is ProtoAggregate {
  return typeof value === 'object' && 'entries' in value && Array.isArray(value.entries);
}

function parameters(entry: ProtoAggregateEntry): ProtoAggregateEntry[] {
  if (entry.name !== 'params') return [entry];
  const values: readonly ProtoConstant[] = Array.isArray(entry.value) ? entry.value : [entry.value];
  return values.flatMap((value) => {
    // Leave standard map entries and malformed values for the compiler to check.
    if (!aggregate(value) || !value.entries.length || value.entries.some((item) =>
      item.name === 'key' || item.name === 'value' || typeof item.value !== 'string')) {
      return [{ name: 'params', value }];
    }
    return value.entries.map((item) => ({
      name: 'params', value: { entries: [{ name: 'key', value: item.name }, { name: 'value', value: item.value }] },
    }));
  });
}

// The registry accepts named maps and dotted assignments to Meta.params.
// Compile equivalent map entries, preserving the original AST for descriptors.
export function normalizeMetaOptions(options: readonly ProtoOption[]): readonly ProtoOption[] {
  if (!options.some((option) => meta.test(option.name))) return options;
  const dotted = new Map<string, ProtoOption[]>();
  const others = options.filter((option) => {
    const match = meta.exec(option.name);
    if (!match?.[2]) return true;
    const name = match[1]!;
    const group = dotted.get(name) ?? [];
    group.push(option);
    dotted.set(name, group);
    return false;
  });
  const params = (group: ProtoOption[]) => group.map(({ value }) => ({ name: 'params', value }));
  const result = others.map((option) => {
    if (!meta.test(option.name) || !aggregate(option.value)) return option;
    const entries = [...option.value.entries, ...params(dotted.get(option.name) ?? [])];
    dotted.delete(option.name);
    return { ...option, value: { entries: entries.flatMap(parameters) } };
  });
  for (const [name, group] of dotted) {
    result.unshift({ ...group[0]!, name, value: { entries: params(group).flatMap(parameters) } });
  }
  return result;
}
