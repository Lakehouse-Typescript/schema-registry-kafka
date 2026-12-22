import type { SchemaMetadata } from '../domain/types.js';

export function normalizeMetadata(metadata: SchemaMetadata | undefined): SchemaMetadata | undefined {
  if (metadata === undefined || metadata === null) {return undefined;}
  const tags = metadata.tags === undefined
    ? undefined
    : Object.fromEntries(Object.keys(metadata.tags).sort()
      .map((path) => [path, [...new Set(metadata.tags![path]!)].sort()]));
  const properties = metadata.properties === undefined
    ? undefined
    : Object.fromEntries(Object.keys(metadata.properties).sort()
      .map((key) => [key, metadata.properties![key]!]));
  const sensitive = metadata.sensitive === undefined
    ? undefined
    : [...new Set(metadata.sensitive)].sort();
  return {
    ...(tags === undefined ? {} : { tags }),
    ...(properties === undefined ? {} : { properties }),
    ...(sensitive === undefined ? {} : { sensitive }),
  };
}

export function mergeMetadata(base: SchemaMetadata | undefined,
  override: SchemaMetadata | undefined): SchemaMetadata | undefined {
  if (base === undefined || base === null) {return normalizeMetadata(override);}
  if (override === undefined || override === null) {return normalizeMetadata(base);}
  return normalizeMetadata({
    ...(base.properties !== undefined || override.properties !== undefined
      ? { properties: { ...base.properties, ...override.properties } }
      : {}),
    ...(base.tags !== undefined || override.tags !== undefined
      ? { tags: { ...base.tags, ...override.tags } }
      : {}),
    ...(base.sensitive !== undefined || override.sensitive !== undefined
      ? { sensitive: [...(base.sensitive ?? []), ...(override.sensitive ?? [])] }
      : {}),
  });
}
