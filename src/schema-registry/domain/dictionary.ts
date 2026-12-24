export function ownEntry<T>(entries: Readonly<Record<string, T>>, key: string): T | undefined {
  return Object.hasOwn(entries, key) ? entries[key] : undefined;
}

export function setOwnEntry<T>(entries: Record<string, T>, key: string, value: T): void {
  Object.defineProperty(entries, key, { value, writable: true, enumerable: true, configurable: true });
}
