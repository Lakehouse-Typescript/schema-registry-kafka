import { SchemaRegistryError } from './error-definitions.js';

export { SchemaRegistryError } from './error-definitions.js';
export { SchemaFrameError } from './frame.js';

/** Match SchemaRegistryError and optionally narrow its code. */
export function isSchemaRegistryError<Code extends SchemaRegistryError['errorCode']>(
  error: unknown, errorCode: Code, ...others: Code[]
): error is SchemaRegistryError & { readonly errorCode: Code };
export function isSchemaRegistryError(
  error: unknown, ...codes: SchemaRegistryError['errorCode'][]
): error is SchemaRegistryError;
export function isSchemaRegistryError(
  error: unknown, ...codes: SchemaRegistryError['errorCode'][]
): error is SchemaRegistryError {
  return error instanceof SchemaRegistryError &&
    (codes.length === 0 || codes.includes(error.errorCode));
}
