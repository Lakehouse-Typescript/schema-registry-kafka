export class SchemaRegistryError extends Error {
  override readonly name = 'SchemaRegistryError';

  constructor(
    readonly status: number,
    readonly errorCode: number,
    message: string,
  ) {
    super(message);
  }
}

export const maxLogicalTypeDepth = 100;

export class LogicalSchemaTooDeepError extends Error {
  constructor() {
    super(
      `Schema nests types more than ${maxLogicalTypeDepth} deep with its named types inlined`,
    );
    this.name = 'LogicalSchemaTooDeepError';
  }
}
