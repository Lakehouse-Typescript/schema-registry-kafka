import type { AvroSchema } from 'avro-type';

export interface AvroDatum {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

type CompileDatum = (schema: AvroSchema) => AvroDatum;
interface AvroModule {
  compileAvroDatum?: CompileDatum;
}
interface LegacyDatum {
  toBuffer(value: unknown): Buffer;
  fromBuffer(bytes: Buffer): unknown;
}
interface LegacyModule {
  compile(schema: AvroSchema): LegacyDatum;
}

const entry = import.meta.resolve('avro-type');
const avro = await import(entry) as AvroModule;

async function legacyCompiler(): Promise<CompileDatum> {
  // Avro 0.1 exposes the datum compiler through its file codec.
  const legacy = await import(new URL('./avro/type.js', entry).href) as LegacyModule;
  return (schema) => {
    const datum = legacy.compile(schema);
    return {
      encode: (value) => datum.toBuffer(value),
      decode: (bytes) => datum.fromBuffer(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength)),
    };
  };
}

export const compileAvroDatum: CompileDatum = avro.compileAvroDatum ?? (await legacyCompiler());
