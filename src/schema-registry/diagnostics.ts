export interface RegistryLogEvent {
  level: 'warn' | 'error';
  message: string;
  error?: unknown;
}

export type RegistryLogger = (event: RegistryLogEvent) => void;

export const defaultRegistryLogger: RegistryLogger = ({ level, message, error }) => {
  if (error === undefined) {console[level](message);}
  else {console[level](message, error);}
};
